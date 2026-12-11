//! Background maintenance: WAL checkpoints and `PRAGMA optimize` on a timer.

use std::{
    future::Future,
    pin::{Pin, pin},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use sqlx::{Row, SqlitePool, pool::PoolConnection};
use tokio::time::{self, Instant, Interval, MissedTickBehavior, timeout};

use crate::{Error, Writer};

/// Settings for [`Writer::maintain`].
///
/// By default: a passive checkpoint every minute, `optimize` every four hours,
/// and a final `TRUNCATE` checkpoint on shutdown. SQLite's own automatic
/// checkpoints stay on: the timer adds to them rather than replacing them.
#[derive(Debug, Clone)]
pub struct Maintenance {
    optimize_period: Option<Duration>,
    checkpoint_period: Option<Duration>,
    quick_check_period: Option<Duration>,
    external_checkpoints: bool,
}

impl Default for Maintenance {
    fn default() -> Self {
        Self {
            optimize_period: Some(Duration::from_secs(4 * 60 * 60)),
            checkpoint_period: Some(Duration::from_secs(60)),
            quick_check_period: None,
            external_checkpoints: false,
        }
    }
}

impl Maintenance {
    /// The defaults.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// How often to run `PRAGMA optimize`; `None` or zero turns it off.
    #[must_use]
    pub fn optimize_period(mut self, period: impl Into<Option<Duration>>) -> Self {
        self.optimize_period = period.into().filter(|p| !p.is_zero());
        self
    }

    /// How often to run `wal_checkpoint(PASSIVE)`; `None` or zero turns it
    /// off.
    ///
    /// SQLite's automatic checkpoints run either way; these catch the WAL a
    /// quiet period leaves behind. The final checkpoint on shutdown still
    /// runs.
    #[must_use]
    pub fn checkpoint_period(mut self, period: impl Into<Option<Duration>>) -> Self {
        self.checkpoint_period = period.into().filter(|p| !p.is_zero());
        self
    }

    /// How often to run `PRAGMA quick_check`; off by default. A damaged
    /// database is logged at error level.
    ///
    /// It reads the whole database and holds the writer while it does, so
    /// it suits a period of days rather than minutes.
    #[must_use]
    pub fn quick_check_period(mut self, period: impl Into<Option<Duration>>) -> Self {
        self.quick_check_period = period.into().filter(|p| !p.is_zero());
        self
    }

    /// Another process does all the checkpointing, such as Litestream.
    ///
    /// It holds a read transaction between its own checkpoints so that it can
    /// copy WAL frames first, so checkpoints from here would never finish and
    /// the final one would wait out `busy_timeout` every time. The loop then
    /// only optimizes; open the database with
    /// [`Options::wal_autocheckpoint(0)`](crate::Options::wal_autocheckpoint).
    #[must_use]
    pub fn external_checkpoints(mut self) -> Self {
        self.external_checkpoints = true;
        self
    }
}

/// How many passive checkpoints in a row may fall short before the loop says
/// so out loud and tries a `TRUNCATE` one. One is ordinary: a transaction was
/// running. A run of them is a reader that never lets go, and a WAL that only
/// grows.
const LAGGING_CHECKPOINTS: u32 = 5;

/// How long a maintenance task waits for the writer connection. The work
/// itself is bounded by SQLite: a checkpoint by `busy_timeout`, `optimize` by
/// [`OPTIMIZE_TIMEOUT`].
const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(10);
const OPTIMIZE_TIMEOUT: Duration = Duration::from_secs(30);
const PRAGMA_TIMEOUT: Duration = Duration::from_secs(1);

/// How often, in virtual machine instructions, an interruptible statement
/// checks whether to stop.
const PROGRESS_OPS: i32 = 10_000;

impl Writer {
    /// Maintain the database until `shutdown` completes.
    ///
    /// Runs passive WAL checkpoints and `PRAGMA optimize` on a timer, and a
    /// final `wal_checkpoint(TRUNCATE)` on shutdown. Returns no errors: a
    /// checkpoint that fails is logged, and the WAL it leaves behind is
    /// applied by the next connection to the database.
    ///
    /// `optimize` checks every table, not only those the writer has queried:
    /// reads go through another pool, which the writer's statistics never
    /// see. In a database created with `auto_vacuum = INCREMENTAL` (see
    /// [`Options::incremental_vacuum`](crate::Options::incremental_vacuum)) it
    /// also hands free pages back to the file system. It is interrupted
    /// after 30 seconds, or at once on shutdown.
    ///
    /// After five passive checkpoints in a row fall short, one `TRUNCATE`
    /// checkpoint follows. It waits out `busy_timeout` for readers, holding
    /// the writer meanwhile.
    ///
    /// ```no_run
    /// # async fn run(db: millpond::Db) {
    /// use millpond::Maintenance;
    ///
    /// let shutdown = async {
    ///     tokio::signal::ctrl_c().await.ok();
    /// };
    /// db.rw.maintain(&Maintenance::new(), shutdown).await;
    /// # }
    /// ```
    pub async fn maintain(&self, options: &Maintenance, shutdown: impl Future<Output = ()>) {
        let pool = self.pool();
        let mut shutdown = pin!(shutdown);

        tracing::info!(
            optimize_period = ?options.optimize_period,
            checkpoint_period = ?options.checkpoint_period,
            external_checkpoints = options.external_checkpoints,
            "database maintenance started"
        );

        let mut checkpoints = (!options.external_checkpoints)
            .then(|| ticker(options.checkpoint_period))
            .flatten();
        let mut optimizes = ticker(options.optimize_period);
        let mut quick_checks = ticker(options.quick_check_period);

        // Checkpoints do nothing to a database without a WAL; that is worth
        // saying once, not on every tick.
        if !options.external_checkpoints
            && let Some(mode) = journal_mode(pool).await
            && !mode.eq_ignore_ascii_case("wal")
        {
            tracing::warn!(journal_mode = %mode, "checkpoints have no effect");
        }

        let mut lagging = 0;

        loop {
            tokio::select! {
                () = &mut shutdown => break,

                _ = tick(&mut checkpoints) => {
                    match checkpoint(pool, "PASSIVE").await {
                        Err(error) => tracing::warn!(mode = "PASSIVE", %error, "checkpoint failed"),
                        // No WAL, which the loop reported at startup.
                        Ok(result) if result.wal_frames < 0 => {}
                        Ok(result) if result.checkpointed < result.wal_frames => {
                            lagging += 1;
                            if lagging >= LAGGING_CHECKPOINTS {
                                tracing::warn!(
                                    mode = "PASSIVE",
                                    wal_frames = result.wal_frames,
                                    checkpointed = result.checkpointed,
                                    consecutive = lagging,
                                    "checkpoint lagging"
                                );
                                // Once per run of lagging ones: it holds the
                                // writer while it waits for readers.
                                lagging = 0;
                                match checkpoint(pool, "TRUNCATE").await {
                                    Err(error) => tracing::warn!(mode = "TRUNCATE", %error, "checkpoint failed"),
                                    Ok(result) if result.busy => tracing::warn!(
                                        mode = "TRUNCATE",
                                        wal_frames = result.wal_frames,
                                        checkpointed = result.checkpointed,
                                        "checkpoint incomplete"
                                    ),
                                    Ok(_) => tracing::info!(mode = "TRUNCATE", "lagging WAL truncated"),
                                }
                            } else {
                                tracing::debug!(
                                    mode = "PASSIVE",
                                    wal_frames = result.wal_frames,
                                    checkpointed = result.checkpointed,
                                    consecutive = lagging,
                                    "checkpoint lagging"
                                );
                            }
                        }
                        Ok(result) => {
                            lagging = 0;
                            tracing::debug!(
                                mode = "PASSIVE",
                                wal_frames = result.wal_frames,
                                "checkpoint completed"
                            );
                        }
                    }
                }

                _ = tick(&mut optimizes) => {
                    let sql = "PRAGMA optimize = 0x10002; PRAGMA incremental_vacuum;";
                    let (result, stopping) =
                        interruptible(&mut shutdown, pool, sql, Some(OPTIMIZE_TIMEOUT)).await;

                    match result {
                        Ok(_) => tracing::debug!("optimize completed"),
                        Err(_) if stopping => tracing::debug!("optimize interrupted by shutdown"),
                        Err(error) => tracing::warn!(%error, "optimize failed"),
                    }
                    if stopping {
                        // The loop still owes the database its final checkpoint.
                        break;
                    }
                }

                _ = tick(&mut quick_checks) => {
                    let (result, stopping) =
                        interruptible(&mut shutdown, pool, "PRAGMA quick_check", None).await;

                    match result {
                        Ok(rows) if rows == ["ok"] => tracing::debug!("quick check passed"),
                        Ok(problems) => tracing::error!(?problems, "database is damaged"),
                        Err(_) if stopping => tracing::debug!("quick check interrupted by shutdown"),
                        Err(error) => tracing::warn!(%error, "quick check failed"),
                    }
                    if stopping {
                        break;
                    }
                }
            }
        }

        if options.external_checkpoints {
            tracing::info!("database maintenance stopped");
            return;
        }

        tracing::debug!(mode = "TRUNCATE", "database maintenance stopping");
        let started = Instant::now();

        match checkpoint(pool, "TRUNCATE").await {
            Err(error) => tracing::warn!(mode = "TRUNCATE", %error, "final checkpoint failed"),
            Ok(result) if result.busy => tracing::warn!(
                mode = "TRUNCATE",
                wal_frames = result.wal_frames,
                checkpointed = result.checkpointed,
                "final checkpoint incomplete"
            ),
            Ok(_) => {},
        }

        tracing::info!(duration = ?started.elapsed(), "database maintenance stopped");
    }
}

/// The row `PRAGMA wal_checkpoint` returns: whether the checkpoint gave up on a
/// lock, how many frames the WAL held and how many reached the database.
/// Without a WAL both counters are −1.
struct CheckpointResult {
    busy: bool,
    wal_frames: i64,
    checkpointed: i64,
}

/// A checkpoint that cannot finish is not an error: SQLite reports the reader
/// or writer in its way with an ordinary row with `busy = 1`.
async fn checkpoint(pool: &SqlitePool, mode: &'static str) -> Result<CheckpointResult, String> {
    let sql = match mode {
        "PASSIVE" => "PRAGMA wal_checkpoint(PASSIVE)",
        _ => "PRAGMA wal_checkpoint(TRUNCATE)",
    };

    let mut conn = writer(pool).await?;
    let (busy, wal_frames, checkpointed): (i64, i64, i64) = sqlx::query_as(sql)
        .fetch_one(&mut *conn)
        .await
        .map_err(|error| error.to_string())?;

    Ok(CheckpointResult {
        busy: busy == 1,
        wal_frames,
        checkpointed,
    })
}

async fn journal_mode(pool: &SqlitePool) -> Option<String> {
    let query = sqlx::query_as::<_, (String,)>("PRAGMA journal_mode").fetch_one(pool);

    match timeout(PRAGMA_TIMEOUT, query).await {
        Ok(Ok((mode,))) => Some(mode),
        Ok(Err(error)) => {
            tracing::debug!(%error, "reading journal_mode failed");
            None
        },
        Err(_) => {
            tracing::debug!("reading journal_mode timed out");
            None
        },
    }
}

/// The writer connection, or why it could not be had in time.
async fn writer(pool: &SqlitePool) -> Result<PoolConnection<sqlx::Sqlite>, String> {
    timeout(ACQUIRE_TIMEOUT, pool.acquire())
        .await
        .map_err(|_| format!("writer busy for {ACQUIRE_TIMEOUT:?}"))?
        .map_err(|error| error.to_string())
}

/// Run `sql` on the writer, interrupted inside SQLite after `limit` or once
/// `shutdown` completes, and return the first column of every row as text.
/// The flag says whether shutdown came.
///
/// Shutdown interrupts the statement and waits for it to stop: a cancelled
/// future, or a tokio timeout, would only stop waiting for it and leave it
/// running on the writer.
async fn interruptible(
    shutdown: &mut Pin<&mut impl Future<Output = ()>>,
    pool: &SqlitePool,
    sql: &'static str,
    limit: Option<Duration>,
) -> (Result<Vec<String>, String>, bool) {
    let stop = Arc::new(AtomicBool::new(false));
    let mut run = pin!(run_interruptible(pool, sql, limit, stop.clone()));

    tokio::select! {
        result = &mut run => (result, false),
        () = shutdown.as_mut() => {
            stop.store(true, Ordering::Relaxed);
            (run.await, true)
        }
    }
}

async fn run_interruptible(
    pool: &SqlitePool,
    sql: &'static str,
    limit: Option<Duration>,
    stop: Arc<AtomicBool>,
) -> Result<Vec<String>, String> {
    let mut conn = writer(pool).await?;

    // The handler outlives this call if the future is dropped; disarmed, it
    // never interrupts whatever runs on the connection next.
    let armed = Arc::new(AtomicBool::new(true));
    let _disarm = Disarm(armed.clone());
    let deadline = limit.map(|limit| std::time::Instant::now() + limit);
    let expired = move || deadline.is_some_and(|d| std::time::Instant::now() >= d);

    conn.lock_handle()
        .await
        .map_err(|error| error.to_string())?
        .set_progress_handler(PROGRESS_OPS, move || {
            !(armed.load(Ordering::Relaxed) && (stop.load(Ordering::Relaxed) || expired()))
        });

    let result = sqlx::raw_sql(sql)
        .fetch_all(&mut *conn)
        .await
        .map(|rows| {
            rows.iter()
                .filter_map(|row| row.try_get::<String, _>(0).ok())
                .collect()
        })
        .map_err(|error| match limit {
            Some(limit) if expired() => format!("interrupted after {limit:?}"),
            _ => error.to_string(),
        });

    let removed = match conn.lock_handle().await {
        Ok(mut handle) => {
            handle.remove_progress_handler();
            true
        },
        Err(_) => false,
    };
    if !removed {
        conn.close_on_drop();
    }

    result
}

struct Disarm(Arc<AtomicBool>);

impl Drop for Disarm {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

impl Writer {
    /// `PRAGMA quick_check`: whether the file is structurally sound.
    ///
    /// It reads the whole database, holding the writer meanwhile, so it is for
    /// startup or an occasional job rather than a hot path. It does not look
    /// at foreign keys, nor at whether index entries match their rows.
    pub async fn quick_check(&self) -> Result<(), Error> {
        let rows: Vec<(String,)> = sqlx::query_as("PRAGMA quick_check")
            .fetch_all(self.pool())
            .await?;

        match rows.as_slice() {
            [(ok,)] if ok == "ok" => Ok(()),
            _ => Err(Error::Corrupt(rows.into_iter().map(|(row,)| row).collect())),
        }
    }
}

/// A timer whose first tick comes after one period, not at once as with
/// `time::interval`.
fn ticker(period: Option<Duration>) -> Option<Interval> {
    period.map(|period| {
        let mut interval = time::interval_at(Instant::now() + period, period);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        interval
    })
}

/// A timer tick; a disabled timer never ticks.
async fn tick(interval: &mut Option<Interval>) {
    match interval {
        Some(interval) => {
            interval.tick().await;
        },
        None => std::future::pending().await,
    }
}
