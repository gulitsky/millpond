//! Connection pools: the SQLite settings every connection has to have.

use std::{
    borrow::Cow,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::Duration,
};

use sqlx::{
    SqliteConnection, SqlitePool, Transaction,
    sqlite::{SqliteAutoVacuum, SqliteConnectOptions, SqlitePoolOptions, SqliteSynchronous},
};

use crate::{Db, Error, Role};

/// The write pool: exactly one connection, `BEGIN IMMEDIATE` transactions.
///
/// One connection is deliberate. Writers wait for each other in the pool's
/// queue rather than inside SQLite, where a deferred transaction that decides
/// to write can only fail with `SQLITE_BUSY` instead of waiting. For the same
/// reason [`Writer::begin`] takes the write lock up front.
///
/// It is not a [`SqlitePool`] and does not deref to one, so code that takes
/// a pool cannot open a deferred transaction on it by accident. Statements
/// outside a transaction go through [`Writer::pool`].
#[derive(Debug, Clone)]
pub struct Writer(SqlitePool);

impl Writer {
    /// A `BEGIN IMMEDIATE` transaction: the write lock is taken at once.
    pub async fn begin(&self) -> Result<Transaction<'static, sqlx::Sqlite>, sqlx::Error> {
        self.0.begin_with("BEGIN IMMEDIATE").await
    }

    /// The pool itself, for single statements outside a transaction.
    ///
    /// Its own `begin` opens a deferred transaction: use [`Writer::begin`].
    #[must_use]
    pub fn pool(&self) -> &SqlitePool {
        &self.0
    }

    /// Close the pool, waiting for its connection to be returned.
    pub async fn close(&self) {
        self.0.close().await;
    }
}

/// How to open a database.
///
/// The defaults are what almost every application wants: WAL, `synchronous =
/// NORMAL`, foreign keys, `trusted_schema = OFF`, `mmap` as large as the
/// SQLite build allows. The
/// methods change them for both pools at once; each role has its own default
/// cache size, but one set here applies to both.
#[derive(Debug, Clone)]
pub struct Options {
    busy_timeout: Duration,
    cache_size_kib: Option<u64>,
    mmap_size: u64,
    wal_autocheckpoint: Option<u64>,
    incremental_vacuum: bool,
    pragmas: Vec<(Cow<'static, str>, Cow<'static, str>)>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            busy_timeout: Duration::from_secs(5),
            cache_size_kib: None,
            // SQLite clamps it to SQLITE_MAX_MMAP_SIZE, 2 GiB in the build
            // sqlx bundles; a build with a higher limit gets more.
            mmap_size: 32 << 30,
            wal_autocheckpoint: None,
            incremental_vacuum: true,
            pragmas: Vec::new(),
        }
    }
}

impl Options {
    /// The defaults.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// How long a statement waits for someone else's lock before returning
    /// `SQLITE_BUSY`.
    #[must_use]
    pub fn busy_timeout(mut self, timeout: Duration) -> Self {
        self.busy_timeout = timeout;
        self
    }

    /// `cache_size` of every connection, in KiB.
    #[must_use]
    pub fn cache_size_kib(mut self, size: u64) -> Self {
        self.cache_size_kib = Some(size);
        self
    }

    /// `mmap_size`, in bytes; `0` turns memory-mapped reads off.
    ///
    /// With `mmap` an I/O error on the database file arrives as a signal that
    /// kills the process rather than as `SQLITE_IOERR`. Turn it off for a
    /// file on storage that can fail under a running process.
    #[must_use]
    pub fn mmap_size(mut self, size: u64) -> Self {
        self.mmap_size = size;
        self
    }

    /// `wal_autocheckpoint`, in pages; `0` turns automatic checkpoints off,
    /// leaving them to [`Writer::maintain`] or another process.
    #[must_use]
    pub fn wal_autocheckpoint(mut self, pages: u64) -> Self {
        self.wal_autocheckpoint = Some(pages);
        self
    }

    /// Whether a new database is created with `auto_vacuum = INCREMENTAL`;
    /// on by default. [`Writer::maintain`] then gives pages freed by deletes
    /// and rebuilds back to the file system, rather than the file staying at
    /// its largest for good.
    ///
    /// It decides only how a database is created: an existing file keeps its
    /// `auto_vacuum` until a full `VACUUM`.
    #[must_use]
    pub fn incremental_vacuum(mut self, on: bool) -> Self {
        self.incremental_vacuum = on;
        self
    }

    /// Any other pragma.
    ///
    /// It is interpolated into `PRAGMA name = value;` as is: SQLite cannot bind
    /// a parameter to a pragma. Only for values known at build time, never for
    /// user input. [`Options::open`] rejects characters that could end the
    /// statement.
    #[must_use]
    pub fn pragma(
        mut self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) -> Self {
        self.pragmas.push((name.into(), value.into()));
        self
    }

    /// Open a pair of pools over a file: a writer and a reader.
    ///
    /// The writer opens first and connects: a read-only connection can create
    /// neither the database file nor its WAL.
    pub async fn open(&self, path: impl AsRef<Path>) -> Result<Db, Error> {
        let path = path.as_ref();

        let rw = self.open_read_write(path).await?;
        let ro = match self.open_read_only(path).await {
            Ok(ro) => ro,
            Err(error) => {
                rw.close().await;
                return Err(error);
            },
        };

        Ok(Db { rw, ro })
    }

    /// The writer alone. The file is created if it is missing.
    pub async fn open_read_write(&self, path: impl AsRef<Path>) -> Result<Writer, Error> {
        let path = path.as_ref();
        let connect = self
            .connect_options(Role::ReadWrite)?
            .filename(path)
            .create_if_missing(true);

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .idle_timeout(Duration::from_secs(60 * 60))
            // A file connection does not go stale; replacing it only throws
            // away its page cache.
            .max_lifetime(None)
            .after_connect(|conn, _| Box::pin(set_wal(conn)))
            .connect_with(connect)
            .await
            .map_err(open_error(Role::ReadWrite, path.display()))?;

        Ok(Writer(pool))
    }

    /// The reader alone: opened read-only, one connection per core, from 2 to
    /// 8.
    ///
    /// The database and its WAL must already exist: a read-only connection
    /// cannot create them.
    pub async fn open_read_only(&self, path: impl AsRef<Path>) -> Result<SqlitePool, Error> {
        let path = path.as_ref();
        let connect = self
            .connect_options(Role::ReadOnly)?
            .filename(path)
            .read_only(true);

        let parallelism = thread::available_parallelism().map_or(2, |n| n.get());
        let size = u32::try_from(parallelism.clamp(2, 8)).unwrap_or(2);

        SqlitePoolOptions::new()
            .max_connections(size)
            .idle_timeout(Duration::from_secs(15 * 60))
            .max_lifetime(None)
            .after_connect(|conn, _| Box::pin(set_wal(conn)))
            .connect_with(connect)
            .await
            .map_err(open_error(Role::ReadOnly, path.display()))
    }

    /// A new database in memory, a distinct one per call. For tests and
    /// scratch work.
    ///
    /// One connection the pool never closes on a timeout: an in-memory
    /// database lives as long as a connection to it is open.
    pub async fn open_memory(&self) -> Result<Writer, Error> {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "file:millpond-memory-{}",
            SEQ.fetch_add(1, Ordering::Relaxed)
        );

        let connect = self
            .connect_options(Role::ReadWrite)?
            .filename(&name)
            .in_memory(true);

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .min_connections(1)
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_with(connect)
            .await
            .map_err(open_error(Role::ReadWrite, &name))?;

        Ok(Writer(pool))
    }

    fn connect_options(&self, role: Role) -> Result<SqliteConnectOptions, Error> {
        // The reader needs no `query_only`: it is opened read-only, which is
        // stricter.
        let (cache_kib, role_pragmas): (u64, &[(&str, &str)]) = match role {
            Role::ReadWrite => (64_000, &[
                // Without it the `optimize` below, whose mask leaves out the
                // automatic limit, would analyze a big database in full.
                ("analysis_limit", "1000"),
                ("optimize", "0x10002"),
                // A WAL that a burst of writes grew is cut back to this after
                // a checkpoint, rather than kept at its largest for good.
                ("journal_size_limit", "67108864"),
            ]),
            Role::ReadOnly => (16_000, &[]),
        };

        // No `journal_mode` here on purpose: `set_wal` sets it, with retries.
        // `foreign_keys` and `busy_timeout` restate sqlx's defaults, so that
        // they do not depend on them.
        let mut options = SqliteConnectOptions::new()
            .busy_timeout(self.busy_timeout)
            .foreign_keys(true)
            .synchronous(SqliteSynchronous::Normal)
            // Functions with side effects stay out of views, triggers and
            // defaults stored in the file.
            .pragma("trusted_schema", "OFF")
            .pragma("mmap_size", self.mmap_size.to_string())
            .pragma(
                "cache_size",
                format!("-{}", self.cache_size_kib.unwrap_or(cache_kib)),
            );

        for &(name, value) in role_pragmas {
            options = options.pragma(name, value);
        }
        // auto_vacuum before the first table, which the writer creates.
        if self.incremental_vacuum && role == Role::ReadWrite {
            options = options.auto_vacuum(SqliteAutoVacuum::Incremental);
        }
        if let Some(pages) = self.wal_autocheckpoint {
            options = options.pragma("wal_autocheckpoint", pages.to_string());
        }
        for (name, value) in &self.pragmas {
            const DISALLOWED: &[char] = &[';', '\0', '\r', '\n'];
            if name.contains(DISALLOWED) || value.contains(DISALLOWED) {
                return Err(Error::Pragma {
                    name: name.to_string(),
                    value: value.to_string(),
                });
            }
            options = options.pragma(name.clone(), value.clone());
        }

        Ok(options)
    }
}

fn open_error(role: Role, path: impl ToString) -> impl FnOnce(sqlx::Error) -> Error {
    move |source| Error::Open {
        role,
        path: path.to_string(),
        source,
    }
}

/// How many times, and how far apart, switching to WAL is retried.
///
/// Switching to WAL needs exclusive access, and SQLite reports the conflict at
/// once rather than waiting it out like an ordinary lock under `busy_timeout`.
/// A connection opened while another one writes fails for a reason that clears
/// within milliseconds; at startup, when several processes open and migrate a
/// new database at once, that is not rare. Only this pragma is retried: the
/// others either apply or are wrong, and a retry would only delay the error.
///
/// A switch that cannot happen is not an error to SQLite: the pragma answers
/// with the mode that stayed. That answer is checked, and retried the same way.
const WAL_ATTEMPTS: u32 = 5;
const WAL_BACKOFF: Duration = Duration::from_millis(5);

async fn set_wal(conn: &mut SqliteConnection) -> Result<(), sqlx::Error> {
    let mut backoff = WAL_BACKOFF;
    let mut attempt = 1;

    loop {
        let result = sqlx::query_as::<_, (String,)>("PRAGMA journal_mode = WAL;")
            .fetch_one(&mut *conn)
            .await
            .and_then(|(mode,)| {
                if mode.eq_ignore_ascii_case("wal") {
                    Ok(())
                } else {
                    Err(sqlx::Error::Configuration(
                        format!("journal_mode stayed {mode}, not WAL").into(),
                    ))
                }
            });

        match result {
            Ok(()) => {
                // Only a retry is worth reporting: the first attempt succeeding
                // is the ordinary path of every connection.
                if attempt > 1 {
                    tracing::debug!(attempts = attempt, "journal_mode = WAL retried");
                }
                return Ok(());
            },
            Err(error) if attempt >= WAL_ATTEMPTS => return Err(error),
            Err(_) => {
                tokio::time::sleep(backoff).await;
                backoff *= 2;
                attempt += 1;
            },
        }
    }
}
