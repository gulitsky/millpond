//! Maintenance: who checkpoints, what is left after shutdown, what gets logged.
//!
//! The loop and the checks run in one task via `join!`, and shutdown is
//! just a `sleep`: this way the `tracing` subscriber installed on the test
//! thread sees everything the loop logs.
//!
//! Every test installs a subscriber, even one that never reads the log:
//! `tracing` caches whether anyone is interested in a callsite, and a test
//! without a subscriber running in parallel can mark it uninteresting for all.

mod common;

use std::time::Duration;

use common::Log;
use millpond::{Maintenance, Options, Writer};
use tempfile::TempDir;
use tokio::time::{sleep, timeout};

const TICK: Duration = Duration::from_millis(10);
const RUN: Duration = Duration::from_millis(50);

async fn autocheckpoint(pool: &Writer) -> i64 {
    let (pages,): (i64,) = sqlx::query_as("PRAGMA wal_autocheckpoint")
        .fetch_one(pool.pool())
        .await
        .expect("wal_autocheckpoint is readable");
    pages
}

async fn file_db(dir: &TempDir) -> Writer {
    Options::new()
        .open_read_write(dir.path().join("maintain.sqlite3"))
        .await
        .expect("database opens")
}

#[tokio::test]
async fn stops_with_shutdown_even_with_nothing_to_do() {
    let (_log, _guard) = Log::capture();
    let db = Options::new()
        .open_memory()
        .await
        .expect("in-memory database");
    let options = Maintenance::new()
        .optimize_period(None)
        .checkpoint_period(None);

    timeout(Duration::from_secs(1), db.maintain(&options, sleep(RUN)))
        .await
        .expect("loop stopped");
}

#[tokio::test]
async fn runs_checkpoints_and_optimize() {
    let dir = TempDir::new().expect("temp dir");
    let db = file_db(&dir).await;
    let (log, _guard) = Log::capture();

    let options = Maintenance::new()
        .optimize_period(TICK)
        .checkpoint_period(TICK);
    timeout(Duration::from_secs(1), db.maintain(&options, sleep(RUN)))
        .await
        .expect("loop stopped");

    let log = log.text();
    assert!(log.contains("checkpoint completed"), "{log}");
    assert!(log.contains("optimize completed"), "{log}");
    assert!(log.contains("database maintenance stopped"), "{log}");
}

/// The timer adds to SQLite's automatic checkpoints: turning those off would
/// let the WAL grow unbounded between ticks.
#[tokio::test]
async fn leaves_automatic_checkpoints_on() {
    let (_log, _guard) = Log::capture();
    let dir = TempDir::new().expect("temp dir");
    let db = file_db(&dir).await;
    let before = autocheckpoint(&db).await;
    assert!(before > 0, "after open, SQLite checkpoints on its own");

    let options = Maintenance::new().checkpoint_period(TICK);
    let ((), during) = tokio::join!(db.maintain(&options, sleep(RUN)), async {
        sleep(RUN / 2).await;
        autocheckpoint(&db).await
    });

    assert_eq!(during, before);
    assert_eq!(autocheckpoint(&db).await, before);
}

#[tokio::test]
async fn runs_quick_check_on_a_timer() {
    let dir = TempDir::new().expect("temp dir");
    let db = file_db(&dir).await;
    let (log, _guard) = Log::capture();

    let options = Maintenance::new()
        .checkpoint_period(None)
        .optimize_period(None)
        .quick_check_period(TICK);
    timeout(Duration::from_secs(1), db.maintain(&options, sleep(RUN)))
        .await
        .expect("loop stopped");

    let log = log.text();
    assert!(log.contains("quick check passed"), "{log}");
}

#[tokio::test]
async fn quick_check_passes_on_a_sound_database() {
    let _log = common::quiet();
    let dir = TempDir::new().expect("temp dir");
    let db = file_db(&dir).await;
    sqlx::raw_sql("CREATE TABLE t (x TEXT); INSERT INTO t VALUES ('a');")
        .execute(db.pool())
        .await
        .expect("write");

    db.quick_check().await.expect("sound");
}

#[tokio::test]
async fn external_checkpoints_are_left_to_the_other_process() {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("external.sqlite3");
    let db = Options::new()
        .open_read_write(&path)
        .await
        .expect("database opens");

    sqlx::raw_sql("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t DEFAULT VALUES;")
        .execute(db.pool())
        .await
        .expect("write");
    let before = autocheckpoint(&db).await;

    let (log, _guard) = Log::capture();
    let options = Maintenance::new()
        .checkpoint_period(TICK)
        .external_checkpoints();
    let ((), during) = tokio::join!(db.maintain(&options, sleep(RUN)), async {
        sleep(RUN / 2).await;
        autocheckpoint(&db).await
    });

    assert_eq!(during, before, "wal_autocheckpoint is untouched");

    // A final TRUNCATE would have left the WAL empty.
    let mut wal = path.into_os_string();
    wal.push("-wal");
    let size = std::fs::metadata(&wal).expect("WAL exists").len();
    assert!(size > 0, "WAL is left to the external process");

    let log = log.text();
    assert!(!log.contains("mode="), "no checkpoints ran:\n{log}");
}

#[tokio::test]
async fn failed_final_checkpoint_is_only_logged() {
    let dir = TempDir::new().expect("temp dir");
    let db = file_db(&dir).await;
    let (log, _guard) = Log::capture();

    let options = Maintenance::new().checkpoint_period(TICK);
    // A closed pool is the surest way to make the final checkpoint fail.
    let run = tokio::join!(db.maintain(&options, sleep(RUN)), async {
        sleep(RUN / 2).await;
        db.close().await;
    });
    timeout(Duration::from_secs(1), async { run })
        .await
        .expect("loop stopped");

    let log = log.text();
    assert!(log.contains("WARN"), "{log}");
    assert!(log.contains("final checkpoint failed"), "{log}");
}

#[tokio::test]
async fn warns_once_outside_wal() {
    let db = Options::new()
        .open_memory()
        .await
        .expect("in-memory database");
    let (log, _guard) = Log::capture();

    let options = Maintenance::new().checkpoint_period(TICK);
    db.maintain(&options, sleep(RUN)).await;

    let log = log.text();
    assert!(log.contains("checkpoints have no effect"), "{log}");
    assert!(log.contains("journal_mode=memory"), "{log}");
    assert_eq!(
        log.matches("checkpoints have no effect").count(),
        1,
        "{log}"
    );
}
