//! Pools: roles, pragmas, in-memory database isolation.

use std::time::Duration;

use millpond::{Error, Options};
use sqlx::SqlitePool;
use tempfile::TempDir;

async fn text(pool: &SqlitePool, sql: &'static str) -> String {
    let (value,): (String,) = sqlx::query_as(sql)
        .fetch_one(pool)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    value
}

async fn int(pool: &SqlitePool, sql: &'static str) -> i64 {
    let (value,): (i64,) = sqlx::query_as(sql)
        .fetch_one(pool)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    value
}

#[tokio::test]
async fn pair_writes_through_rw_and_reads_through_ro() {
    let dir = TempDir::new().expect("temp dir");
    let db = Options::new()
        .open(dir.path().join("pair.sqlite3"))
        .await
        .expect("pair opens");

    sqlx::raw_sql("CREATE TABLE test (val TEXT); INSERT INTO test (val) VALUES ('hello');")
        .execute(db.rw.pool())
        .await
        .expect("writer pool writes");

    assert_eq!(text(&db.ro, "SELECT val FROM test").await, "hello");

    let error = sqlx::query("INSERT INTO test (val) VALUES ('world')")
        .execute(&db.ro)
        .await;
    assert!(error.is_err(), "reader pool does not write");

    db.close().await;
}

#[tokio::test]
async fn both_pools_run_in_wal() {
    let dir = TempDir::new().expect("temp dir");
    let db = Options::new()
        .open(dir.path().join("wal.sqlite3"))
        .await
        .expect("pair opens");

    assert_eq!(text(db.rw.pool(), "PRAGMA journal_mode").await, "wal");
    assert_eq!(text(&db.ro, "PRAGMA journal_mode").await, "wal");

    db.close().await;
}

#[tokio::test]
async fn roles_get_their_own_settings() {
    let dir = TempDir::new().expect("temp dir");
    let db = Options::new()
        .open(dir.path().join("roles.sqlite3"))
        .await
        .expect("pair opens");

    assert_eq!(int(db.rw.pool(), "PRAGMA cache_size").await, -64000);
    assert_eq!(int(&db.ro, "PRAGMA cache_size").await, -16000);
    assert_eq!(
        int(db.rw.pool(), "PRAGMA journal_size_limit").await,
        64 << 20
    );
    assert_eq!(
        int(db.rw.pool(), "PRAGMA auto_vacuum").await,
        2,
        "incremental"
    );
    for pool in [db.rw.pool(), &db.ro] {
        assert_eq!(int(pool, "PRAGMA trusted_schema").await, 0);
    }

    db.close().await;
}

#[tokio::test]
async fn options_reach_both_pools() {
    let dir = TempDir::new().expect("temp dir");
    let db = Options::new()
        .busy_timeout(Duration::from_secs(3))
        .pragma("foreign_keys", "off")
        .open(dir.path().join("options.sqlite3"))
        .await
        .expect("pair opens");

    for pool in [db.rw.pool(), &db.ro] {
        assert_eq!(int(pool, "PRAGMA busy_timeout").await, 3000);
        assert_eq!(int(pool, "PRAGMA foreign_keys").await, 0);
    }

    db.close().await;
}

#[tokio::test]
async fn unreachable_path_fails_to_open() {
    let dir = TempDir::new().expect("temp dir");
    let result = Options::new()
        .open(dir.path().join("missing-dir").join("pair.sqlite3"))
        .await;

    assert!(result.is_err(), "no directory, no database");
}

#[tokio::test]
async fn pragma_with_statement_terminator_is_refused() {
    let result = Options::new()
        .pragma("foreign_keys", "off; DROP TABLE users")
        .open_memory()
        .await;

    assert!(matches!(result, Err(Error::Pragma { .. })));
}

#[tokio::test]
async fn memory_databases_are_distinct() {
    let one = Options::new().open_memory().await.expect("first database");
    let two = Options::new().open_memory().await.expect("second database");

    sqlx::raw_sql("CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (1);")
        .execute(one.pool())
        .await
        .expect("first one writes");

    let error = sqlx::query("SELECT * FROM t").execute(two.pool()).await;
    assert!(
        error.is_err(),
        "second one does not see the first one's table"
    );
}

#[tokio::test]
async fn writer_transactions_are_immediate() {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("immediate.sqlite3");
    let db = Options::new().open(&path).await.expect("pair opens");
    sqlx::query("CREATE TABLE t (x INTEGER)")
        .execute(db.rw.pool())
        .await
        .expect("table");

    // The second writer is a separate pool on the same file that does not wait
    // for locks.
    let other = Options::new()
        .busy_timeout(Duration::ZERO)
        .open_read_write(&path)
        .await
        .expect("second writer pool");

    // The transaction has written nothing yet but already holds the write lock,
    // so the second writer hits it immediately.
    let tx = db.rw.begin().await.expect("BEGIN IMMEDIATE");

    let blocked = sqlx::query("INSERT INTO t VALUES (1)")
        .execute(other.pool())
        .await;
    assert!(
        blocked.is_err(),
        "write lock is held by the first transaction"
    );

    tx.rollback().await.expect("rollback");
    other.close().await;
    db.close().await;
}

#[tokio::test]
async fn close_closes_both_pools() {
    let dir = TempDir::new().expect("temp dir");
    let db = Options::new()
        .open(dir.path().join("close.sqlite3"))
        .await
        .expect("pair opens");

    db.close().await;

    assert!(db.rw.pool().is_closed());
    assert!(db.ro.is_closed());
}
