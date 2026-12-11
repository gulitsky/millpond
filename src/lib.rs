//! An opinionated SQLite setup over [sqlx]: role-appropriate pools, sane
//! pragmas, a schema migrated from a single declaration of it, and a
//! maintenance loop that keeps the WAL in check.
//!
//! A usable SQLite setup is not `SqlitePool::connect`. It takes a dozen
//! pragmas that have to run on *every* pooled connection. It takes a writer
//! pool of one connection, so that transactions do not run into
//! `SQLITE_BUSY`, and a separate reader pool that can use all cores.
//!
//! ```no_run
//! # async fn run() -> millpond::Result<()> {
//! use millpond::{Migration, Options};
//!
//! let db = Options::new().open("app.sqlite3").await?;
//! db.rw
//!     .migrate(&Migration::new("CREATE TABLE items (name TEXT NOT NULL);"))
//!     .await?;
//!
//! let mut tx = db.rw.begin().await?; // BEGIN IMMEDIATE
//! sqlx::query("INSERT INTO items (name) VALUES (?)")
//!     .bind("item")
//!     .execute(&mut *tx)
//!     .await?;
//! tx.commit().await?;
//!
//! let (count,): (i64,) = sqlx::query_as("SELECT count(*) FROM items")
//!     .fetch_one(&db.ro)
//!     .await?;
//!
//! db.close().await;
//! # Ok(())
//! # }
//! ```
//!
//! # What gets configured
//!
//! Applied to every connection of every pool:
//!
//! | pragma | value |
//! | --- | --- |
//! | `journal_mode` | `WAL` |
//! | `synchronous` | `NORMAL` |
//! | `foreign_keys` | `on` |
//! | `busy_timeout` | `5000` |
//! | `trusted_schema` | `OFF` |
//! | `mmap_size` | 32 GiB, clamped to what the SQLite build allows (2 GiB in sqlx's) |
//!
//! And per role:
//!
//! | | read-write | read-only |
//! | --- | --- | --- |
//! | open mode | create if missing | read-only |
//! | transactions | `BEGIN IMMEDIATE` via [`Writer::begin`] | deferred |
//! | `cache_size` | `-64000` (≈62 MiB) | `-16000` (≈16 MiB) |
//! | also sets | `analysis_limit`, `optimize`, `journal_size_limit` (64 MiB), `auto_vacuum` (new files) | — |
//! | max connections | 1 | cores, clamped to 2–8 |
//! | idle timeout | 1 hour | 15 minutes |
//!
//! [sqlx]: https://docs.rs/sqlx

mod error;
mod maintain;
mod migrate;
mod plan;
mod pool;
mod schema;

pub use error::{BoxError, Error, Result, Role};
pub use maintain::Maintenance;
pub use migrate::{Migration, PremigrationFuture};
pub use plan::{Applied, ForeignKeyViolation, Plan, RebuildStep, Refusal, Step, StepKind};
pub use pool::{Options, Writer};
pub use schema::ObjectKind;
use sqlx::SqlitePool;

/// A pair of pools over one file: [`Db::rw`] for what writes and [`Db::ro`]
/// for what only reads.
///
/// Neither role is required: [`Options::open_read_write`] and
/// [`Options::open_read_only`] open one pool each.
#[derive(Debug, Clone)]
pub struct Db {
    /// The writer: one connection, `BEGIN IMMEDIATE`.
    pub rw: Writer,
    /// The reader: opened read-only, one connection per core, from 2 to 8.
    pub ro: SqlitePool,
}

impl Db {
    /// Close both pools.
    ///
    /// The reader closes first. The last connection to a database checkpoints
    /// the WAL and deletes it, and the writer is the one that can.
    pub async fn close(&self) {
        self.ro.close().await;
        self.rw.close().await;
    }
}
