# millpond

[![CI](https://github.com/gulitsky/millpond/actions/workflows/ci.yml/badge.svg)](https://github.com/gulitsky/millpond/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/millpond.svg)](https://crates.io/crates/millpond)
[![docs.rs](https://docs.rs/millpond/badge.svg)](https://docs.rs/millpond)
[![License](https://img.shields.io/crates/l/millpond.svg)](LICENSE)

An opinionated SQLite setup for Rust over [sqlx]: role-appropriate pools, sane
pragmas, a schema migrated from a single declaration of it, and a maintenance
loop that keeps the WAL in check.

A usable SQLite setup is not `SqlitePool::connect`. It takes:

- a handful of pragmas that have to run on *every* pooled connection;
- a writer pool limited to one connection, so transaction upgrades cannot
  deadlock;
- a separate reader pool that can actually use all cores;
- something that checkpoints the WAL so it does not grow without bound;
- a way to change a table definition in a database whose `ALTER TABLE` mostly
  cannot.

## Install

```bash
cargo add millpond
```

SQLite comes with it: sqlx builds it from source. The SQLite version is
therefore part of your build rather than of the machine it runs on, and the
3.37 that declarative migration needs is always there.

## Quick start

```rust
use millpond::{Maintenance, Migration, Options};

let db = Options::new()
    .busy_timeout(Duration::from_secs(3))
    .open("app.sqlite3")
    .await?;

db.rw.migrate(&Migration::new(include_str!("schema.sql"))).await?;

let maintenance = tokio::spawn({
    let rw = db.rw.clone();
    async move { rw.maintain(&Maintenance::new(), shutdown_signal()).await }
});

let mut tx = db.rw.begin().await?; // BEGIN IMMEDIATE
sqlx::query("INSERT INTO items (name) VALUES (?);")
    .bind(name)
    .execute(&mut *tx)
    .await?;
tx.commit().await?;

let count: i64 = sqlx::query_scalar("SELECT count(*) FROM items;")
    .fetch_one(&db.ro)
    .await?;

maintenance.await?;
db.close().await;
```

`db.rw` is a `Writer`: its `begin` takes the write lock up front, and
`db.rw.pool()` runs single statements. It deliberately does not deref to a
`SqlitePool`, whose `begin` would open a deferred transaction. `db.ro` is a
plain `SqlitePool`. Use the writer for statements that write and the reader for
the ones that only read.

`Options::open_read_write`, `open_read_only` and `open_memory` each open a
single pool. They cover a read replica, a write-only worker, or a test on a
fresh in-memory database.

## Declarative migrations

You keep one file: the schema you want. The migration works out how to get
there.

There are no numbered migration files and no table recording which ones have
run. The schema the database holds is the only state, so nothing can disagree
with it about what has been applied. A restored backup, a database three
versions behind, and one built this morning all converge to the same place.

The declaration is executed into a throwaway in-memory database. What SQLite
stored there is compared with what it stored in yours. Both sides went through
the same parser, so this crate never parses SQL. That includes the statement
rewrites a rebuild needs, which come from asking SQLite to rename a table and
reading back the text it wrote.

Changed tables are replaced by [the procedure SQLite
documents](https://www.sqlite.org/lang_altertable.html#otheralter):

1. Build the new table beside the old one.
2. Copy the shared columns.
3. Drop the old table.
4. Rename the new one into place.

All of it runs in one `BEGIN IMMEDIATE` transaction on the writer's own
connection, with foreign keys off and a `PRAGMA foreign_key_check` before the
commit. Either the whole migration lands or none of it does. Violations the
database held before the migration are logged, not refused. After a migration
that changed something, `PRAGMA optimize` restores the statistics a rebuild
dropped.

| change | what happens |
| --- | --- |
| new table, index, view, trigger | created |
| index, view or trigger no longer declared | dropped — they hold no data |
| changed index, view or trigger | dropped and recreated |
| new column at the end, nullable or with a default | `ALTER TABLE ... ADD COLUMN`, rows untouched |
| new column elsewhere, or a generated one | table rebuilt, existing rows carried over |
| column no longer declared, with `allow_drop()` | `ALTER TABLE ... DROP COLUMN`, indexes untouched |
| reformatting: comments, whitespace, keyword case | nothing |
| changed type, constraint, `STRICT`, column order | table rebuilt |
| `AUTOINCREMENT` counter | preserved across the rebuild |

`migrate` returns `Applied`: how many statements ran, how many rows were
written, and how long it took.

### What it refuses

A refusal is `Error::Refused(Vec<Refusal>)`. It lists every problem at once,
not one per run:

| `Refusal` | why | way out |
| --- | --- | --- |
| `UndeclaredTable`, `UndeclaredColumn` | dropping is indistinguishable from renaming | `allow_drop()`, or a premigration that renames |
| `TableDeclaredAs` | replacing a table with a view of that name drops it all the same | `allow_drop()` |
| `NotNullWithoutDefault` | nothing says what existing rows should hold | a default, or a premigration that fills them |
| `VirtualTableChanged` | a second virtual table with the same content cannot be built | a premigration |

### Premigrations, seeds, ignores

- **`premigration`** is a function that runs before the comparison, inside the
  migration's transaction. Renames go here, and so do backfills. It asks the
  database what it holds rather than remembering what it has done.
- **`seed`** is a script of rows the schema takes for granted. It runs on
  every migration, so it has to converge: `INSERT OR IGNORE` or `ON CONFLICT DO
  NOTHING`.
- **`ignore`** takes `LIKE` patterns for objects another tool keeps in the same
  database, such as Litestream's `\_litestream\_%`.

### Seeing the plan first

`plan()` returns a `Plan`: the statements a migration would run, in order. It
applies none of them. Each `Step` carries its `StepKind`, so a deployment check
can fail on a rebuild without matching statement text:

```rust
let plan = db.rw.plan(&migration).await?;
if plan.iter().any(|s| matches!(s.kind(), StepKind::Rebuild(_))) {
    println!("{plan}");
}
```

### Limits worth knowing

- **A rebuild copies the table and rebuilds its indexes**, holding the write
  lock while it runs.
- **Two versions of an application on one file will fight.** Each pulls the
  schema toward its own declaration on every start.
- **Views and triggers are dropped and recreated whenever any table is
  rebuilt**, even unrelated ones. They hold no data, so this is cheap.

## Maintenance

`Writer::maintain` runs until the shutdown future completes:

| task | default period | option |
| --- | --- | --- |
| `PRAGMA wal_checkpoint(PASSIVE)` | 1 minute | `checkpoint_period` |
| `PRAGMA optimize` | 4 hours | `optimize_period` |
| `PRAGMA quick_check` | off | `quick_check_period` |

SQLite's own automatic checkpoints stay on; the timer adds to them. After five
passive checkpoints in a row fall short, the loop tries one
`wal_checkpoint(TRUNCATE)`. On shutdown it runs a final `TRUNCATE` too. A
checkpoint that fails or that a reader keeps from finishing is logged and
nothing more. The WAL stays on disk, and the next connection to open the
database applies it.

`optimize` runs as `PRAGMA optimize=0x10002`, which checks every table: reads
go through the reader pool, so the writer has no idea which tables they use.
SQLite interrupts it after 30 seconds, or at once on shutdown. New databases
are created with `auto_vacuum=INCREMENTAL` (`Options::incremental_vacuum(false)`
turns it off), and the same tick gives their free pages back to the file
system. An existing file keeps its `auto_vacuum` until a full `VACUUM`.

`Writer::quick_check` runs `PRAGMA quick_check` on demand, and
`Maintenance::quick_check_period` on a timer; it is off by default.

If another process owns checkpointing, use `Maintenance::external_checkpoints()`.
[Litestream](https://litestream.io) is the usual case. The loop then only
optimizes. Open such a database with `Options::wal_autocheckpoint(0)`.

## What gets configured

Applied to every connection of every pool:

| pragma | value |
| --- | --- |
| `journal_mode` | `WAL` |
| `synchronous` | `NORMAL` |
| `foreign_keys` | `on` |
| `busy_timeout` | `5000` |
| `trusted_schema` | `OFF` |
| `mmap_size` | 32 GiB, clamped by SQLite to 2 GiB in sqlx's build |

And per role:

| | read-write | read-only |
| --- | --- | --- |
| `cache_size` | `-64000` (≈62 MiB) | `-16000` (≈16 MiB) |
| opened | read-write, created if missing | read-only |
| also sets | `analysis_limit=1000`, `optimize=0x10002`, `journal_size_limit` 64 MiB, `auto_vacuum=INCREMENTAL` for a new file | — |
| max connections | 1 | cores, clamped to 2–8 |
| idle timeout | 1 hour | 15 minutes |

### Trade-offs

- **`synchronous=NORMAL`** keeps the database consistent, but a power loss can
  roll back the last transactions. A crash of the process loses nothing. Set
  `Options::pragma("synchronous", "FULL")` if that matters.
- **`mmap`**: an I/O error on the file kills the process with a signal
  instead of returning `SQLITE_IOERR`. `Options::mmap_size(0)` turns it off.
- **`analysis_limit`** makes every `ANALYZE` on the writer approximate, and
  approximate analysis builds no `sqlite_stat4`.
- **WAL needs shared memory**, so the database cannot live on a network file
  system.
- **One copy of SQLite per process.** A second one, such as rusqlite with its
  own bundled build, does not see the first one's POSIX locks, and the two can
  corrupt the file between them.

## Development

```bash
cargo nextest run
cargo clippy --all-targets -- -D warnings
cargo +nightly fmt # .rustfmt.toml uses unstable features
```

## License

[MIT](LICENSE)

[sqlx]: https://github.com/launchbadge/sqlx
