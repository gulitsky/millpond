//! Declarative migrations: one schema says what is wanted, and comparison works
//! out how to get there.
//!
//! The declaration is executed into a scratch database in memory, and what
//! SQLite stored there is compared with what it stored in the real one. Both
//! sides went through the same parser, so no SQL is parsed here at all.
//!
//! Tables SQLite cannot change in place are rebuilt by
//! [the documented procedure](https://www.sqlite.org/lang_altertable.html#otheralter):
//! a new table beside the old one, the shared columns copied over, the old one
//! dropped, the new one renamed into place.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    fmt,
    future::Future,
    ops::{Deref, DerefMut},
    pin::Pin,
    sync::Arc,
};

use sqlx::{
    AssertSqlSafe, ConnectOptions, Connection, Sqlite, SqliteConnection, SqlitePool,
    pool::PoolConnection, sqlite::SqliteConnectOptions,
};
use tokio::time::Instant;

use crate::{
    BoxError, Error, Writer,
    plan::{Applied, ForeignKeyViolation, Plan, RebuildStep, Refusal, StepKind},
    schema::{
        Object, ObjectKind, columns, fold, has_rowid, has_rows, normalize, quote_ident,
        quote_string, read_schema, rename, rowid_alias, scratch, sequence_of,
    },
};

/// The prefix of the name a rebuild builds a table under, beside the one it
/// replaces. The procedure requires creating the new table under a name of its
/// own and renaming it into place afterwards: renaming the old one aside would
/// corrupt the references to it.
const TEMP_PREFIX: &str = "millpond_new_";

/// The name both sides of a table comparison are rewritten under, so that a
/// difference in how the name is written does not pass for a difference in the
/// table.
const CANONICAL_NAME: &str = "millpond_canonical";

/// The future a premigration returns.
pub type PremigrationFuture<'c> = Pin<Box<dyn Future<Output = Result<(), BoxError>> + Send + 'c>>;

type Premigration =
    dyn for<'c> Fn(&'c mut SqliteConnection) -> PremigrationFuture<'c> + Send + Sync;

/// A migration: the declared schema, and what comparison cannot work out on
/// its own.
///
/// ```
/// # async fn run(db: millpond::Db) -> Result<(), millpond::Error> {
/// use millpond::Migration;
///
/// let migration = Migration::new("CREATE TABLE tiers (name TEXT PRIMARY KEY);")
///     .seed("INSERT INTO tiers (name) VALUES ('free') ON CONFLICT DO NOTHING;");
/// db.rw.migrate(&migration).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Migration {
    schema: Cow<'static, str>,
    allow_drop: bool,
    ignore: Vec<String>,
    seed: Option<Cow<'static, str>>,
    premigration: Option<Arc<Premigration>>,
}

impl fmt::Debug for Migration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Migration")
            .field("allow_drop", &self.allow_drop)
            .field("ignore", &self.ignore)
            .field("seed", &self.seed.is_some())
            .field("premigration", &self.premigration.is_some())
            .finish_non_exhaustive()
    }
}

impl Migration {
    /// A migration to `schema`: a script of `CREATE` statements that would
    /// build the database from scratch.
    #[must_use]
    pub fn new(schema: impl Into<Cow<'static, str>>) -> Self {
        Self {
            schema: schema.into(),
            allow_drop: false,
            ignore: Vec::new(),
            seed: None,
            premigration: None,
        }
    }

    /// Allow dropping tables and columns the schema no longer declares.
    ///
    /// Without it such a migration is refused: dropping is indistinguishable
    /// from renaming. A schema that renames a column declares exactly what a
    /// schema that drops one and adds another declares. Renames live in
    /// [`Migration::premigration`].
    ///
    /// Indexes, views and triggers are dropped without it: they hold no data,
    /// and the schema is the whole truth about them.
    #[must_use]
    pub fn allow_drop(mut self) -> Self {
        self.allow_drop = true;
        self
    }

    /// Ignore objects whose name matches a `LIKE` pattern, in both directions:
    /// they are neither dropped for being undeclared nor compared with the
    /// declaration.
    ///
    /// This is for tables other tools keep in the same database — such as
    /// Litestream's `_litestream_seq` and `_litestream_lock`, which
    /// [`Migration::allow_drop`] would otherwise offer to drop:
    ///
    /// ```
    /// # use millpond::Migration;
    /// Migration::new("CREATE TABLE t (x TEXT);")
    ///     .allow_drop()
    ///     .ignore(r"\_litestream\_%");
    /// ```
    ///
    /// A table's indexes are ignored with it. Patterns are `LIKE` with a
    /// backslash as the escape: `_` means any character unless written `\_`.
    ///
    /// Since nothing touches such objects, a rebuild does not step them aside
    /// either: an ignored view that reads a declared table makes its rebuild
    /// fail, and an ignored index or trigger on it goes with the old table.
    #[must_use]
    pub fn ignore(mut self, pattern: impl Into<String>) -> Self {
        self.ignore.push(pattern.into());
        self
    }

    /// A script of rows that must exist — the reference tables the schema
    /// relies on. It runs once the schema is in place.
    ///
    /// It runs on every migration, so it has to converge rather than
    /// accumulate: `INSERT OR IGNORE`, `ON CONFLICT DO NOTHING` or `ON
    /// CONFLICT DO UPDATE`. What it inserts goes through the foreign key check
    /// at the end.
    ///
    /// The first two forms stop writing once the rows are there, and a
    /// migration with nothing else to do then skips the check. `ON CONFLICT DO
    /// UPDATE` rewrites its rows every time, and a big database pays for the
    /// check on every start. The debug record `seed applied` shows how many
    /// rows it wrote: a converged seed reports `rows=0`.
    #[must_use]
    pub fn seed(mut self, seed: impl Into<Cow<'static, str>>) -> Self {
        self.seed = Some(seed.into());
        self
    }

    /// A function that runs before the comparison, on the migration's
    /// connection and inside its transaction.
    ///
    /// This is where what comparison cannot deduce lives. Renames above all:
    ///
    /// ```
    /// # use millpond::Migration;
    /// Migration::new("CREATE TABLE users (id INTEGER PRIMARY KEY, handle TEXT);").premigration(
    ///     |conn| {
    ///         Box::pin(async move {
    ///             let (legacy,): (i64,) = sqlx::query_as(
    ///                 "SELECT count(*) FROM pragma_table_info('users') WHERE name = 'nickname'",
    ///             )
    ///             .fetch_one(&mut *conn)
    ///             .await?;
    ///             if legacy > 0 {
    ///                 sqlx::query("ALTER TABLE users RENAME COLUMN nickname TO handle")
    ///                     .execute(&mut *conn)
    ///                     .await?;
    ///             }
    ///             Ok(())
    ///         })
    ///     },
    /// );
    /// ```
    ///
    /// It runs on every migration and decides for itself whether there is
    /// anything to do — by asking the database what it holds, not by
    /// remembering what it has done. There is deliberately no record of
    /// premigrations that ran: that leaves the database nothing to disagree
    /// with.
    ///
    /// An error rolls back the whole migration. It must not commit or roll
    /// back on its own; foreign keys are off for the duration of the
    /// migration.
    #[must_use]
    pub fn premigration<F>(mut self, premigration: F) -> Self
    where
        F: for<'c> Fn(&'c mut SqliteConnection) -> PremigrationFuture<'c> + Send + Sync + 'static,
    {
        self.premigration = Some(Arc::new(premigration));
        self
    }

    fn validate(&self) -> Result<(), Error> {
        if self.ignore.iter().any(|pattern| pattern.trim().is_empty()) {
            return Err(Error::EmptyIgnorePattern);
        }
        Ok(())
    }
}

impl Writer {
    /// Bring the database's schema in line with the declared one: apply
    /// everything [`Writer::plan`] would report, or nothing.
    ///
    /// Three phases in order: the premigration says what comparison could not
    /// deduce, comparison applies the difference, the seed restores the rows
    /// the schema relies on.
    ///
    /// Everything happens on the writer's own connection, in one `BEGIN
    /// IMMEDIATE` transaction, with foreign keys off: a rebuild drops and
    /// creates tables that others point at. Writes through the pool wait for
    /// the migration in the pool's queue, so do not migrate while holding a
    /// transaction of the same writer. The transaction as a whole is checked
    /// with `PRAGMA foreign_key_check` before the commit; violations the
    /// database already held before the migration are logged rather than
    /// refused. Afterwards `foreign_keys` is restored; after a panic or a
    /// cancellation the connection is closed instead, so disabled foreign keys
    /// never reach the pool.
    ///
    /// `BEGIN IMMEDIATE` takes the write lock at once, so several processes
    /// starting together queue up, and the second finds the work done.
    ///
    /// A migration that changed something runs `PRAGMA optimize` after the
    /// commit: a rebuild drops the statistics of the table it replaces.
    ///
    /// A migration with nothing to do says so at debug level; one that changed
    /// something logs each statement at debug and the outcome at info, after
    /// the commit.
    pub async fn migrate(&self, migration: &Migration) -> Result<Applied, Error> {
        migration.validate()?;

        let started = Instant::now();
        let premigrated = migration.premigration.is_some();

        let (statements, rows) =
            migrating(self.pool(), true, async |conn: &mut SqliteConnection| {
                // Rows written before anything, to skip the foreign key check
                // when it has nothing to find.
                let before = total_changes(conn).await?;

                // First: it exists to change what comparison will see.
                if let Some(premigration) = &migration.premigration {
                    premigration(conn).await.map_err(Error::Premigration)?;
                    tracing::debug!("premigration applied");
                }

                let plan = build_plan(migration, conn).await?;
                for step in &plan {
                    tracing::debug!(statement = %step, "applying statement");
                    sqlx::raw_sql(AssertSqlSafe(step.sql().to_owned()))
                        .execute(&mut *conn)
                        .await
                        .map_err(|source| Error::Apply {
                            statement: step.sql().to_owned(),
                            source,
                        })?;
                }

                // Last, once the schema it was written for is in place.
                if let Some(seed) = migration.seed.as_deref().filter(|s| !s.trim().is_empty()) {
                    let seed_before = total_changes(conn).await?;
                    sqlx::raw_sql(AssertSqlSafe(seed.to_owned()))
                        .execute(&mut *conn)
                        .await
                        .map_err(Error::Seed)?;
                    let seed_after = total_changes(conn).await?;

                    // A converged seed writes nothing next time: that is how an
                    // idempotent one differs from one that rewrites everything
                    // on startup.
                    tracing::debug!(rows = seed_after - seed_before, "seed applied");
                }

                let statements = plan.len();
                let rows = total_changes(conn).await? - before;

                // The check reads every row of every table with a foreign key —
                // not a price worth paying on every start for a migration that
                // had nothing to do.
                //
                // A premigration never counts as having done nothing:
                // total_changes does not count rows DDL touches, so a lone
                // ALTER leaves both counters at zero while changing the schema.
                if premigrated || statements > 0 || rows > 0 {
                    check_foreign_keys(self.pool(), conn).await?;
                }

                Ok((statements, rows))
            })
            .await?;

        let applied = Applied {
            statements,
            rows,
            duration: started.elapsed(),
        };

        // After the commit: nothing should announce a migration that a failed
        // commit rolled back.
        if !premigrated && applied.is_noop() {
            tracing::debug!("database schema is up to date");
        } else {
            tracing::info!(
                statements,
                rows,
                duration = ?applied.duration,
                "database schema migrated"
            );

            // Every table, not only those this connection has queried; the
            // writer's analysis_limit keeps it short. The schema is in place
            // either way, so a failure is only worth a warning.
            if let Err(error) = sqlx::query("PRAGMA optimize = 0x10002")
                .execute(self.pool())
                .await
            {
                tracing::warn!(%error, "optimize after migration failed");
            }
        }

        Ok(applied)
    }

    /// The statements that would bring the schema in line with the declared
    /// one, in the order they would run. Applies none of them; empty if the
    /// schemas already match.
    ///
    /// The exception is the premigration: it runs inside a transaction that is
    /// then rolled back, because the plan for a database it has not yet
    /// touched is not the plan [`Writer::migrate`] would apply. Whatever it
    /// does outside the database, the rollback does not undo.
    ///
    /// Fails with [`Error::Refused`] instead of a plan when the migration would
    /// lose data that cannot be restored from the declaration. Every
    /// [`Refusal`] is reported at once.
    pub async fn plan(&self, migration: &Migration) -> Result<Plan, Error> {
        migration.validate()?;

        match &migration.premigration {
            // Nothing to run, so nothing to roll back: comparison only reads.
            None => {
                let mut conn = self.pool().acquire().await?;
                build_plan(migration, &mut conn).await
            },
            Some(premigration) => {
                migrating(self.pool(), false, async |conn: &mut SqliteConnection| {
                    premigration(conn).await.map_err(Error::Premigration)?;
                    build_plan(migration, conn).await
                })
                .await
            },
        }
    }
}

/// Run `work` on the writer's connection with foreign keys off and a
/// transaction open; commit if `commit`, roll back otherwise.
///
/// The pool's own connection, so that the process keeps one writer and its
/// other writes queue in the pool rather than run into `SQLITE_BUSY`.
/// `foreign_keys` is a property of the connection: it is restored at the end,
/// and if the end never comes — a panic, a cancelled future — the connection
/// is closed rather than returned, which also rolls back what is uncommitted.
async fn migrating<T>(
    pool: &SqlitePool,
    commit: bool,
    work: impl AsyncFnOnce(&mut SqliteConnection) -> Result<T, Error>,
) -> Result<T, Error> {
    let mut conn = Closing(pool.acquire().await?, true);

    let (foreign_keys,): (bool,) = sqlx::query_as("PRAGMA foreign_keys")
        .fetch_one(&mut *conn)
        .await?;

    // Inside a transaction this pragma silently does nothing.
    sqlx::raw_sql("PRAGMA foreign_keys = off")
        .execute(&mut *conn)
        .await?;

    let result = async {
        // Not deferred: that would read the schema and ask for the write lock
        // later, and such an upgrade can fail at once instead of waiting out
        // busy_timeout.
        let mut tx = conn.begin_with("BEGIN IMMEDIATE").await?;

        match work(&mut tx).await {
            Ok(value) if commit => {
                tx.commit().await?;
                Ok(value)
            },
            Ok(value) => {
                tx.rollback().await?;
                Ok(value)
            },
            Err(error) => {
                // A failed rollback leaves the connection armed to be closed,
                // and closing rolls back too; its error would add nothing.
                tx.rollback().await.ok();
                Err(error)
            },
        }
    }
    .await;

    // Back to the pool only with foreign keys as they were and no
    // transaction open; otherwise the guard closes it.
    let restore = if foreign_keys {
        "PRAGMA foreign_keys = on"
    } else {
        "PRAGMA foreign_keys = off"
    };
    if !conn.is_in_transaction() && sqlx::raw_sql(restore).execute(&mut *conn).await.is_ok() {
        conn.1 = false;
    }
    result
}

/// A pooled connection that is closed rather than returned to the pool unless
/// disarmed: `.1` says whether it is still armed.
struct Closing(PoolConnection<Sqlite>, bool);

impl Deref for Closing {
    type Target = SqliteConnection;

    fn deref(&self) -> &SqliteConnection {
        &self.0
    }
}

impl DerefMut for Closing {
    fn deref_mut(&mut self) -> &mut SqliteConnection {
        &mut self.0
    }
}

impl Drop for Closing {
    fn drop(&mut self) {
        if self.1 {
            self.0.close_on_drop();
        }
    }
}

/// How many rows this connection has written since it opened: how a migration
/// learns whether what it ran changed anything.
async fn total_changes(conn: &mut SqliteConnection) -> Result<i64, Error> {
    let (changes,): (i64,) = sqlx::query_as("SELECT total_changes()")
        .fetch_one(&mut *conn)
        .await?;
    Ok(changes)
}

/// Broken references per child and parent table.
const VIOLATIONS: &str =
    r#"SELECT "table", parent, count(*) FROM pragma_foreign_key_check GROUP BY 1, 2 ORDER BY 1, 2"#;

/// Violations a migration left behind with foreign keys off.
///
/// The check covers the whole database, so violations that were there before
/// would block every later migration, however unrelated. When it finds any,
/// the database as committed — before this migration — is counted too, through
/// a read-only connection of its own, and only pairs of tables with more
/// violations than before are refused. An in-memory database has no such
/// second view, and there every violation is refused.
async fn check_foreign_keys(pool: &SqlitePool, conn: &mut SqliteConnection) -> Result<(), Error> {
    // One broken reference usually means many, and the first few say as much
    // about the cause as all of them.
    const REPORT: usize = 5;

    let after: Vec<(String, String, i64)> =
        sqlx::query_as(VIOLATIONS).fetch_all(&mut *conn).await?;
    if after.is_empty() {
        return Ok(());
    }

    let before = committed_violations(pool).await;
    let (old, new): (Vec<_>, Vec<_>) = after.into_iter().partition(|(child, parent, count)| {
        before.get(&(child.clone(), parent.clone())) >= Some(count)
    });

    if !old.is_empty() {
        let pairs: Vec<String> = old.iter().map(|(c, p, _)| format!("{c} -> {p}")).collect();
        tracing::warn!(pairs = ?pairs, "foreign key violations predate the migration");
    }
    if new.is_empty() {
        return Ok(());
    }

    Err(Error::ForeignKeys(
        new.into_iter()
            .take(REPORT)
            .map(|(child, parent, _)| ForeignKeyViolation { child, parent })
            .collect(),
    ))
}

/// Violations in the database as last committed, or none if it cannot be
/// opened a second time.
async fn committed_violations(pool: &SqlitePool) -> HashMap<(String, String), i64> {
    // Not the pool's options: the writer's run `optimize`, which writes.
    let options = SqliteConnectOptions::new()
        .filename(pool.connect_options().get_filename())
        .read_only(true);

    let counted = async {
        let mut conn = options.connect().await?;
        let rows: Vec<(String, String, i64)> =
            sqlx::query_as(VIOLATIONS).fetch_all(&mut conn).await?;
        conn.close().await.ok();
        Ok::<_, sqlx::Error>(rows)
    };

    match counted.await {
        Ok(rows) => rows.into_iter().map(|(c, p, n)| ((c, p), n)).collect(),
        Err(error) => {
            tracing::debug!(%error, "foreign key violations before the migration unknown");
            HashMap::new()
        },
    }
}

/// Compare the declared schema with the one in `actual`. Takes a connection
/// rather than a pool so that a migration plans inside its own transaction —
/// against what its earlier steps have already done.
async fn build_plan(migration: &Migration, actual: &mut SqliteConnection) -> Result<Plan, Error> {
    // An empty declaration describes an empty database. That is far more
    // likely a schema that failed to load than a request to drop everything.
    if migration.schema.trim().is_empty() {
        return Err(Error::EmptySchema);
    }

    let mut pristine = scratch().await?;
    let result = async {
        sqlx::raw_sql(AssertSqlSafe(migration.schema.to_string()))
            .execute(&mut pristine)
            .await
            .map_err(Error::Schema)?;

        // Both sides are filtered alike: an ignored object is not one the
        // comparison sees and decides to leave alone, but one it never hears
        // of.
        let desired = read_schema(&mut pristine, &migration.ignore).await?;
        let existing = read_schema(actual, &migration.ignore).await?;

        Planner {
            allow_drop: migration.allow_drop,
            actual,
            pristine: &mut pristine,
            refusals: Vec::new(),
        }
        .run(&desired, &existing)
        .await
    }
    .await;

    pristine.close().await.ok();
    result
}

/// Turns the difference between two schemas into statements.
struct Planner<'a> {
    allow_drop: bool,
    actual: &'a mut SqliteConnection,
    pristine: &'a mut SqliteConnection,
    refusals: Vec<Refusal>,
}

impl Planner<'_> {
    async fn run(mut self, desired: &[Object], existing: &[Object]) -> Result<Plan, Error> {
        let desired_by = index(desired);
        let existing_by = index(existing);

        // Folded names of tables whose definition changed.
        let mut rebuild = HashSet::new();
        // Tables that only gained or only lost columns, and the `ALTER TABLE`
        // clauses that change them in place.
        let mut alter: Vec<(&Object, Vec<(StepKind, String)>)> = Vec::new();
        // Folded names of declared objects to create.
        let mut create = HashSet::new();
        // Existing objects to drop explicitly.
        let mut drop: Vec<&Object> = Vec::new();
        // Folded names of tables and views that will not survive the migration
        // as they are.
        let mut gone = HashSet::new();
        // Declared indexes, views and triggers.
        let data_free: Vec<&Object> = desired
            .iter()
            .filter(|o| o.kind != ObjectKind::Table)
            .collect();

        for want in desired {
            let key = fold(&want.name);

            let Some(have) = existing_by.get(&key) else {
                create.insert(key);
                continue;
            };

            if have.kind != want.kind {
                // The name is taken by something else: the old object goes, and
                // the declared one takes its place.
                drop.push(have);
                create.insert(key);
                if matches!(have.kind, ObjectKind::Table | ObjectKind::View) {
                    gone.insert(fold(&have.name));
                }
            } else if want.kind == ObjectKind::Table {
                let Some((have_sql, want_sql)) = self.table_change(have, want).await? else {
                    continue;
                };

                // A virtual table is defined by its module, and the rebuild
                // procedure does not apply to it: there is no building a
                // second one beside it with the same content.
                if have.is_virtual || want.is_virtual {
                    self.refusals
                        .push(Refusal::VirtualTableChanged(want.name.clone()));
                    continue;
                }

                if let Some(clauses) = self.altered_columns(want, &have_sql, &want_sql).await? {
                    alter.push((have, clauses));
                    continue;
                }

                rebuild.insert(key.clone());
                gone.insert(key);
            } else if normalize(&have.sql) != normalize(&want.sql) {
                // Indexes, views and triggers hold no data: changing one means
                // dropping and creating it.
                drop.push(have);
                create.insert(key);

                // Dropping a view takes its INSTEAD OF triggers with it,
                // declared or not, so it counts as gone even though it comes
                // back.
                if have.kind == ObjectKind::View {
                    gone.insert(fold(&have.name));
                }
            }
        }

        for have in existing {
            if desired_by.contains_key(&fold(&have.name)) {
                continue;
            }
            drop.push(have);
            if matches!(have.kind, ObjectKind::Table | ObjectKind::View) {
                gone.insert(fold(&have.name));
            }
        }

        // Renaming a table into place makes SQLite reparse every view and
        // trigger in the schema. A view that reads the table being rebuilt is
        // invalid at that moment and fails the rename, and which tables a view
        // reads cannot be known without parsing SQL. So whenever any table is
        // rebuilt or dropped, every view and trigger steps aside first and
        // comes back from the declaration afterwards.
        if !rebuild.is_empty() || !gone.is_empty() {
            for have in existing {
                if matches!(have.kind, ObjectKind::View | ObjectKind::Trigger) {
                    drop.push(have);
                    if have.kind == ObjectKind::View {
                        gone.insert(fold(&have.name));
                    }
                }
            }
            for want in &data_free {
                if matches!(want.kind, ObjectKind::View | ObjectKind::Trigger) {
                    create.insert(fold(&want.name));
                }
            }
        }

        // What belongs to a departing table or view goes with it — indexes
        // with a table, INSTEAD OF triggers with a view — so it is never
        // dropped explicitly and is always created again.
        for want in &data_free {
            if want.kind != ObjectKind::View && gone.contains(&fold(&want.table)) {
                create.insert(fold(&want.name));
            }
        }

        let drop = compact(drop, &gone);

        if !self.allow_drop {
            for have in drop.iter().filter(|o| o.kind == ObjectKind::Table) {
                // The name may be declared, only not as a table: replacing a
                // table with a view of the same name is a drop all the same.
                let refusal = match desired_by.get(&fold(&have.name)) {
                    Some(want) => Refusal::TableDeclaredAs {
                        table: have.name.clone(),
                        kind: want.kind,
                    },
                    None => Refusal::UndeclaredTable(have.name.clone()),
                };
                self.refusals.push(refusal);
            }
        }

        let mut plan = Plan::default();

        // Triggers before the views they may belong to, and all of them before
        // the tables they read: dropping what others depend on after those
        // others keeps every intermediate state valid.
        for kind in [
            ObjectKind::Trigger,
            ObjectKind::View,
            ObjectKind::Index,
            ObjectKind::Table,
        ] {
            for have in drop.iter().filter(|o| o.kind == kind) {
                plan.push(
                    StepKind::Drop(kind),
                    &have.name,
                    format!("DROP {} {};", kind.keyword(), quote_ident(&have.name)),
                );
            }
        }

        // After the drops: an index or a view on a dropped column goes first,
        // or SQLite refuses to drop it.
        for (have, clauses) in &alter {
            for (kind, clause) in clauses {
                plan.push(
                    *kind,
                    &have.name,
                    format!("ALTER TABLE {} {clause};", quote_ident(&have.name)),
                );
            }
        }

        for want in desired {
            if want.kind == ObjectKind::Table && rebuild.contains(&fold(&want.name)) {
                self.rebuild(want, &existing_by, &mut plan).await?;
            }
        }

        // Tables before the objects that read them.
        for want in desired {
            if want.kind == ObjectKind::Table && create.contains(&fold(&want.name)) {
                plan.push(
                    StepKind::Create(want.kind),
                    &want.name,
                    format!("{};", want.sql),
                );
            }
        }
        for want in &data_free {
            if create.contains(&fold(&want.name)) {
                plan.push(
                    StepKind::Create(want.kind),
                    &want.name,
                    format!("{};", want.sql),
                );
            }
        }

        if self.refusals.is_empty() {
            Ok(plan)
        } else {
            Err(Error::Refused(self.refusals))
        }
    }

    /// `None` if the declared table is already in place; otherwise both
    /// definitions under one name, the existing one first.
    ///
    /// Comments, whitespace and the case of keywords do not count: a
    /// reformatted declaration is the same table.
    async fn table_change(
        &mut self,
        have: &Object,
        want: &Object,
    ) -> Result<Option<(String, String)>, Error> {
        // The ordinary case, and the one a freshly created table is in: SQLite
        // stored the declaration verbatim on both sides.
        if have.sql == want.sql {
            return Ok(None);
        }

        // A rebuilt table was renamed into place, and SQLite writes the new
        // name in quotes, so a table built here never matches its declaration
        // byte for byte. Both definitions are compared under one name.
        let (have, _) = rename(&have.sql, CANONICAL_NAME).await?;
        let (want, _) = rename(&want.sql, CANONICAL_NAME).await?;
        Ok((normalize(&have) != normalize(&want)).then_some((have, want)))
    }

    /// The `ALTER TABLE` clauses that turn the existing table into the
    /// declared one in place, if it only gained columns at the end or, with
    /// [`Migration::allow_drop`], only lost some. SQLite adds a column without
    /// touching a row and drops one without rebuilding the indexes, where a
    /// rebuild copies the table and all of them.
    ///
    /// SQLite has the last word: in a scratch database the clauses are
    /// applied to the existing definition, which must then be the declared
    /// one. Anything else falls back to a rebuild, and so do added generated
    /// columns, which SQLite will not add to a table with rows when stored.
    async fn altered_columns(
        &mut self,
        want: &Object,
        have_sql: &str,
        want_sql: &str,
    ) -> Result<Option<Vec<(StepKind, String)>>, Error> {
        let want_columns = columns(self.pristine, &want.name).await?;
        let have_columns = columns(self.actual, &want.name).await?;
        let declared: HashSet<String> = want_columns.iter().map(|c| fold(&c.name)).collect();

        let (clauses, added) = if want_columns.len() > have_columns.len() {
            let extends = have_columns
                .iter()
                .zip(&want_columns)
                .all(|(have, want)| fold(&have.name) == fold(&want.name));
            let added = &want_columns[have_columns.len()..];
            if !extends || added.iter().any(|c| c.generated) {
                return Ok(None);
            }

            // The definitions are cut out of the declaration as the text it
            // adds to the existing one, both under the table's own name: the
            // rename rewrites references to the table itself, and a column
            // added with `REFERENCES millpond_canonical` would point nowhere.
            let (have_own, _) = rename(have_sql, &want.name).await?;
            let (want_own, _) = rename(want_sql, &want.name).await?;
            let Some(definitions) = inserted(&have_own, &want_own).and_then(split_columns) else {
                return Ok(None);
            };
            if definitions.len() != added.len() {
                return Ok(None);
            }
            let clauses: Vec<_> = definitions
                .into_iter()
                .map(|d| (StepKind::AddColumn, format!("ADD COLUMN {d}")))
                .collect();
            (clauses, added)
        } else if want_columns.len() < have_columns.len() && self.allow_drop {
            let kept: Vec<String> = have_columns
                .iter()
                .map(|c| fold(&c.name))
                .filter(|name| declared.contains(name))
                .collect();
            let wanted: Vec<String> = want_columns.iter().map(|c| fold(&c.name)).collect();
            if kept != wanted {
                return Ok(None);
            }
            let clauses: Vec<_> = have_columns
                .iter()
                .filter(|c| !declared.contains(&fold(&c.name)))
                .map(|c| {
                    (
                        StepKind::DropColumn,
                        format!("DROP COLUMN {}", quote_ident(&c.name)),
                    )
                })
                .collect();
            (clauses, &[][..])
        } else {
            return Ok(None);
        };

        let mut db = scratch().await?;
        let confirmed = async {
            sqlx::raw_sql(AssertSqlSafe(have_sql.to_owned()))
                .execute(&mut db)
                .await
                .ok()?;
            for (_, clause) in &clauses {
                let alter = format!("ALTER TABLE {} {clause}", quote_ident(CANONICAL_NAME));
                sqlx::raw_sql(AssertSqlSafe(alter))
                    .execute(&mut db)
                    .await
                    .ok()?;
            }
            let (sql,): (String,) = sqlx::query_as("SELECT sql FROM sqlite_schema WHERE name = ?")
                .bind(CANONICAL_NAME)
                .fetch_one(&mut db)
                .await
                .ok()?;
            Some(normalize(&sql) == normalize(want_sql))
        }
        .await
            == Some(true);
        db.close().await.ok();
        if !confirmed {
            return Ok(None);
        }

        // SQLite checks these only against rows, which the scratch table lacks.
        if !added.is_empty() && has_rows(self.actual, &want.name).await? {
            for column in added {
                if let Some(default) = &column.default
                    && !adds_to_rows(default).await?
                {
                    // `CURRENT_TIMESTAMP` and other non-constant defaults:
                    // a rebuild evaluates them per row instead.
                    return Ok(None);
                }
            }
            for column in added.iter().filter(|c| c.not_null && c.default.is_none()) {
                self.refusals.push(Refusal::NotNullWithoutDefault {
                    table: want.name.clone(),
                    column: column.name.clone(),
                });
            }
        }

        Ok(Some(clauses))
    }

    /// The statements that replace a table with its declared version: the new
    /// one beside it, the copy, the old one dropped, the rename.
    async fn rebuild(
        &mut self,
        want: &Object,
        existing: &HashMap<String, &Object>,
        plan: &mut Plan,
    ) -> Result<(), Error> {
        let temp = format!("{TEMP_PREFIX}{}", want.name);
        if existing.contains_key(&fold(&temp)) {
            self.refusals.push(Refusal::TemporaryNameTaken {
                table: want.name.clone(),
                temporary: temp,
            });
            return Ok(());
        }

        let (create, autoincrement) = rename(&want.sql, &temp).await?;

        let want_columns = columns(self.pristine, &want.name).await?;
        let have_columns = columns(self.actual, &want.name).await?;

        let held: HashSet<String> = have_columns.iter().map(|c| fold(&c.name)).collect();
        let declared: HashSet<String> = want_columns.iter().map(|c| fold(&c.name)).collect();

        let populated = has_rows(self.actual, &want.name).await?;

        let mut carried = Vec::new();
        for column in &want_columns {
            if column.generated {
                // Computes itself, and SQLite rejects writes to it.
            } else if held.contains(&fold(&column.name)) {
                carried.push(quote_ident(&column.name));
            } else if populated && column.not_null && column.default.is_none() {
                // The declaration does not say what existing rows should hold
                // here, and the copy would fail on the first one.
                self.refusals.push(Refusal::NotNullWithoutDefault {
                    table: want.name.clone(),
                    column: column.name.clone(),
                });
            }
        }

        if !self.allow_drop {
            for column in &have_columns {
                if !declared.contains(&fold(&column.name)) {
                    self.refusals.push(Refusal::UndeclaredColumn {
                        table: want.name.clone(),
                        column: column.name.clone(),
                    });
                }
            }
        }

        // Without the rowid in the copy, a table without an INTEGER PRIMARY KEY
        // numbers its rows afresh, and everything that stores a rowid (FTS5
        // with content_rowid, caches, references) points at other rows.
        // shortcut: a column named rowid hides the real rowid, and then the
        // numbering is not kept; if it matters, copy through `_rowid_`.
        let named_rowid = want_columns
            .iter()
            .chain(&have_columns)
            .any(|c| fold(&c.name) == "rowid");
        // A carried INTEGER PRIMARY KEY is the rowid already; copying both
        // would overwrite it with the old rowid.
        let alias_carried = rowid_alias(self.pristine, &want.name)
            .await?
            .is_some_and(|alias| held.contains(&fold(&alias)));
        if !named_rowid
            && !alias_carried
            && has_rowid(self.pristine, &want.name).await?
            && has_rowid(self.actual, &want.name).await?
        {
            carried.push("rowid".to_owned());
        }

        let name = want.name.as_str();
        plan.push(
            StepKind::Rebuild(RebuildStep::Create),
            name,
            format!("{create};"),
        );

        // With no shared columns there is nothing to copy, and SQLite will not
        // take an empty column list.
        if !carried.is_empty() {
            let list = carried.join(", ");
            plan.push(
                StepKind::Rebuild(RebuildStep::Copy),
                name,
                format!(
                    "INSERT INTO {} ({list}) SELECT {list} FROM {};",
                    quote_ident(&temp),
                    quote_ident(name)
                ),
            );
        }

        plan.push(
            StepKind::Rebuild(RebuildStep::Drop),
            name,
            format!("DROP TABLE {};", quote_ident(name)),
        );
        plan.push(
            StepKind::Rebuild(RebuildStep::Rename),
            name,
            format!(
                "ALTER TABLE {} RENAME TO {};",
                quote_ident(&temp),
                quote_ident(name)
            ),
        );

        // The new table would start counting from the copied rows and hand out
        // identifiers the old one already gave out and deleted.
        if autoincrement && let Some(seq) = sequence_of(self.actual, name).await? {
            plan.push(
                StepKind::Rebuild(RebuildStep::Sequence),
                name,
                format!(
                    "DELETE FROM sqlite_sequence WHERE name = {} COLLATE NOCASE;",
                    quote_string(name)
                ),
            );
            plan.push(
                StepKind::Rebuild(RebuildStep::Sequence),
                name,
                format!(
                    "INSERT INTO sqlite_sequence (name, seq) VALUES ({}, {seq});",
                    quote_string(name)
                ),
            );
        }

        Ok(())
    }
}

/// Whether `ALTER TABLE ... ADD COLUMN` takes `default` on a table with rows:
/// SQLite refuses a default that is not constant, and only once rows exist.
/// It is asked in a scratch table with one row.
async fn adds_to_rows(default: &str) -> Result<bool, Error> {
    let mut db = scratch().await?;
    let added = sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE TABLE t (a); INSERT INTO t VALUES (1); ALTER TABLE t ADD COLUMN b DEFAULT \
         {default};"
    )))
    .execute(&mut db)
    .await
    .is_ok();
    db.close().await.ok();
    Ok(added)
}

/// The text `want` adds to `have`, if `want` is `have` with one piece of
/// text inserted.
fn inserted<'a>(have: &str, want: &'a str) -> Option<&'a str> {
    let prefix = have
        .bytes()
        .zip(want.bytes())
        .take_while(|(a, b)| a == b)
        .count();
    let rest = have.len() - prefix;
    let suffix = have
        .bytes()
        .rev()
        .zip(want.bytes().rev())
        .take(rest)
        .take_while(|(a, b)| a == b)
        .count();
    if suffix != rest {
        return None;
    }
    want.get(prefix..want.len().checked_sub(suffix)?)
}

/// `, a TEXT, b INTEGER DEFAULT (1)` split into column definitions at the
/// commas outside parentheses and quotes.
///
/// shortcut: a comma inside a comment splits too; the scratch check then
/// fails and the table is rebuilt instead.
fn split_columns(text: &str) -> Option<Vec<&str>> {
    let text = text.trim_start().strip_prefix(',')?;
    let mut definitions = Vec::new();
    let (mut depth, mut quote, mut start) = (0_i32, None, 0);

    for (i, c) in text.char_indices() {
        match (quote, c) {
            (Some(close), c) if c == close => quote = None,
            (Some(_), _) => {},
            (None, '\'' | '"' | '`') => quote = Some(c),
            (None, '[') => quote = Some(']'),
            (None, '(') => depth += 1,
            (None, ')') => depth -= 1,
            (None, ',') if depth == 0 => {
                definitions.push(text[start..i].trim());
                start = i + 1;
            },
            _ => {},
        }
    }
    definitions.push(text[start..].trim());

    (!definitions.iter().any(|d| d.is_empty())).then_some(definitions)
}

/// Objects by folded name. Tables, indexes, views and triggers share one
/// namespace, so a name names at most one.
fn index(objects: &[Object]) -> HashMap<String, &Object> {
    objects.iter().map(|o| (fold(&o.name), o)).collect()
}

/// Remove what goes with its owner anyway, and duplicates collected from both
/// sides.
///
/// Only indexes and triggers are removed this way. A view is its own owner,
/// and finding its own name among the departing would silently swallow its
/// `DROP`.
fn compact<'a>(objects: Vec<&'a Object>, gone: &HashSet<String>) -> Vec<&'a Object> {
    let mut seen = HashSet::new();
    objects
        .into_iter()
        .filter(|o| seen.insert(fold(&o.name)))
        .filter(|o| {
            !(matches!(o.kind, ObjectKind::Index | ObjectKind::Trigger)
                && gone.contains(&fold(&o.table)))
        })
        .collect()
}
