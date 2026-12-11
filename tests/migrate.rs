//! Declarative migrations: plan, apply, refusals, phases, logging.

mod common;

use common::{Log, quiet};
use millpond::{BoxError, Error, Migration, Options, Writer};
use sqlx::SqliteConnection;
use tempfile::TempDir;

/// An in-memory database in the given state.
async fn setup(statements: &[&str]) -> Writer {
    let db = Options::new()
        .open_memory()
        .await
        .expect("in-memory database");
    for statement in statements {
        sqlx::raw_sql(sqlx::AssertSqlSafe(statement.to_string()))
            .execute(db.pool())
            .await
            .unwrap_or_else(|error| panic!("setup {statement:?}: {error}"));
    }
    db
}

async fn plan(db: &Writer, migration: &Migration) -> Vec<String> {
    let plan = db.plan(migration).await.expect("plan builds");
    plan.iter().map(|step| step.sql().to_owned()).collect()
}

async fn int(db: &Writer, sql: &'static str) -> i64 {
    let (value,): (i64,) = sqlx::query_as(sql)
        .fetch_one(db.pool())
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    value
}

async fn text(db: &Writer, sql: &'static str) -> String {
    let (value,): (String,) = sqlx::query_as(sql)
        .fetch_one(db.pool())
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    value
}

/// The premigration they exist for: it says a column was renamed, which
/// diffing two schemas cannot infer on its own. It asks the database what
/// it holds, so running it again does nothing.
fn rename_nickname(conn: &mut SqliteConnection) -> millpond::PremigrationFuture<'_> {
    Box::pin(async move {
        let (legacy,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM pragma_table_info('users') WHERE name = 'nickname'",
        )
        .fetch_one(&mut *conn)
        .await?;
        if legacy > 0 {
            sqlx::query("ALTER TABLE users RENAME COLUMN nickname TO handle")
                .execute(&mut *conn)
                .await?;
        }
        Ok(())
    })
}

mod planning {
    use super::*;

    #[tokio::test]
    async fn creates_everything_on_an_empty_database() {
        let _log = quiet();
        let db = setup(&[]).await;
        let migration = Migration::new(
            "
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL) STRICT;
CREATE INDEX idx_users_email ON users(email);
CREATE VIEW recent AS SELECT id FROM users;
",
        );

        assert_eq!(plan(&db, &migration).await, [
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL) STRICT;",
            "CREATE INDEX idx_users_email ON users(email);",
            "CREATE VIEW recent AS SELECT id FROM users;",
        ]);
    }

    #[tokio::test]
    async fn is_empty_when_schemas_agree() {
        let _log = quiet();
        let schema = "
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL) STRICT;
CREATE INDEX idx_users_email ON users(email);
";
        let db = setup(&[schema]).await;

        assert!(plan(&db, &Migration::new(schema)).await.is_empty());
    }

    /// A rebuilt table is stored with a quoted name, which is how SQLite
    /// records a renamed table. It still matches its declaration.
    #[tokio::test]
    async fn is_empty_for_a_rebuilt_table() {
        let _log = quiet();
        let db = setup(&[
            r#"CREATE TABLE "users" (id INTEGER PRIMARY KEY, email TEXT NOT NULL) STRICT;"#,
        ])
        .await;
        let migration = Migration::new(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL) STRICT;",
        );

        assert!(plan(&db, &migration).await.is_empty());
    }

    /// A column added at the end needs no copy: SQLite adds it in place.
    #[tokio::test]
    async fn adds_a_column_in_place() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);",
            "INSERT INTO users (email) VALUES ('a@example.com');",
        ])
        .await;
        let migration = Migration::new(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL, tier TEXT NOT NULL \
             DEFAULT 'free', note TEXT CHECK (note <> ','));",
        );

        assert_eq!(plan(&db, &migration).await, [
            r#"ALTER TABLE "users" ADD COLUMN tier TEXT NOT NULL DEFAULT 'free';"#,
            r#"ALTER TABLE "users" ADD COLUMN note TEXT CHECK (note <> ',');"#,
        ]);
        db.migrate(&migration).await.expect("migration");
        assert_eq!(text(&db, "SELECT tier FROM users").await, "free");
        assert!(plan(&db, &migration).await.is_empty());
    }

    /// A column anywhere but at the end changes the table's layout.
    #[tokio::test]
    async fn rebuilds_for_a_column_in_the_middle() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);",
            "INSERT INTO users (email) VALUES ('a@example.com');",
        ])
        .await;
        let migration = Migration::new(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, tier TEXT NOT NULL DEFAULT 'free', email \
             TEXT NOT NULL);",
        );

        assert_eq!(plan(&db, &migration).await, [
            r#"CREATE TABLE "millpond_new_users" (id INTEGER PRIMARY KEY, tier TEXT NOT NULL DEFAULT 'free', email TEXT NOT NULL);"#,
            r#"INSERT INTO "millpond_new_users" ("id", "email") SELECT "id", "email" FROM "users";"#,
            r#"DROP TABLE "users";"#,
            r#"ALTER TABLE "millpond_new_users" RENAME TO "users";"#,
        ]);
    }

    /// Comments, whitespace and keyword case are not a change.
    #[tokio::test]
    async fn ignores_reformatting() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);",
            "CREATE INDEX idx_users_email ON users(email);",
        ])
        .await;
        let migration = Migration::new(
            "
create table users (
    id    integer primary key, -- the key
    email text    not null
);
CREATE INDEX idx_users_email ON users ( email );
",
        );

        assert!(plan(&db, &migration).await.is_empty());
    }

    #[tokio::test]
    async fn refuses_an_unfillable_column() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY);",
            "INSERT INTO users (id) VALUES (1);",
        ])
        .await;
        let migration =
            Migration::new("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);");

        let error = db
            .plan(&migration)
            .await
            .expect_err("nothing to fill the column with");
        let message = error.to_string();
        assert!(
            message.contains("email") && message.contains("NOT NULL"),
            "{message}"
        );
    }

    /// The same column in an empty table is fine: there is nothing to fill.
    #[tokio::test]
    async fn allows_an_unfillable_column_on_an_empty_table() {
        let _log = quiet();
        let db = setup(&["CREATE TABLE users (id INTEGER PRIMARY KEY);"]).await;
        let migration =
            Migration::new("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);");

        assert!(!plan(&db, &migration).await.is_empty());
    }

    #[tokio::test]
    async fn refuses_to_drop_a_table_without_permission() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY);",
            "CREATE TABLE sessions (id INTEGER PRIMARY KEY);",
        ])
        .await;
        let migration = Migration::new("CREATE TABLE users (id INTEGER PRIMARY KEY);");

        let error = db
            .plan(&migration)
            .await
            .expect_err("table is not declared");
        assert!(error.to_string().contains("sessions"), "{error}");

        assert_eq!(plan(&db, &migration.allow_drop()).await, [
            r#"DROP TABLE "sessions";"#
        ]);
    }

    #[tokio::test]
    async fn refuses_to_drop_a_column_without_permission() {
        let _log = quiet();
        let db = setup(&["CREATE TABLE users (id INTEGER PRIMARY KEY, nickname TEXT);"]).await;
        let migration = Migration::new("CREATE TABLE users (id INTEGER PRIMARY KEY);");

        let error = db
            .plan(&migration)
            .await
            .expect_err("column is not declared");
        assert!(error.to_string().contains("nickname"), "{error}");

        assert!(!plan(&db, &migration.allow_drop()).await.is_empty());
    }

    #[tokio::test]
    async fn replaces_a_changed_index() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);",
            "CREATE INDEX idx_users_email ON users(email);",
        ])
        .await;
        let migration = Migration::new(
            "
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);
CREATE UNIQUE INDEX idx_users_email ON users(email);
",
        );

        assert_eq!(plan(&db, &migration).await, [
            r#"DROP INDEX "idx_users_email";"#,
            "CREATE UNIQUE INDEX idx_users_email ON users(email);",
        ]);
    }

    /// A rebuild re-parses every view and trigger, so they are dropped first
    /// and recreated from the declaration.
    #[tokio::test]
    async fn cycles_views_and_triggers_around_a_rebuild() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY);",
            "CREATE TABLE audit (id INTEGER PRIMARY KEY);",
            "CREATE VIEW everyone AS SELECT id FROM users;",
            "CREATE TRIGGER audited AFTER INSERT ON audit BEGIN SELECT 1; END;",
        ])
        .await;
        let migration = Migration::new(
            "
CREATE TABLE users (id INTEGER PRIMARY KEY) STRICT;
CREATE TABLE audit (id INTEGER PRIMARY KEY);
CREATE VIEW everyone AS SELECT id FROM users;
CREATE TRIGGER audited AFTER INSERT ON audit BEGIN SELECT 1; END;
",
        );

        let got = plan(&db, &migration).await;
        let position = |f: &dyn Fn(&str) -> bool| got.iter().position(|s| f(s));

        let drop_view = position(&|s| s == r#"DROP VIEW "everyone";"#).expect("view is dropped");
        let drop_trigger =
            position(&|s| s == r#"DROP TRIGGER "audited";"#).expect("trigger is dropped");
        let rename = position(&|s| s.starts_with("ALTER TABLE")).expect("rebuild");
        let create_view = position(&|s| s.contains("CREATE VIEW")).expect("view is recreated");

        assert!(drop_view < rename && drop_trigger < rename, "{got:#?}");
        assert!(create_view > rename, "{got:#?}");
    }

    #[tokio::test]
    async fn preserves_an_autoincrement_sequence() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT);",
            "INSERT INTO users (email) VALUES ('a'),('b'),('c');",
            "DELETE FROM users WHERE id > 1;",
        ])
        .await;
        let migration = Migration::new(
            "CREATE TABLE users (id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT) STRICT;",
        );

        let got = plan(&db, &migration).await;
        assert!(
            got.iter()
                .any(|s| s == "INSERT INTO sqlite_sequence (name, seq) VALUES ('users', 3);"),
            "{got:#?}"
        );
    }

    #[tokio::test]
    async fn rejects_an_empty_schema() {
        let _log = quiet();
        let db = setup(&["CREATE TABLE users (id INTEGER PRIMARY KEY);"]).await;

        let error = db.plan(&Migration::new("   \n")).await;
        assert!(matches!(error, Err(Error::EmptySchema)));
    }

    #[tokio::test]
    async fn reports_an_invalid_schema() {
        let _log = quiet();
        let db = setup(&[]).await;

        let error = db.plan(&Migration::new("CREATE TABLE (((")).await;
        assert!(matches!(error, Err(Error::Schema(_))), "{error:?}");
    }

    #[tokio::test]
    async fn rejects_an_empty_ignore_pattern() {
        let _log = quiet();
        let db = setup(&[]).await;

        let error = db
            .plan(&Migration::new("CREATE TABLE t (x TEXT);").ignore("  "))
            .await;
        assert!(matches!(error, Err(Error::EmptyIgnorePattern)));
    }

    /// A name taken by an object of another kind is still declared. Refusing to
    /// drop the table under it must not claim otherwise.
    #[tokio::test]
    async fn refusal_names_a_declaration_of_another_kind() {
        let _log = quiet();
        let db = setup(&["CREATE TABLE report (id INTEGER PRIMARY KEY);"]).await;
        let migration = Migration::new(
            "
CREATE TABLE users (id INTEGER PRIMARY KEY);
CREATE VIEW report AS SELECT id FROM users;
",
        );

        let error = db
            .plan(&migration)
            .await
            .expect_err("table is replaced by a view");
        let message = error.to_string();
        assert!(!message.contains("is not declared"), "{message}");
        assert!(message.contains("declared as a view"), "{message}");
    }
}

mod applying {
    use super::*;

    #[tokio::test]
    async fn creates_and_converges() {
        let _log = quiet();
        let db = setup(&[]).await;
        let schema = Migration::new(
            "
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL) STRICT;
CREATE INDEX idx_users_email ON users(email);
",
        );

        db.migrate(&schema).await.expect("migration");
        sqlx::query("INSERT INTO users (email) VALUES ('a@example.com')")
            .execute(db.pool())
            .await
            .expect("table exists");

        // Nothing to do the second time.
        db.migrate(&schema).await.expect("second migration");
        assert_eq!(int(&db, "SELECT count(*) FROM users").await, 1);

        // A change carries the data over.
        let changed = Migration::new(
            "
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL, tier TEXT NOT NULL DEFAULT \
             'free') STRICT;
CREATE INDEX idx_users_email ON users(email);
",
        );
        db.migrate(&changed)
            .await
            .expect("migration to the changed schema");

        assert_eq!(text(&db, "SELECT email FROM users").await, "a@example.com");
        assert_eq!(text(&db, "SELECT tier FROM users").await, "free");
        assert!(plan(&db, &changed).await.is_empty());
    }

    /// All or nothing: a failed statement takes the whole migration down,
    /// including a rebuild that already succeeded.
    #[tokio::test]
    async fn is_atomic() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);",
            "INSERT INTO users (email) VALUES ('duplicate'), ('duplicate');",
        ])
        .await;
        // The rebuild for the new column succeeds; the unique index over
        // duplicates after it does not.
        let migration = Migration::new(
            "
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, tier TEXT);
CREATE UNIQUE INDEX idx_users_email ON users(email);
",
        );

        let error = db
            .migrate(&migration)
            .await
            .expect_err("index over duplicates");
        assert!(error.to_string().contains("idx_users_email"), "{error}");

        assert_eq!(int(&db, "SELECT count(*) FROM users").await, 2);
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM pragma_table_info('users') WHERE name = 'tier'"
            )
            .await,
            0
        );
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'millpond_new_%'"
            )
            .await,
            0
        );
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name = 'idx_users_email'"
            )
            .await,
            0
        );
    }

    /// Migration leaves the pool alone: it runs on its own connection.
    #[tokio::test]
    async fn leaves_foreign_keys_on_in_the_pool() {
        let _log = quiet();
        let db = setup(&["CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);"]).await;
        assert_eq!(int(&db, "PRAGMA foreign_keys").await, 1);

        db.migrate(&Migration::new(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, tier TEXT);",
        ))
        .await
        .expect("migration");
        assert_eq!(int(&db, "PRAGMA foreign_keys").await, 1);

        db.migrate(&Migration::new("CREATE TABLE users ("))
            .await
            .expect_err("schema is not executed");
        assert_eq!(int(&db, "PRAGMA foreign_keys").await, 1);
    }

    /// A migration that would orphan rows is caught by the check before commit.
    #[tokio::test]
    async fn rejects_broken_foreign_keys() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE orgs (id INTEGER PRIMARY KEY);",
            "CREATE TABLE users (id INTEGER PRIMARY KEY, org INTEGER REFERENCES orgs(id));",
            "INSERT INTO orgs (id) VALUES (1);",
            "INSERT INTO users (org) VALUES (1);",
        ])
        .await;
        let migration = Migration::new(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, org INTEGER REFERENCES orgs(id));",
        )
        .allow_drop();

        let error = db
            .migrate(&migration)
            .await
            .expect_err("orgs is still needed");
        assert!(matches!(error, Error::ForeignKeys(_)), "{error}");
        assert_eq!(int(&db, "SELECT count(*) FROM orgs").await, 1);
    }

    /// A broken reference the database already held is not the migration's
    /// doing, and does not block it; a new one does.
    #[tokio::test]
    async fn tolerates_foreign_key_violations_it_did_not_cause() {
        let _log = quiet();
        let dir = TempDir::new().expect("temp dir");
        let db = Options::new()
            .pragma("foreign_keys", "off")
            .open_read_write(dir.path().join("fk.sqlite3"))
            .await
            .expect("database");
        sqlx::raw_sql(
            "CREATE TABLE orgs (id INTEGER PRIMARY KEY);
             CREATE TABLE users (id INTEGER PRIMARY KEY, org INTEGER REFERENCES orgs(id));
             INSERT INTO users (org) VALUES (42);
             CREATE TABLE items (id INTEGER PRIMARY KEY);",
        )
        .execute(db.pool())
        .await
        .expect("setup");

        let schema = "
CREATE TABLE orgs (id INTEGER PRIMARY KEY);
CREATE TABLE users (id INTEGER PRIMARY KEY, org INTEGER REFERENCES orgs(id));
CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT) STRICT;
";
        db.migrate(&Migration::new(schema))
            .await
            .expect("the old violation does not block an unrelated rebuild");
        assert_eq!(
            int(&db, "PRAGMA foreign_keys").await,
            0,
            "restored as it was"
        );

        let error = db
            .migrate(&Migration::new(schema).seed("INSERT INTO users (org) VALUES (7);"))
            .await
            .expect_err("a new violation does");
        assert!(matches!(error, Error::ForeignKeys(_)), "{error}");
        db.close().await;
    }

    #[tokio::test]
    async fn pair_sees_the_migrated_schema() {
        let _log = quiet();
        let dir = TempDir::new().expect("temp dir");
        let db = Options::new()
            .open(dir.path().join("migrate.sqlite3"))
            .await
            .expect("pair opens");
        let migration = Migration::new(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL) STRICT;",
        );

        db.rw.migrate(&migration).await.expect("migration");
        sqlx::query("INSERT INTO items (name) VALUES ('widget')")
            .execute(db.rw.pool())
            .await
            .expect("write");

        let (name,): (String,) = sqlx::query_as("SELECT name FROM items")
            .fetch_one(&db.ro)
            .await
            .expect("reader pool sees the schema");
        assert_eq!(name, "widget");

        db.rw.migrate(&migration).await.expect("second migration");
        db.close().await;
    }

    /// Four pools on one file migrate at once: BEGIN IMMEDIATE queues them,
    /// and all but the first find the work already done.
    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_migrations_serialize() {
        let _log = quiet();
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("concurrent.sqlite3");
        let migration = Migration::new(
            "
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL) STRICT;
CREATE INDEX idx_users_email ON users(email);
",
        );

        let tasks: Vec<_> = (0..4)
            .map(|_| {
                let path = path.clone();
                let migration = migration.clone();
                tokio::spawn(async move {
                    let db = Options::new().open_read_write(&path).await?;
                    let result = db.migrate(&migration).await;
                    db.close().await;
                    result
                })
            })
            .collect();
        for task in tasks {
            task.await.expect("task does not panic").expect("migration");
        }

        let db = Options::new()
            .open_read_write(&path)
            .await
            .expect("database");
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name IN ('users', 'idx_users_email')"
            )
            .await,
            2
        );
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'millpond_new_%'"
            )
            .await,
            0
        );
        db.close().await;
    }

    /// Everything at once: a rebuilt table under a view, a trigger, a changed
    /// index, a foreign key from an untouched table, an AUTOINCREMENT
    /// counter that must not go backwards, and rows that must survive.
    #[tokio::test]
    async fn end_to_end() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE orgs (id INTEGER PRIMARY KEY, name TEXT);",
            "CREATE TABLE users (
                id    INTEGER PRIMARY KEY AUTOINCREMENT,
                org   INTEGER REFERENCES orgs(id),
                email TEXT NOT NULL
            );",
            "CREATE INDEX idx_users_email ON users(email);",
            "CREATE VIEW members AS SELECT email FROM users;",
            "CREATE TRIGGER stamp AFTER INSERT ON orgs BEGIN SELECT 1; END;",
            "INSERT INTO orgs (name) VALUES ('acme');",
            "INSERT INTO users (org, email) VALUES (1, 'a@example.com'), (1, 'b@example.com'), \
             (1, 'c@example.com');",
            "DELETE FROM users WHERE id > 1;",
        ])
        .await;
        let migration = Migration::new(
            "
CREATE TABLE orgs (id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE users (
    id    INTEGER PRIMARY KEY AUTOINCREMENT,
    org   INTEGER REFERENCES orgs(id),
    email TEXT NOT NULL,
    tier  TEXT NOT NULL DEFAULT 'free'
);
CREATE UNIQUE INDEX idx_users_email ON users(email);
CREATE VIEW members AS SELECT email FROM users;
CREATE TRIGGER stamp AFTER INSERT ON orgs BEGIN SELECT 1; END;
",
        );

        db.migrate(&migration).await.expect("migration");

        assert_eq!(int(&db, "SELECT count(*) FROM users").await, 1);
        assert_eq!(text(&db, "SELECT tier FROM users").await, "free");
        assert_eq!(
            int(&db, "SELECT seq FROM sqlite_sequence WHERE name = 'users'").await,
            3,
            "counter did not go backwards"
        );
        assert!(
            text(&db, "SELECT sql FROM sqlite_schema WHERE name = 'users'")
                .await
                .contains("REFERENCES orgs(id)")
        );
        assert!(
            !text(&db, "SELECT sql FROM sqlite_schema WHERE name = 'orgs'")
                .await
                .contains("millpond_new"),
            "temporary name did not leak into another table"
        );
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name IN ('members', 'stamp', \
                 'idx_users_email')"
            )
            .await,
            3
        );
        assert_eq!(int(&db, "SELECT count(*) FROM members").await, 1);
        assert!(plan(&db, &migration).await.is_empty());
    }

    #[tokio::test]
    async fn drops_with_permission() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY, nickname TEXT, email TEXT);",
            "CREATE TABLE sessions (id INTEGER PRIMARY KEY);",
            "CREATE INDEX idx_sessions ON sessions(id);",
            "INSERT INTO users (nickname, email) VALUES ('nick', 'a@example.com');",
        ])
        .await;

        db.migrate(
            &Migration::new("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);")
                .allow_drop(),
        )
        .await
        .expect("migration");

        assert_eq!(text(&db, "SELECT email FROM users").await, "a@example.com");
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name IN ('sessions', 'idx_sessions')"
            )
            .await,
            0
        );
    }

    /// A dropped column goes in place, after the index and the view that
    /// used it.
    #[tokio::test]
    async fn drops_a_column_in_place() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY, nickname TEXT, email TEXT);",
            "CREATE INDEX idx_nick ON users(nickname);",
            "CREATE VIEW nicks AS SELECT nickname FROM users;",
            "INSERT INTO users (nickname, email) VALUES ('nick', 'a@example.com');",
        ])
        .await;
        let migration =
            Migration::new("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);").allow_drop();

        assert_eq!(plan(&db, &migration).await, [
            r#"DROP VIEW "nicks";"#,
            r#"DROP INDEX "idx_nick";"#,
            r#"ALTER TABLE "users" DROP COLUMN "nickname";"#,
        ]);
        db.migrate(&migration).await.expect("migration");
        assert_eq!(text(&db, "SELECT email FROM users").await, "a@example.com");
        assert!(plan(&db, &migration).await.is_empty());
    }
}

mod hazards {
    use super::*;

    /// Dropping a view takes its INSTEAD OF triggers with it, so a plan that
    /// drops both would fail on the second, and a replaced view must get
    /// its triggers back.
    #[tokio::test]
    async fn view_triggers_survive_a_rebuild() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);",
            "CREATE VIEW members AS SELECT id FROM users;",
            "CREATE TRIGGER members_insert INSTEAD OF INSERT ON members BEGIN SELECT 1; END;",
        ])
        .await;

        let rebuilt = Migration::new(
            "
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, tier TEXT);
CREATE VIEW members AS SELECT id FROM users;
CREATE TRIGGER members_insert INSTEAD OF INSERT ON members BEGIN SELECT 1; END;
",
        );
        db.migrate(&rebuilt).await.expect("table rebuild");
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name = 'members_insert'"
            )
            .await,
            1
        );

        let replaced = Migration::new(
            "
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, tier TEXT);
CREATE VIEW members AS SELECT id, email FROM users;
CREATE TRIGGER members_insert INSTEAD OF INSERT ON members BEGIN SELECT 1; END;
",
        );
        db.migrate(&replaced).await.expect("view replacement");
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name = 'members_insert'"
            )
            .await,
            1
        );
        assert!(plan(&db, &replaced).await.is_empty());
    }

    /// A column that became generated is not dropped, and a generated column
    /// that became ordinary keeps its computed values.
    #[tokio::test]
    async fn converts_generated_columns_both_ways() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE t (a INTEGER, b INTEGER);",
            "INSERT INTO t (a, b) VALUES (2, 0);",
        ])
        .await;

        db.migrate(&Migration::new(
            "CREATE TABLE t (a INTEGER, b INTEGER GENERATED ALWAYS AS (a * 2));",
        ))
        .await
        .expect("to generated");
        assert_eq!(int(&db, "SELECT b FROM t").await, 4);

        db.migrate(&Migration::new("CREATE TABLE t (a INTEGER, b INTEGER);"))
            .await
            .expect("to ordinary");
        assert_eq!(int(&db, "SELECT b FROM t").await, 4);
    }

    /// Without an INTEGER PRIMARY KEY, rows are identified only by rowid, and
    /// a rebuild must not renumber them.
    #[tokio::test]
    async fn keeps_rowids_through_a_rebuild() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE t (x TEXT);",
            "INSERT INTO t (x) VALUES ('a'), ('b'), ('c');",
            "DELETE FROM t WHERE x = 'a';",
        ])
        .await;

        db.migrate(&Migration::new("CREATE TABLE t (x TEXT, y TEXT);"))
            .await
            .expect("rebuild");
        assert_eq!(
            text(&db, "SELECT group_concat(rowid || x, ',') FROM t").await,
            "2b,3c"
        );
    }

    /// A new INTEGER PRIMARY KEY is the rowid: the copy must not overwrite
    /// its values with the old rowids.
    #[tokio::test]
    async fn keeps_keys_that_become_the_rowid() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE t (id INT PRIMARY KEY, x TEXT);",
            "INSERT INTO t VALUES (10, 'a'), (20, 'b');",
        ])
        .await;

        db.migrate(&Migration::new(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT);",
        ))
        .await
        .expect("rebuild");
        assert_eq!(
            text(&db, "SELECT group_concat(id || x, ',') FROM t").await,
            "10a,20b"
        );
    }

    /// The rename to the canonical name rewrites a table's references to
    /// itself; an added column must still reference the table by its name.
    #[tokio::test]
    async fn adds_a_self_reference_under_the_tables_name() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE node (id INTEGER PRIMARY KEY);",
            "INSERT INTO node VALUES (1);",
        ])
        .await;
        let migration = Migration::new(
            "CREATE TABLE node (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES node(id));",
        );

        db.migrate(&migration).await.expect("migration");
        sqlx::query("INSERT INTO node VALUES (2, 1)")
            .execute(db.pool())
            .await
            .expect("the reference resolves");
        assert!(plan(&db, &migration).await.is_empty());
    }

    /// SQLite adds a column with a non-constant default only to an empty
    /// table; one with rows is rebuilt instead.
    #[tokio::test]
    async fn rebuilds_for_a_non_constant_default() {
        let _log = quiet();
        let db = setup(&["CREATE TABLE t (a);", "INSERT INTO t VALUES (1);"]).await;
        let migration = Migration::new("CREATE TABLE t (a, c TEXT DEFAULT CURRENT_TIMESTAMP);");

        db.migrate(&migration).await.expect("migration");
        assert_eq!(
            int(&db, "SELECT count(*) FROM t WHERE c IS NOT NULL").await,
            1
        );
    }

    /// SQLite compares identifiers case-insensitively.
    #[tokio::test]
    async fn matches_identifiers_case_insensitively() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY, Name TEXT);",
            "INSERT INTO users (Name) VALUES ('kept');",
        ])
        .await;

        db.migrate(
            &Migration::new("CREATE TABLE Users (id INTEGER PRIMARY KEY, name TEXT, tier TEXT);")
                .allow_drop(),
        )
        .await
        .expect("migration");

        assert_eq!(text(&db, "SELECT name FROM users").await, "kept");
        assert_eq!(int(&db, "SELECT count(*) FROM users").await, 1);
    }

    /// Shadow tables belong to their virtual table and are not the migration's
    /// concern.
    #[tokio::test]
    async fn handles_virtual_tables() {
        let _log = quiet();
        let db = setup(&[]).await;
        let migration = Migration::new(
            "
CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT);
CREATE VIRTUAL TABLE docs USING fts5(body);
",
        );

        db.migrate(&migration).await.expect("migration");
        sqlx::query("INSERT INTO docs (body) VALUES ('hello world')")
            .execute(db.pool())
            .await
            .expect("write to the virtual table");
        assert_eq!(
            int(&db, "SELECT count(*) FROM docs WHERE docs MATCH 'hello'").await,
            1
        );

        assert!(
            plan(&db, &migration).await.is_empty(),
            "shadow tables are not recreated"
        );

        db.migrate(&migration.clone().allow_drop())
            .await
            .expect("second migration");
        assert_eq!(int(&db, "SELECT count(*) FROM docs").await, 1);
    }

    #[tokio::test]
    async fn refuses_to_rebuild_a_virtual_table() {
        let _log = quiet();
        let db = setup(&["CREATE VIRTUAL TABLE docs USING fts5(body);"]).await;

        let error = db
            .plan(&Migration::new(
                "CREATE VIRTUAL TABLE docs USING fts5(body, title);",
            ))
            .await
            .expect_err("a virtual table cannot be rebuilt");
        assert!(error.to_string().contains("virtual table"), "{error}");
    }

    /// A premigration is arbitrary code, and code panics. That must leave
    /// neither an open transaction nor a broken pool behind.
    #[tokio::test]
    async fn premigration_panic_leaves_nothing_behind() {
        let _log = quiet();
        let dir = TempDir::new().expect("temp dir");
        let db = Options::new()
            .open_read_write(dir.path().join("panic.sqlite3"))
            .await
            .expect("database");
        sqlx::query("CREATE TABLE users (id INTEGER PRIMARY KEY)")
            .execute(db.pool())
            .await
            .expect("table");

        let migration = Migration::new("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);")
            .premigration(|conn| {
                Box::pin(async move {
                    sqlx::query("CREATE TABLE scratch (x TEXT)")
                        .execute(&mut *conn)
                        .await?;
                    panic!("premigration exploded");
                })
            });

        let task = {
            let db = db.clone();
            tokio::spawn(async move { db.migrate(&migration).await })
        };
        let error = task.await.expect_err("panic reaches the caller");
        assert!(error.is_panic());

        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name = 'scratch'"
            )
            .await,
            0,
            "the panicked premigration's work was rolled back"
        );
        assert_eq!(int(&db, "PRAGMA foreign_keys").await, 1);
        db.migrate(&Migration::new(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);",
        ))
        .await
        .expect("pool works after the panic");
    }

    /// sqlite_sequence remembers the spelling the table was created with, so
    /// a case-sensitive lookup would restart the counter.
    #[tokio::test]
    async fn keeps_the_sequence_across_a_case_only_rename() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT);",
            "INSERT INTO users (name) VALUES ('a'), ('b'), ('c');",
            "DELETE FROM users;",
        ])
        .await;

        db.migrate(&Migration::new(
            "CREATE TABLE Users (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, tier TEXT);",
        ))
        .await
        .expect("migration");

        assert_eq!(
            int(
                &db,
                "SELECT seq FROM sqlite_sequence WHERE name = 'users' COLLATE NOCASE"
            )
            .await,
            3
        );
        sqlx::query("INSERT INTO users (name) VALUES ('d')")
            .execute(db.pool())
            .await
            .expect("insert");
        assert_eq!(int(&db, "SELECT id FROM users").await, 4);
    }

    /// total_changes does not count rows touched by DDL, so a premigration
    /// made of a single ALTER leaves both counters at zero. The foreign key
    /// check must still run.
    #[tokio::test]
    async fn checks_foreign_keys_after_a_ddl_only_premigration() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE parent (id INTEGER PRIMARY KEY);",
            "CREATE TABLE child (id INTEGER PRIMARY KEY);",
            "INSERT INTO child (id) VALUES (1);",
        ])
        .await;
        let migration = Migration::new(
            "
CREATE TABLE parent (id INTEGER PRIMARY KEY);
CREATE TABLE child (id INTEGER PRIMARY KEY, pid INTEGER NOT NULL DEFAULT 99 REFERENCES parent(id));
",
        )
        .premigration(|conn| {
            Box::pin(async move {
                sqlx::query(
                    "ALTER TABLE child ADD COLUMN pid INTEGER NOT NULL DEFAULT 99 REFERENCES \
                     parent(id)",
                )
                .execute(&mut *conn)
                .await?;
                Ok(())
            })
        });

        let error = db
            .migrate(&migration)
            .await
            .expect_err("dangling reference");
        assert!(matches!(error, Error::ForeignKeys(_)), "{error}");
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM pragma_table_info('child') WHERE name = 'pid'"
            )
            .await,
            0
        );
    }
}

mod phases {
    use super::*;

    /// Without the premigration this is a refused drop; with it, a rename
    /// that keeps the data and leaves the diff nothing to do.
    #[tokio::test]
    async fn premigration_renames() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY, nickname TEXT);",
            "INSERT INTO users (nickname) VALUES ('nick');",
        ])
        .await;
        let schema = "CREATE TABLE users (id INTEGER PRIMARY KEY, handle TEXT);";

        db.plan(&Migration::new(schema))
            .await
            .expect_err("without the premigration this is a drop");

        let migration = Migration::new(schema).premigration(rename_nickname);
        db.migrate(&migration).await.expect("migration");
        assert_eq!(text(&db, "SELECT handle FROM users").await, "nick");

        db.migrate(&migration).await.expect("rerun does nothing");
        assert_eq!(int(&db, "SELECT count(*) FROM users").await, 1);
    }

    /// plan runs the premigration to show what migrate would do, and rolls
    /// it back so nothing changes.
    #[tokio::test]
    async fn plan_runs_and_undoes_the_premigration() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY, nickname TEXT);",
            "INSERT INTO users (nickname) VALUES ('nick');",
        ])
        .await;
        let migration = Migration::new("CREATE TABLE users (id INTEGER PRIMARY KEY, handle TEXT);")
            .premigration(rename_nickname);

        assert!(plan(&db, &migration).await.is_empty());
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM pragma_table_info('users') WHERE name = 'nickname'"
            )
            .await,
            1,
            "rename was rolled back"
        );
    }

    #[derive(Debug, thiserror::Error)]
    #[error("premigration says no")]
    struct Sentinel;

    #[tokio::test]
    async fn premigration_failure_rolls_back() {
        let _log = quiet();
        let db = setup(&["CREATE TABLE users (id INTEGER PRIMARY KEY);"]).await;
        let migration = Migration::new("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);")
            .premigration(|conn| {
                Box::pin(async move {
                    sqlx::query("CREATE TABLE scratch (x TEXT)")
                        .execute(&mut *conn)
                        .await?;
                    Err(BoxError::from(Sentinel))
                })
            });

        let error = db
            .migrate(&migration)
            .await
            .expect_err("premigration failed");
        let Error::Premigration(source) = error else {
            panic!("expected a premigration error, got {error}");
        };
        assert!(source.is::<Sentinel>());

        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name = 'scratch'"
            )
            .await,
            0
        );
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM pragma_table_info('users') WHERE name = 'email'"
            )
            .await,
            0
        );
    }

    #[tokio::test]
    async fn seed_converges_and_survives_a_rebuild() {
        let _log = quiet();
        let db = setup(&[]).await;
        let seed = "INSERT INTO tiers (name, rank) VALUES ('free', 0), ('paid', 1)
            ON CONFLICT (name) DO UPDATE SET rank = excluded.rank;";
        let migration = Migration::new(
            "
CREATE TABLE tiers (name TEXT PRIMARY KEY, rank INTEGER NOT NULL) STRICT;
CREATE TABLE users (id INTEGER PRIMARY KEY, tier TEXT NOT NULL REFERENCES tiers(name)) STRICT;
",
        )
        .seed(seed);

        db.migrate(&migration).await.expect("migration");
        assert_eq!(int(&db, "SELECT count(*) FROM tiers").await, 2);

        db.migrate(&migration).await.expect("second migration");
        assert_eq!(
            int(&db, "SELECT count(*) FROM tiers").await,
            2,
            "seed converges"
        );

        let changed = Migration::new(
            "
CREATE TABLE tiers (name TEXT PRIMARY KEY, rank INTEGER NOT NULL, label TEXT) STRICT;
CREATE TABLE users (id INTEGER PRIMARY KEY, tier TEXT NOT NULL REFERENCES tiers(name)) STRICT;
",
        )
        .seed(seed);
        db.migrate(&changed).await.expect("rebuild");
        assert_eq!(int(&db, "SELECT count(*) FROM tiers").await, 2);
    }

    /// A seed pointing nowhere fails the migration, even with foreign keys off.
    #[tokio::test]
    async fn seed_is_checked() {
        let _log = quiet();
        let db = setup(&[]).await;
        let migration = Migration::new(
            "
CREATE TABLE tiers (name TEXT PRIMARY KEY) STRICT;
CREATE TABLE users (id INTEGER PRIMARY KEY, tier TEXT NOT NULL REFERENCES tiers(name)) STRICT;
",
        )
        .seed("INSERT INTO users (id, tier) VALUES (1, 'nonexistent');");

        let error = db
            .migrate(&migration)
            .await
            .expect_err("dangling reference from seed");
        assert!(matches!(error, Error::ForeignKeys(_)), "{error}");
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name IN ('tiers', 'users')"
            )
            .await,
            0,
            "schema was rolled back along with the seed"
        );
    }

    #[tokio::test]
    async fn all_phases_in_order() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE tiers (name TEXT PRIMARY KEY);",
            "CREATE TABLE users (id INTEGER PRIMARY KEY, nickname TEXT);",
            "INSERT INTO tiers (name) VALUES ('free');",
            "INSERT INTO users (nickname) VALUES ('nick');",
        ])
        .await;
        let schema = "
CREATE TABLE tiers (name TEXT PRIMARY KEY);
CREATE TABLE users (id INTEGER PRIMARY KEY, handle TEXT, tier TEXT NOT NULL DEFAULT 'free' \
                      REFERENCES tiers(name));
";
        let migration = Migration::new(schema)
            .premigration(rename_nickname)
            .seed("INSERT INTO tiers (name) VALUES ('free'), ('paid') ON CONFLICT DO NOTHING;");

        db.migrate(&migration).await.expect("migration");

        assert_eq!(text(&db, "SELECT handle FROM users").await, "nick");
        assert_eq!(text(&db, "SELECT tier FROM users").await, "free");
        assert_eq!(int(&db, "SELECT count(*) FROM tiers").await, 2);
        assert!(plan(&db, &Migration::new(schema)).await.is_empty());
    }
}

mod options {
    use super::*;

    #[tokio::test]
    async fn logs_what_it_did() {
        let (log, _guard) = Log::capture();
        let db = setup(&["CREATE TABLE users (id INTEGER PRIMARY KEY);"]).await;

        db.migrate(&Migration::new(
            "
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT) STRICT;
CREATE INDEX idx_users_email ON users(email);
",
        ))
        .await
        .expect("migration");

        let log = log.text();
        for want in [
            "INFO",
            "database schema migrated",
            "statements=5",
            "applying statement",
            "CREATE INDEX idx_users_email",
        ] {
            assert!(log.contains(want), "log is missing {want:?}:\n{log}");
        }
    }

    /// Seed reports how many rows it wrote: that tells an idempotent seed
    /// apart from one that rewrites everything on every start.
    #[tokio::test]
    async fn logs_seed_rows() {
        let (log, _guard) = Log::capture();
        let db = setup(&[]).await;
        let migration = Migration::new("CREATE TABLE roles (name TEXT PRIMARY KEY);")
            .seed("INSERT INTO roles (name) VALUES ('admin'), ('user') ON CONFLICT DO NOTHING;");

        db.migrate(&migration).await.expect("migration");
        assert!(log.text().contains("seed applied rows=2"), "{}", log.text());

        db.migrate(&migration).await.expect("second migration");
        assert!(log.text().contains("seed applied rows=0"), "{}", log.text());
    }

    /// A migration with nothing to do is not worth an info line on every start.
    #[tokio::test]
    async fn is_quiet_when_up_to_date() {
        let (log, _guard) = Log::capture();
        let schema = "CREATE TABLE users (id INTEGER PRIMARY KEY);";
        let db = setup(&[schema]).await;

        db.migrate(&Migration::new(schema))
            .await
            .expect("migration");

        let log = log.text();
        assert!(!log.contains("INFO"), "{log}");
        assert!(log.contains("database schema is up to date"), "{log}");
    }

    /// Another tool's tables in the same database survive a migration that is
    /// otherwise allowed to drop everything undeclared.
    #[tokio::test]
    async fn ignores_matching_objects() {
        let _log = quiet();
        let statements = [
            "CREATE TABLE users (id INTEGER PRIMARY KEY);",
            "CREATE TABLE _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER);",
            "CREATE TABLE _litestream_lock (id INTEGER);",
            "CREATE INDEX idx_litestream ON _litestream_seq(seq);",
            "INSERT INTO _litestream_seq (seq) VALUES (7);",
        ];
        let schema = "CREATE TABLE users (id INTEGER PRIMARY KEY);";

        // Without ignore, they are exactly what allow_drop would drop.
        let db = setup(&statements).await;
        db.migrate(&Migration::new(schema).allow_drop())
            .await
            .expect("migration");
        assert_eq!(
            int(
                &db,
                r"SELECT count(*) FROM sqlite_schema WHERE name LIKE '\_litestream%' ESCAPE '\'"
            )
            .await,
            0
        );

        // With it, they are none of the migration's business.
        let db = setup(&statements).await;
        let migration = Migration::new(schema)
            .allow_drop()
            .ignore(r"\_litestream\_%");
        db.migrate(&migration).await.expect("migration");

        assert_eq!(int(&db, "SELECT count(*) FROM _litestream_seq").await, 1);
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name = 'idx_litestream'"
            )
            .await,
            1,
            "index of the ignored table is still there"
        );
        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name = '_litestream_lock'"
            )
            .await,
            1
        );
        assert!(plan(&db, &migration).await.is_empty());
    }

    /// An underscore in LIKE matches any character, and the escape that makes
    /// it literal must reach SQLite.
    #[tokio::test]
    async fn ignore_patterns_escape() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY);",
            "CREATE TABLE axbxc (id INTEGER PRIMARY KEY);",
        ])
        .await;

        db.migrate(
            &Migration::new("CREATE TABLE users (id INTEGER PRIMARY KEY);")
                .allow_drop()
                .ignore(r"a\_b\_c"),
        )
        .await
        .expect("migration");

        assert_eq!(
            int(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name = 'axbxc'"
            )
            .await,
            0,
            "escaped underscore did not match an arbitrary character"
        );
    }
}

mod typed {
    use millpond::{ObjectKind, RebuildStep, Refusal, StepKind};

    use super::*;

    #[tokio::test]
    async fn reports_every_refusal_as_a_value() {
        let _log = quiet();
        let db = setup(&[
            "CREATE TABLE users (id INTEGER PRIMARY KEY, nickname TEXT);",
            "INSERT INTO users (id) VALUES (1);",
            "CREATE TABLE sessions (id INTEGER PRIMARY KEY);",
        ])
        .await;
        let migration =
            Migration::new("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);");

        let Err(Error::Refused(refusals)) = db.plan(&migration).await else {
            panic!("expected a refusal");
        };
        for expected in [
            Refusal::UndeclaredTable("sessions".into()),
            Refusal::UndeclaredColumn {
                table: "users".into(),
                column: "nickname".into(),
            },
            Refusal::NotNullWithoutDefault {
                table: "users".into(),
                column: "email".into(),
            },
        ] {
            assert!(refusals.contains(&expected), "{expected:?} in {refusals:?}");
        }
        assert_eq!(refusals.len(), 3, "{refusals:?}");
    }

    #[tokio::test]
    async fn tags_each_step() {
        let _log = quiet();
        let db = setup(&["CREATE TABLE users (id INTEGER PRIMARY KEY);"]).await;
        let migration = Migration::new(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT) STRICT;
CREATE INDEX idx_users_email ON users(email);",
        );

        let plan = db.plan(&migration).await.expect("plan builds");
        let kinds: Vec<_> = plan.iter().map(|s| (s.kind(), s.object())).collect();
        assert_eq!(kinds, [
            (StepKind::Rebuild(RebuildStep::Create), "users"),
            (StepKind::Rebuild(RebuildStep::Copy), "users"),
            (StepKind::Rebuild(RebuildStep::Drop), "users"),
            (StepKind::Rebuild(RebuildStep::Rename), "users"),
            (StepKind::Create(ObjectKind::Index), "idx_users_email"),
        ]);
        assert_eq!(plan.to_string().lines().count(), plan.len());
    }

    #[tokio::test]
    async fn reports_what_it_applied() {
        let _log = quiet();
        let db = setup(&[]).await;
        let migration = Migration::new("CREATE TABLE users (id INTEGER PRIMARY KEY);")
            .seed("INSERT INTO users (id) VALUES (1) ON CONFLICT DO NOTHING;");

        let first = db.migrate(&migration).await.expect("migration");
        assert_eq!((first.statements, first.rows), (1, 1));
        assert!(!first.is_noop());

        let second = db.migrate(&migration).await.expect("second migration");
        assert!(second.is_noop(), "{second:?}");
    }

    #[tokio::test]
    async fn names_the_pool_that_failed_to_open() {
        let dir = TempDir::new().expect("temporary directory");
        let missing = dir.path().join("missing.sqlite3");

        let error = Options::new()
            .open_read_only(&missing)
            .await
            .expect_err("a reader cannot create the file");
        assert!(
            matches!(error, Error::Open {
                role: millpond::Role::ReadOnly,
                ..
            }),
            "{error}"
        );
    }
}
