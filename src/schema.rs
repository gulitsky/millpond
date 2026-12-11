//! Reading the schema out of `sqlite_schema`, and scratch databases in memory.

use std::fmt;

use sqlx::{
    AssertSqlSafe, ConnectOptions, Connection, SqliteConnection, sqlite::SqliteConnectOptions,
};

use crate::Error;

/// The kind of a schema object. All four share one namespace.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ObjectKind {
    /// `CREATE TABLE`, virtual tables included.
    Table,
    /// `CREATE INDEX`.
    Index,
    /// `CREATE VIEW`.
    View,
    /// `CREATE TRIGGER`.
    Trigger,
}

impl ObjectKind {
    fn parse(kind: &str) -> Option<Self> {
        match kind {
            "table" => Some(Self::Table),
            "index" => Some(Self::Index),
            "view" => Some(Self::View),
            "trigger" => Some(Self::Trigger),
            _ => None,
        }
    }

    /// The keyword that names it in `CREATE` and `DROP`.
    #[must_use]
    pub fn keyword(self) -> &'static str {
        match self {
            Self::Table => "TABLE",
            Self::Index => "INDEX",
            Self::View => "VIEW",
            Self::Trigger => "TRIGGER",
        }
    }
}

impl fmt::Display for ObjectKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Table => "table",
            Self::Index => "index",
            Self::View => "view",
            Self::Trigger => "trigger",
        })
    }
}

/// A row of `sqlite_schema`: a table, index, view or trigger together with the
/// `CREATE` statement SQLite stored for it.
#[derive(Debug, Clone)]
pub(crate) struct Object {
    pub kind: ObjectKind,
    pub name: String,
    /// The table the object belongs to; a table's or a view's own name.
    pub table: String,
    pub sql: String,
    /// A virtual table cannot be rebuilt.
    pub is_virtual: bool,
}

/// The objects of the `main` schema in creation order, except those whose name
/// or table name matches a pattern from `ignore`.
///
/// Rows with `sql IS NULL` are the indexes SQLite creates on its own for
/// `UNIQUE` and `PRIMARY KEY`; they come and go with their table. The `sqlite_`
/// prefix is reserved for internal objects.
///
/// A virtual table keeps its data in shadow tables, which are ordinary as far
/// as `sqlite_schema` is concerned: an FTS5 index `docs` brings `docs_data`,
/// `docs_idx` and a few more. They belong to the virtual table and are dropped
/// with it, so `pragma_table_list`, which knows which tables are shadows, keeps
/// them out of the comparison. It needs SQLite 3.37 or newer.
///
/// SQLite matches the patterns, so they mean what they mean in any `LIKE`.
pub(crate) async fn read_schema(
    conn: &mut SqliteConnection,
    ignore: &[String],
) -> Result<Vec<Object>, Error> {
    let mut sql = String::from(
        r"SELECT s.type, s.name, s.tbl_name, s.sql, coalesce(t.type = 'virtual', 0)
        FROM sqlite_schema AS s
        LEFT JOIN pragma_table_list AS t ON t.schema = 'main' AND t.name = s.tbl_name
        WHERE s.sql IS NOT NULL
          AND s.name NOT LIKE 'sqlite\_%' ESCAPE '\'
          AND coalesce(t.type, '') <> 'shadow'",
    );
    for _ in ignore {
        sql.push_str(r" AND s.name NOT LIKE ? ESCAPE '\' AND s.tbl_name NOT LIKE ? ESCAPE '\'");
    }
    sql.push_str(" ORDER BY s.rowid");

    let mut query = sqlx::query_as::<_, (String, String, String, String, bool)>(AssertSqlSafe(sql));
    for pattern in ignore {
        query = query.bind(pattern.as_str()).bind(pattern.as_str());
    }

    let rows = query
        .fetch_all(&mut *conn)
        .await
        .map_err(Error::ReadSchema)?;

    Ok(rows
        .into_iter()
        .filter_map(|(kind, name, table, sql, is_virtual)| {
            Some(Object {
                kind: ObjectKind::parse(&kind)?,
                name,
                table,
                sql,
                is_virtual,
            })
        })
        .collect())
}

/// A column, as far as it matters for carrying rows between two versions of a
/// table.
pub(crate) struct Column {
    pub name: String,
    pub not_null: bool,
    /// The `DEFAULT` expression as written.
    pub default: Option<String>,
    /// `GENERATED ALWAYS AS`: read, never written.
    pub generated: bool,
}

/// A table's columns in declaration order, generated ones included: without
/// them a column that became generated would look dropped.
pub(crate) async fn columns(
    conn: &mut SqliteConnection,
    table: &str,
) -> Result<Vec<Column>, Error> {
    let rows: Vec<(String, bool, Option<String>, bool)> = sqlx::query_as(
        r#"SELECT name, "notnull", dflt_value, hidden IN (2, 3) FROM pragma_table_xinfo(?)"#,
    )
    .bind(table)
    .fetch_all(&mut *conn)
    .await
    .map_err(Error::ReadSchema)?;

    Ok(rows
        .into_iter()
        .map(|(name, not_null, default, generated)| Column {
            name,
            not_null,
            default,
            generated,
        })
        .collect())
}

/// A scratch database in memory: the declared schema is executed in it, and
/// SQLite rewrites `CREATE` statements in it.
pub(crate) async fn scratch() -> Result<SqliteConnection, Error> {
    let options: SqliteConnectOptions = "sqlite::memory:".parse().map_err(Error::Scratch)?;

    options
        .foreign_keys(false)
        .pragma("journal_mode", "MEMORY")
        .connect()
        .await
        .map_err(Error::Scratch)
}

/// `create_sql` rewritten under the name `name`, and whether it uses
/// `AUTOINCREMENT`.
///
/// SQLite does the rewriting: the statement is executed in a scratch database,
/// the table is renamed, and the stored text is read back. That way this crate
/// needs no SQL parser, and quoting, comments and every kind of constraint stay
/// the concern of the one thing that already understands them.
///
/// The scratch database holds this table alone. Renaming in a database with the
/// whole schema would also rewrite references to the table in other tables'
/// `REFERENCES`, in views and in triggers — exactly the damage the documented
/// rebuild procedure exists to avoid.
pub(crate) async fn rename(create_sql: &str, name: &str) -> Result<(String, bool), Error> {
    let fail = |source| Error::Rewrite {
        name: name.to_owned(),
        source,
    };
    let mut db = scratch().await?;

    sqlx::raw_sql(AssertSqlSafe(create_sql.to_owned()))
        .execute(&mut db)
        .await
        .map_err(fail)?;

    // AUTOINCREMENT brings sqlite_sequence, which is a table too.
    let (old,): (String,) = sqlx::query_as(
        r"SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite\_%' ESCAPE '\'",
    )
    .fetch_one(&mut db)
    .await
    .map_err(fail)?;

    let alter = format!(
        "ALTER TABLE {} RENAME TO {}",
        quote_ident(&old),
        quote_ident(name)
    );
    sqlx::raw_sql(AssertSqlSafe(alter))
        .execute(&mut db)
        .await
        .map_err(fail)?;

    let (rewritten,): (String,) = sqlx::query_as("SELECT sql FROM sqlite_schema WHERE name = ?")
        .bind(name)
        .fetch_one(&mut db)
        .await
        .map_err(fail)?;

    // The scratch database holds one declared table, so sqlite_sequence exists
    // only if that table uses AUTOINCREMENT.
    let (autoincrement,): (bool,) =
        sqlx::query_as("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'sqlite_sequence')")
            .fetch_one(&mut db)
            .await
            .map_err(fail)?;

    db.close().await.ok();
    Ok((rewritten, autoincrement))
}

/// A table's `AUTOINCREMENT` counter, which a rebuild would otherwise reset.
pub(crate) async fn sequence_of(
    conn: &mut SqliteConnection,
    table: &str,
) -> Result<Option<i64>, Error> {
    let (present,): (bool,) =
        sqlx::query_as("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'sqlite_sequence')")
            .fetch_one(&mut *conn)
            .await
            .map_err(Error::ReadSchema)?;
    if !present {
        return Ok(None);
    }

    // The row holds the name as the table was created, not as it is declared;
    // the two differ when the declaration changes only the case.
    let seq: Option<(i64,)> =
        sqlx::query_as("SELECT seq FROM sqlite_sequence WHERE name = ? COLLATE NOCASE")
            .bind(table)
            .fetch_optional(&mut *conn)
            .await
            .map_err(Error::ReadSchema)?;

    Ok(seq.map(|(seq,)| seq))
}

/// Whether the table has rows: that decides whether a column with nothing to
/// fill it is a problem.
pub(crate) async fn has_rows(conn: &mut SqliteConnection, table: &str) -> Result<bool, Error> {
    let sql = format!("SELECT EXISTS(SELECT 1 FROM {})", quote_ident(table));
    let (any,): (bool,) = sqlx::query_as(AssertSqlSafe(sql))
        .fetch_one(&mut *conn)
        .await
        .map_err(Error::ReadSchema)?;
    Ok(any)
}

/// Whether the table has a rowid. `pragma_index_info` on a table name answers
/// with primary key columns only for `WITHOUT ROWID`.
pub(crate) async fn has_rowid(conn: &mut SqliteConnection, table: &str) -> Result<bool, Error> {
    let (keyed,): (bool,) = sqlx::query_as("SELECT EXISTS(SELECT 1 FROM pragma_index_info(?))")
        .bind(table)
        .fetch_one(&mut *conn)
        .await
        .map_err(Error::ReadSchema)?;
    Ok(!keyed)
}

/// The column that is the table's rowid: its only primary key column, if
/// declared `INTEGER`.
///
/// shortcut: `INTEGER PRIMARY KEY DESC` is not an alias but is taken for one,
/// so a rebuild into it loses the old rowids; upgrade if that ever matters.
pub(crate) async fn rowid_alias(
    conn: &mut SqliteConnection,
    table: &str,
) -> Result<Option<String>, Error> {
    let keys: Vec<(String, String)> =
        sqlx::query_as("SELECT name, type FROM pragma_table_info(?) WHERE pk > 0")
            .bind(table)
            .fetch_all(&mut *conn)
            .await
            .map_err(Error::ReadSchema)?;
    Ok(match keys.as_slice() {
        [(name, kind)] if kind.eq_ignore_ascii_case("INTEGER") => Some(name.clone()),
        _ => None,
    })
}

/// A name as compared. SQLite compares identifiers case-insensitively, so
/// `Users` and `users` are one table; keying by exact spelling would take them
/// for two and offer to drop one. Only ASCII is folded — that is the range
/// SQLite folds without ICU.
pub(crate) fn fold(name: &str) -> String {
    name.to_ascii_lowercase()
}

/// A quoted identifier for interpolation into a statement. Names come from the
/// schema itself rather than from the caller, but even those can hold
/// characters that need escaping.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// `sql` without what SQLite ignores in it: comments, how much whitespace
/// there is and whether any sits beside a parenthesis or comma, and the case
/// of everything outside quotes. Two statements that normalize alike define
/// the same thing.
pub(crate) fn normalize(sql: &str) -> String {
    const TIGHT: &[char] = &['(', ')', ','];

    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    let mut space = false;

    while let Some(c) = chars.next() {
        match c {
            '-' if chars.peek() == Some(&'-') => {
                chars.by_ref().find(|&c| c == '\n');
                space = true;
                continue;
            },
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut star = false;
                for c in chars.by_ref() {
                    if star && c == '/' {
                        break;
                    }
                    star = c == '*';
                }
                space = true;
                continue;
            },
            c if c.is_whitespace() => {
                space = true;
                continue;
            },
            _ => {},
        }

        if space && !TIGHT.contains(&c) && out.chars().last().is_some_and(|p| !TIGHT.contains(&p)) {
            out.push(' ');
        }
        space = false;

        let close = match c {
            '\'' | '"' | '`' => c,
            '[' => ']',
            _ => {
                out.push(c.to_ascii_lowercase());
                continue;
            },
        };
        // Quoted text is kept as is; a doubled quote inside it closes and
        // reopens, which copies it all the same.
        out.push(c);
        for c in chars.by_ref() {
            out.push(c);
            if c == close {
                break;
            }
        }
    }

    out
}

/// A string literal for interpolation into a statement.
pub(crate) fn quote_string(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

#[cfg(test)]
mod tests {
    use super::normalize;

    #[test]
    fn normalize_ignores_layout_comments_and_keyword_case() {
        assert_eq!(
            normalize("CREATE TABLE t (\n  a TEXT, -- note\n  b /* x */ INTEGER\n)"),
            normalize("create table t(a text,b integer)")
        );
    }

    #[test]
    fn normalize_keeps_quoted_text() {
        assert_ne!(normalize("DEFAULT 'A  b'"), normalize("DEFAULT 'a b'"));
        assert_ne!(
            normalize(r#"CREATE TABLE "T" (x)"#),
            normalize(r#"CREATE TABLE "t" (x)"#)
        );
        assert_eq!(
            normalize("DEFAULT 'it''s  -- not a comment'"),
            "default 'it''s  -- not a comment'"
        );
    }
}
