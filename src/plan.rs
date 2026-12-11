//! What a migration would do, did, or refused to do, as values rather than
//! strings.

use std::{fmt, slice, time::Duration};

use crate::schema::{ObjectKind, quote_ident};

/// What a step is for.
///
/// The SQL is the whole truth about what a step does, but a plan is also read
/// by programs — a deployment check that fails on a rebuild, a log that counts
/// what happened — and those should not have to match on statement text.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum StepKind {
    /// An object the declaration no longer asks for, or one about to be
    /// created again in a new form.
    Drop(ObjectKind),
    /// An object the declaration asks for that is not there.
    Create(ObjectKind),
    /// A column added to a table in place: `ALTER TABLE ... ADD COLUMN`
    /// leaves its rows untouched.
    AddColumn,
    /// A column dropped from a table in place: `ALTER TABLE ... DROP COLUMN`
    /// rewrites the rows but not the indexes.
    DropColumn,
    /// Part of replacing a table with its declared version.
    Rebuild(RebuildStep),
}

/// Which part of a table rebuild a step is.
///
/// The procedure is
/// [the one SQLite documents](https://www.sqlite.org/lang_altertable.html#otheralter):
/// build the new table beside the old one, copy the columns they share, drop
/// the old one, rename the new one into place.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RebuildStep {
    /// Create the replacement under a name of its own.
    Create,
    /// Copy the columns both versions have.
    Copy,
    /// Drop the table being replaced.
    Drop,
    /// Rename the replacement into place.
    Rename,
    /// Restore the `AUTOINCREMENT` counter the rebuild would reset.
    Sequence,
}

/// One statement of a [`Plan`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Step {
    kind: StepKind,
    object: String,
    sql: String,
}

impl Step {
    pub(crate) fn new(kind: StepKind, object: &str, sql: String) -> Self {
        Self {
            kind,
            object: object.to_owned(),
            sql,
        }
    }

    /// What this step is for.
    #[must_use]
    pub fn kind(&self) -> StepKind {
        self.kind
    }

    /// The name of the object it acts on. For a rebuild, the table being
    /// rebuilt.
    #[must_use]
    pub fn object(&self) -> &str {
        &self.object
    }

    /// The statement itself.
    #[must_use]
    pub fn sql(&self) -> &str {
        &self.sql
    }
}

impl fmt::Display for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.sql)
    }
}

/// The statements that would bring a database in line with a declaration, in
/// the order they would run.
///
/// A database that already matches its declaration produces an empty plan.
/// Displays as the statements, one per line.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Plan {
    steps: Vec<Step>,
}

impl Plan {
    pub(crate) fn push(&mut self, kind: StepKind, object: &str, sql: String) {
        self.steps.push(Step::new(kind, object, sql));
    }

    /// Whether there is nothing to do.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    /// How many statements it holds.
    #[must_use]
    pub fn len(&self) -> usize {
        self.steps.len()
    }

    /// The steps, in the order they would run.
    pub fn iter(&self) -> slice::Iter<'_, Step> {
        self.steps.iter()
    }
}

impl<'a> IntoIterator for &'a Plan {
    type IntoIter = slice::Iter<'a, Step>;
    type Item = &'a Step;

    fn into_iter(self) -> Self::IntoIter {
        self.steps.iter()
    }
}

impl IntoIterator for Plan {
    type IntoIter = std::vec::IntoIter<Step>;
    type Item = Step;

    fn into_iter(self) -> Self::IntoIter {
        self.steps.into_iter()
    }
}

impl fmt::Display for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for step in &self.steps {
            writeln!(f, "{step}")?;
        }
        Ok(())
    }
}

/// A change the declaration asks for that a migration will not make on its
/// own.
///
/// A refusal is not a failure to understand the declaration: it is a change
/// whose consequences only the author of the declaration knows. Every refusal
/// is reported at once, in [`Error::Refused`](crate::Error::Refused).
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Refusal {
    /// A table is no longer declared.
    ///
    /// Dropping is indistinguishable from renaming: a schema that renames a
    /// table declares exactly what a schema that drops one and adds another
    /// declares. [`Migration::allow_drop`](crate::Migration::allow_drop)
    /// permits it; renames belong in a
    /// [premigration](crate::Migration::premigration).
    UndeclaredTable(String),

    /// A table's name is declared, but as something else. Replacing a table
    /// with a view of the same name drops the table all the same.
    TableDeclaredAs {
        /// The table that would be dropped.
        table: String,
        /// What the declaration makes of that name instead.
        kind: ObjectKind,
    },

    /// A virtual table is declared differently than it exists. It is defined
    /// by its module, so there is no way to build a second one beside it
    /// holding the same content.
    VirtualTableChanged(String),

    /// A column is no longer declared, for the same reason as
    /// [`UndeclaredTable`](Self::UndeclaredTable).
    UndeclaredColumn {
        /// The table it belongs to.
        table: String,
        /// The column itself.
        column: String,
    },

    /// A new `NOT NULL` column has no default and the table already has rows:
    /// nothing says what those rows should hold.
    NotNullWithoutDefault {
        /// The table being rebuilt.
        table: String,
        /// The column that cannot be filled.
        column: String,
    },

    /// The name a rebuild needs for the replacement table is taken.
    TemporaryNameTaken {
        /// The table being rebuilt.
        table: String,
        /// The name it needed.
        temporary: String,
    },
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UndeclaredTable(table) => {
                write!(f, "table {} is not declared", quote_ident(table))
            },
            Self::TableDeclaredAs { table, kind } => {
                write!(f, "table {} is declared as a {kind}", quote_ident(table))
            },
            Self::VirtualTableChanged(table) => write!(
                f,
                "virtual table {} is declared differently and cannot be rebuilt; change it in a \
                 premigration",
                quote_ident(table)
            ),
            Self::UndeclaredColumn { table, column } => write!(
                f,
                "column {}.{} is not declared",
                quote_ident(table),
                quote_ident(column)
            ),
            Self::NotNullWithoutDefault { table, column } => write!(
                f,
                "column {table}.{column} is NOT NULL without a default and {table} is not empty; \
                 give it a default, or fill it in a premigration",
                table = quote_ident(table),
                column = quote_ident(column),
            ),
            Self::TemporaryNameTaken { table, temporary } => write!(
                f,
                "rebuilding {} needs the name {}, which is taken",
                quote_ident(table),
                quote_ident(temporary)
            ),
        }
    }
}

/// What a migration did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct Applied {
    /// How many statements of the plan it ran.
    pub statements: usize,
    /// How many rows it wrote, the seed and the premigration included.
    pub rows: i64,
    /// How long it took, transaction and all.
    pub duration: Duration,
}

impl Applied {
    /// Whether the migration ran no statements and wrote no rows.
    ///
    /// That is the usual sign that the database already matched its
    /// declaration — but SQLite does not count what DDL touches, so a
    /// premigration that only ran `ALTER TABLE` is a no-op by this measure
    /// and still changed the schema.
    #[must_use]
    pub fn is_noop(&self) -> bool {
        self.statements == 0 && self.rows == 0
    }
}

/// A pair of tables a migration left with rows pointing at nothing.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ForeignKeyViolation {
    /// The table holding the reference.
    pub child: String,
    /// The table it points at.
    pub parent: String,
}

impl fmt::Display for ForeignKeyViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} -> {}",
            quote_ident(&self.child),
            quote_ident(&self.parent)
        )
    }
}
