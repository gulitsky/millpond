//! What this crate returns when it cannot do what was asked.

use std::{error::Error as StdError, fmt};

use crate::plan::{ForeignKeyViolation, Refusal};

/// Whatever a premigration failed with.
pub type BoxError = Box<dyn StdError + Send + Sync>;

/// The result of every fallible operation in this crate.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Which pool an error came from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    /// The single-connection writer.
    ReadWrite,
    /// The concurrent reader.
    ReadOnly,
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ReadWrite => "read-write",
            Self::ReadOnly => "read-only",
        })
    }
}

/// Everything this crate can fail with.
///
/// The enum is `#[non_exhaustive]`, so that a new way to fail is not a
/// breaking change.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A pool could not be opened, or its first connection could not be made.
    #[error("open {role} pool on {path}: {source}")]
    Open {
        /// The pool that failed.
        role: Role,
        /// The database it was opened on.
        path: String,
        /// What SQLite said.
        #[source]
        source: sqlx::Error,
    },

    /// A pragma from [`Options::pragma`](crate::Options::pragma) could end
    /// the statement early and start another one.
    #[error("pragma {name:?} = {value:?} contains a statement terminator or a line break")]
    Pragma {
        /// The offending name.
        name: String,
        /// The offending value.
        value: String,
    },

    /// The declared schema is blank.
    ///
    /// An empty declaration describes a database with nothing in it, which is
    /// far more likely to be a schema that failed to load than a request to
    /// drop everything.
    #[error("the declared schema is empty")]
    EmptySchema,

    /// A pattern passed to [`Migration::ignore`](crate::Migration::ignore)
    /// is blank.
    #[error("an ignore pattern must not be empty")]
    EmptyIgnorePattern,

    /// The declared schema could not be executed into a fresh database.
    #[error("execute the declared schema: {0}")]
    Schema(#[source] sqlx::Error),

    /// The schema the database holds could not be read.
    #[error("read the schema: {0}")]
    ReadSchema(#[source] sqlx::Error),

    /// The in-memory database the declaration is executed into could not be
    /// opened.
    #[error("open a scratch database: {0}")]
    Scratch(#[source] sqlx::Error),

    /// A `CREATE TABLE` statement could not be rewritten under another name,
    /// which is how this crate compares and rebuilds tables without parsing
    /// SQL.
    #[error("rewrite a declaration under the name {name:?}: {source}")]
    Rewrite {
        /// The name it was to be rewritten under.
        name: String,
        /// What SQLite said.
        #[source]
        source: sqlx::Error,
    },

    /// The migration would have done something it will not do on its own.
    /// Every problem is reported, not one per run.
    #[error(
        "migration refused:\n  {}",
        .0.iter().map(ToString::to_string).collect::<Vec<_>>().join("\n  ")
    )]
    Refused(Vec<Refusal>),

    /// A premigration failed, rolling the whole migration back.
    #[error("premigration: {0}")]
    Premigration(#[source] BoxError),

    /// A statement of the plan failed.
    #[error("apply {statement}: {source}")]
    Apply {
        /// The statement that failed.
        statement: String,
        /// What SQLite said.
        #[source]
        source: sqlx::Error,
    },

    /// The seed failed.
    #[error("apply the seed: {0}")]
    Seed(#[source] sqlx::Error),

    /// The migration would have left rows pointing at nothing. Lists the
    /// first five distinct table pairs.
    #[error(
        "migration would leave foreign keys pointing at nothing: {}",
        .0.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
    )]
    ForeignKeys(Vec<ForeignKeyViolation>),

    /// [`Writer::quick_check`](crate::Writer::quick_check) found the database
    /// damaged. Holds what SQLite reported, at most 100 lines.
    #[error("database is damaged:\n  {}", .0.join("\n  "))]
    Corrupt(Vec<String>),

    /// Anything SQLite reported that this crate has nothing to add to.
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
}
