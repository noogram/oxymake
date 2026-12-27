//! Error types for the state persistence layer.
//!
//! [`StateError`] is the single error type for all `ox-state` operations.
//! It covers database errors (from `rusqlite`), migration failures, and
//! I/O errors encountered when opening or creating the database file.

/// Errors that can occur during state persistence operations.
///
/// ```
/// use ox_state::error::StateError;
///
/// let err = StateError::Migration {
///     from: 0,
///     to: 1,
///     reason: "table already exists".into(),
/// };
/// assert!(format!("{err}").contains("migration failed"));
/// ```
#[derive(Debug, thiserror::Error)]
pub enum StateError {
    /// A `rusqlite` error occurred during a database operation.
    #[error("database error: {0}")]
    Db(#[from] rusqlite::Error),

    /// The state database file is corrupt (SQLITE_CORRUPT / SQLITE_NOTADB).
    ///
    /// state.db is a regenerable cache, not the source of truth — the
    /// message must teach the user the escape hatch instead of leaving
    /// them with a raw SQLite error. A partial write on a network
    /// filesystem is one way to get here; WAL is no longer used on one
    /// (ADR-004).
    #[error(
        "state database at {path} is corrupt — it is a regenerable cache, \
         run `ox clean --state` to start fresh (underlying error: {source})"
    )]
    Corrupt {
        /// Path of the corrupt database file.
        path: String,
        /// The underlying SQLite error that revealed the corruption.
        source: rusqlite::Error,
    },

    /// A schema migration failed.
    #[error("migration failed from v{from} to v{to}: {reason}")]
    Migration {
        /// Schema version before the failed migration.
        from: u32,
        /// Target schema version.
        to: u32,
        /// Human-readable reason for the failure.
        reason: String,
    },

    /// An I/O error occurred (e.g., creating the database file).
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// A gate could not be resolved or decided (unknown name, ambiguous
    /// name, or the gate is no longer pending).
    #[error("gate error: {0}")]
    Gate(String),

    /// A job SLURM has just taken has no row that the caller may write its
    /// number in.
    #[error("job '{0}' has no row in state.db, or another ox has taken it over")]
    NotHeld(String),

    /// `OX_SQLITE_JOURNAL` held something that is not a journal mode.
    #[error(transparent)]
    Journal(#[from] ox_core::filesystem::JournalOverrideError),

    /// The filesystem the database is on serves no file lock, so SQLite
    /// cannot keep two `ox` processes apart on it. The message names the
    /// filesystem, the path and the mount option to ask for.
    #[error("{message} (underlying error: {source})")]
    NoFileLocks {
        /// What the operator has to change, in words.
        message: String,
        /// The SQLite failure that revealed it.
        source: rusqlite::Error,
    },
}

impl StateError {
    /// Whether SQLite refused the statement because it would break a
    /// constraint (primary key, unique, foreign key, …), as opposed to the
    /// database being unwritable or unavailable.
    pub fn is_constraint_violation(&self) -> bool {
        matches!(
            self,
            Self::Db(rusqlite::Error::SqliteFailure(e, _))
                if e.code == rusqlite::ErrorCode::ConstraintViolation
        )
    }
}
