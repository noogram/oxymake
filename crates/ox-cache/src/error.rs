//! Error types for the ox-cache crate.

/// Errors that can occur during cache operations.
#[derive(Debug, thiserror::Error)]
pub enum CacheError {
    /// An I/O error occurred while reading/writing files or the manifest.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// The cache manifest file is corrupted or cannot be deserialized.
    #[error("cache manifest corrupted: {0}")]
    Manifest(String),

    /// `OX_SQLITE_JOURNAL` held something that is not a journal mode.
    #[error(transparent)]
    Journal(#[from] ox_core::filesystem::JournalOverrideError),

    /// The filesystem the cache database is on serves no file lock, so
    /// SQLite cannot keep two `ox` processes apart on it. The message names
    /// the filesystem, the path and the mount option to ask for.
    #[error("{message} (underlying error: {source})")]
    NoFileLocks {
        /// What the operator has to change, in words.
        message: String,
        /// The SQLite failure that revealed it.
        source: rusqlite::Error,
    },

    /// A content hash did not match the expected value.
    #[error("hash mismatch for {path}: expected {expected}, got {actual}")]
    HashMismatch {
        path: String,
        expected: String,
        actual: String,
    },
}
