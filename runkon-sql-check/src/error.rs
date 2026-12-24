//! The crate's error type.

use std::path::PathBuf;

/// An error the host's code returns, such as the one of its database function.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Why the check couldn't run. A bad plan is no error: it is in the [`Report`](crate::Report).
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A file or folder couldn't be read or written.
    #[error("{}: {source}", path.display())]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    /// A line of a record file isn't one JSON string.
    #[error("{}: line {line}: {message}", path.display())]
    Record {
        path: PathBuf,
        line: usize,
        message: String,
    },
    /// The record folders hold no statement, so a recording that broke can't pass.
    #[error("no SQL was recorded: run the tests with {0} set to the folder")]
    NoRecords(String),
    /// The exceptions file can't be read, or an entry in it is wrong.
    #[error("{}: {message}", path.display())]
    Exceptions { path: PathBuf, message: String },
    /// The host's database function failed, or the database it made can't be used.
    #[error("the empty database: {0}")]
    Database(BoxError),
    /// SQLite failed on the empty database.
    #[error("the empty database: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// The sources hold no Rust file.
    #[error("no Rust sources in the crates under {}", .0.display())]
    NoSources(PathBuf),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// An [`Error::Io`] for `path`.
pub(crate) fn io(path: impl Into<PathBuf>) -> impl FnOnce(std::io::Error) -> Error {
    let path = path.into();
    move |source| Error::Io { path, source }
}
