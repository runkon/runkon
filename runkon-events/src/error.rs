//! The errors of writing an event and of opening the channel.

use std::path::PathBuf;

/// Why an event couldn't be written, or the channel couldn't be opened.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum EventError {
    /// The channel asks for a format this program doesn't write.
    #[error("this program writes {writes}, and the engine asks for {asked}")]
    UnknownFormat {
        /// The formats this program writes, joined with `, `.
        writes: String,
        /// The format the channel asks for.
        asked: String,
    },
    /// The events file isn't an absolute path.
    #[error("the events file must be an absolute path, not {}", .0.display())]
    NotAbsolute(PathBuf),
    /// The event is over [`EVENT_MAX_BYTES`](crate::EVENT_MAX_BYTES) as written.
    #[error(
        "the event takes {bytes} bytes, over the limit of {} bytes",
        crate::EVENT_MAX_BYTES
    )]
    TooLarge {
        /// Its size as written.
        bytes: usize,
    },
    /// The system wrote only part of the event.
    #[error("only {written} of the event's {len} bytes were written")]
    ShortWrite {
        /// The bytes written.
        written: usize,
        /// The event's size.
        len: usize,
    },
    /// The events file couldn't be opened or written.
    #[error("failed to write to the events file {}: {source}", .path.display())]
    Io {
        /// The events file.
        path: PathBuf,
        /// The system's error.
        source: std::io::Error,
    },
}
