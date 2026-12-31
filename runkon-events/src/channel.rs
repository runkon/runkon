//! The channel: the two environment variables through which the engine tells a script
//! step where to write its events, and in which format.

use std::ffi::OsString;
use std::path::PathBuf;

use crate::error::EventError;
use crate::format::{EventReader, EventWriter};
use crate::jsonl::{JsonlReader, JsonlWriter, JSONL_1};

/// The variable that holds the absolute path of the attempt's events file.
pub const EVENTS_FILE_VAR: &str = "RUNKON_EVENTS_FILE";

/// The variable that holds the format's name, such as `jsonl-1`.
pub const EVENTS_FORMAT_VAR: &str = "RUNKON_EVENTS_FORMAT";

/// The formats this crate writes and reads.
pub const FORMATS: &[&str] = &[JSONL_1];

/// Where a script step writes its events, and in which format.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Channel {
    /// The events file. A writer needs it absolute.
    pub file: PathBuf,
    /// The format's name.
    pub format: String,
}

impl Channel {
    /// A channel to `file` in `format`.
    pub fn new(file: impl Into<PathBuf>, format: impl Into<String>) -> Self {
        Self {
            file: file.into(),
            format: format.into(),
        }
    }

    /// The channel this process's environment gives, or `None` outside a script step.
    /// See [`Channel::from_vars`].
    pub fn from_env() -> Option<Self> {
        Self::from_vars(
            std::env::var_os(EVENTS_FILE_VAR),
            std::env::var_os(EVENTS_FORMAT_VAR),
        )
    }

    /// The channel of the values of [`EVENTS_FILE_VAR`] and [`EVENTS_FORMAT_VAR`].
    ///
    /// An unset or empty file is `None`: the program doesn't run in a script step. An unset
    /// or empty format is `jsonl-1`, the only format so far.
    pub fn from_vars(file: Option<OsString>, format: Option<OsString>) -> Option<Self> {
        let file = file.filter(|f| !f.is_empty())?;
        let format = format
            .filter(|f| !f.is_empty())
            .map(|f| f.to_string_lossy().into_owned())
            .unwrap_or_else(|| JSONL_1.to_string());
        Some(Self::new(file, format))
    }

    /// The two variables to set on a script step's process.
    pub fn vars(&self) -> [(&'static str, OsString); 2] {
        [
            (EVENTS_FILE_VAR, self.file.clone().into_os_string()),
            (EVENTS_FORMAT_VAR, OsString::from(&self.format)),
        ]
    }

    /// A writer to the channel's file in its format.
    ///
    /// A relative file is [`EventError::NotAbsolute`], and a format this crate doesn't
    /// write is [`EventError::UnknownFormat`], which names both.
    pub fn writer(&self) -> Result<Box<dyn EventWriter + Send + Sync>, EventError> {
        if !self.file.is_absolute() {
            return Err(EventError::NotAbsolute(self.file.clone()));
        }
        match self.format.as_str() {
            JSONL_1 => Ok(Box::new(JsonlWriter::new(&self.file))),
            other => Err(unknown_format(other)),
        }
    }
}

/// A reader of `format`, for the engine, or [`EventError::UnknownFormat`].
pub fn reader(format: &str) -> Result<Box<dyn EventReader + Send + Sync>, EventError> {
    match format {
        JSONL_1 => Ok(Box::new(JsonlReader::new())),
        other => Err(unknown_format(other)),
    }
}

/// The writer of the channel this process's environment gives, or `None` when
/// [`EVENTS_FILE_VAR`] isn't set: the program doesn't run in a script step.
///
/// ```no_run
/// use runkon_events::{EventWriter, ScriptEvent, StampedEvent};
///
/// # fn main() -> Result<(), runkon_events::EventError> {
/// if let Some(writer) = runkon_events::writer_from_env()? {
///     writer.write(&StampedEvent::now(ScriptEvent::WaitPerson {
///         message: "Unlock the keychain".into(),
///     }))?;
/// }
/// # Ok(())
/// # }
/// ```
pub fn writer_from_env() -> Result<Option<Box<dyn EventWriter + Send + Sync>>, EventError> {
    Channel::from_env().map(|c| c.writer()).transpose()
}

fn unknown_format(asked: &str) -> EventError {
    EventError::UnknownFormat {
        writes: FORMATS.join(", "),
        asked: asked.to_string(),
    }
}
