//! The `jsonl-1` format: one JSON object per line.
//!
//! The wire types are private to this module, so the event model has no serde and a
//! later format changes nothing in it.

use std::fs::OpenOptions;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};

use crate::error::EventError;
use crate::format::{
    EventReader, EventWriter, ReadEvents, RejectReason, RejectedEvent, EVENT_MAX_BYTES,
};
use crate::model::{ScriptEvent, StampedEvent};

/// The name of the format, as `RUNKON_EVENTS_FORMAT` gives it.
pub const JSONL_1: &str = "jsonl-1";

const PROGRESS: &str = "progress";
const WAIT_PERSON: &str = "wait_person";
const WAIT_QUIET: &str = "wait_quiet";
const WAIT_CLEAR: &str = "wait_clear";

// What is written. The field order is the order of the text: `at`, `kind`, then the
// event's own fields. Optional fields are written as `null`.

#[derive(Serialize)]
struct ProgressOut<'a> {
    at: String,
    kind: &'static str,
    doing: &'a str,
    done: Option<u64>,
    total: Option<u64>,
}

#[derive(Serialize)]
struct WaitPersonOut<'a> {
    at: String,
    kind: &'static str,
    message: &'a str,
}

#[derive(Serialize)]
struct WaitQuietOut<'a> {
    at: String,
    kind: &'static str,
    message: &'a str,
    until: Option<String>,
}

#[derive(Serialize)]
struct WaitClearOut {
    at: String,
    kind: &'static str,
}

// What is read. Fields the reader doesn't know, `kind` among them, are ignored.

#[derive(Deserialize)]
struct ProgressIn {
    at: String,
    doing: String,
    #[serde(default)]
    done: Option<u64>,
    #[serde(default)]
    total: Option<u64>,
}

#[derive(Deserialize)]
struct WaitPersonIn {
    at: String,
    message: String,
}

#[derive(Deserialize)]
struct WaitQuietIn {
    at: String,
    message: String,
    #[serde(default)]
    until: Option<String>,
}

#[derive(Deserialize)]
struct WaitClearIn {
    at: String,
}

fn format_time(at: &DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

fn parse_time(field: &str, text: &str) -> Result<DateTime<Utc>, String> {
    DateTime::parse_from_rfc3339(text)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|e| format!("`{field}` is not an RFC 3339 time: {e}"))
}

/// The line of `event`, its `\n` included.
fn encode(event: &StampedEvent) -> Vec<u8> {
    let at = format_time(&event.at);
    let cleaned = event.event.clone().cleaned();
    let encoded = match &cleaned {
        ScriptEvent::Progress { doing, done, total } => serde_json::to_vec(&ProgressOut {
            at,
            kind: PROGRESS,
            doing,
            done: *done,
            total: *total,
        }),
        ScriptEvent::WaitPerson { message } => serde_json::to_vec(&WaitPersonOut {
            at,
            kind: WAIT_PERSON,
            message,
        }),
        ScriptEvent::WaitQuiet { message, until } => serde_json::to_vec(&WaitQuietOut {
            at,
            kind: WAIT_QUIET,
            message,
            until: until.as_ref().map(format_time),
        }),
        ScriptEvent::WaitClear => serde_json::to_vec(&WaitClearOut {
            at,
            kind: WAIT_CLEAR,
        }),
    };
    let mut line =
        encoded.expect("a struct of strings, numbers and options always serializes to JSON");
    line.push(b'\n');
    line
}

/// Writes `jsonl-1` events to a file.
///
/// Each [`write`](EventWriter::write) opens the file to append, writes the event's line
/// with a single `write` call and closes the file. A local file opened to append takes
/// a write of a few KiB whole on Linux and macOS, so several processes of one script
/// can write to the same file at the same time without breaking each other's lines.
/// A short write is reported as [`EventError::ShortWrite`], not finished with a second
/// write, which could land after another process's event.
#[derive(Debug, Clone)]
pub struct JsonlWriter {
    path: PathBuf,
}

impl JsonlWriter {
    /// A writer that appends to the file at `path`, and makes it if it isn't there.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// The file it writes to.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl EventWriter for JsonlWriter {
    fn write(&self, event: &StampedEvent) -> Result<(), EventError> {
        let line = encode(event);
        if line.len() > EVENT_MAX_BYTES {
            return Err(EventError::TooLarge { bytes: line.len() });
        }
        let io = |source| EventError::Io {
            path: self.path.clone(),
            source,
        };
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .map_err(io)?;
        let written = loop {
            match file.write(&line) {
                // An interrupted write wrote nothing, so it is safe to try again.
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                other => break other.map_err(io)?,
            }
        };
        if written != line.len() {
            return Err(EventError::ShortWrite {
                written,
                len: line.len(),
            });
        }
        Ok(())
    }
}

/// Reads `jsonl-1` events.
///
/// - A line ends in `\n`, and a `\r` before it is dropped. A blank line is skipped.
/// - A line over [`EVENT_MAX_BYTES`], its `\n` included, is rejected as
///   [`RejectReason::TooLarge`].
/// - A line that isn't a JSON object, has no string `kind`, or whose fields are missing or
///   of the wrong type, is rejected as [`RejectReason::Malformed`].
/// - A `kind` the reader doesn't know is skipped, neither read nor rejected, and so are
///   fields it doesn't know. A missing or `null` `done`, `total` or `until` reads as
///   `None`. `doing` and `message` are cleaned as on write, for a script that writes the
///   file itself.
/// - An unfinished last line, with no `\n`, isn't consumed, so the next call reads it once
///   it is finished. The reader keeps no state between calls, so an unfinished line that
///   is already over the limit is consumed and rejected at once, which keeps a caller's
///   buffer bounded; the rest of that line, when it ends, is then rejected as malformed.
#[derive(Debug, Clone, Copy, Default)]
pub struct JsonlReader;

impl JsonlReader {
    /// A reader.
    pub fn new() -> Self {
        Self
    }
}

impl EventReader for JsonlReader {
    fn read(&self, bytes: &[u8]) -> ReadEvents {
        let mut out = ReadEvents::default();
        let mut pos = 0;
        while pos < bytes.len() {
            let rest = &bytes[pos..];
            let Some(end) = rest.iter().position(|&b| b == b'\n') else {
                // An unfinished line of EVENT_MAX_BYTES or more is over the limit once its
                // `\n` comes.
                if rest.len() >= EVENT_MAX_BYTES {
                    out.rejected.push(RejectedEvent {
                        at_byte: pos,
                        reason: RejectReason::TooLarge { bytes: rest.len() },
                    });
                    pos = bytes.len();
                }
                break;
            };
            let size = end + 1;
            let line = &rest[..end];
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            if size > EVENT_MAX_BYTES {
                out.rejected.push(RejectedEvent {
                    at_byte: pos,
                    reason: RejectReason::TooLarge { bytes: size },
                });
            } else if !line.iter().all(u8::is_ascii_whitespace) {
                match decode(line) {
                    Ok(Some(event)) => out.events.push(event),
                    Ok(None) => {}
                    Err(detail) => out.rejected.push(RejectedEvent {
                        at_byte: pos,
                        reason: RejectReason::Malformed { detail },
                    }),
                }
            }
            pos += size;
        }
        out.consumed = pos;
        out
    }
}

/// The event of one line, `None` for a kind the reader doesn't know, or what is wrong.
fn decode(line: &[u8]) -> Result<Option<StampedEvent>, String> {
    let value: serde_json::Value =
        serde_json::from_slice(line).map_err(|e| format!("not JSON: {e}"))?;
    let serde_json::Value::Object(map) = &value else {
        return Err("not a JSON object".into());
    };
    let kind = match map.get("kind") {
        Some(serde_json::Value::String(kind)) => kind.clone(),
        Some(_) => return Err("`kind` is not a string".into()),
        None => return Err("no `kind`".into()),
    };
    let fields = |e: serde_json::Error| format!("a bad {kind} event: {e}");
    let (at, event) = match kind.as_str() {
        PROGRESS => {
            let p: ProgressIn = serde_json::from_value(value).map_err(fields)?;
            let event = ScriptEvent::Progress {
                doing: p.doing,
                done: p.done,
                total: p.total,
            };
            (p.at, event)
        }
        WAIT_PERSON => {
            let w: WaitPersonIn = serde_json::from_value(value).map_err(fields)?;
            (w.at, ScriptEvent::WaitPerson { message: w.message })
        }
        WAIT_QUIET => {
            let w: WaitQuietIn = serde_json::from_value(value).map_err(fields)?;
            let until = w
                .until
                .as_deref()
                .map(|u| parse_time("until", u))
                .transpose()?;
            (
                w.at,
                ScriptEvent::WaitQuiet {
                    message: w.message,
                    until,
                },
            )
        }
        WAIT_CLEAR => {
            let w: WaitClearIn = serde_json::from_value(value).map_err(fields)?;
            (w.at, ScriptEvent::WaitClear)
        }
        _ => return Ok(None),
    };
    Ok(Some(StampedEvent::new(
        parse_time("at", &at)?,
        event.cleaned(),
    )))
}
