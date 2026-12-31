//! Typed events a running script step reports to runkon: how far it is, and whether it
//! waits for a person or expects to be quiet.
//!
//! The crate depends on no other runkon crate, so a script's helper program can write
//! events without pulling in the engine.
//!
//! # The model
//!
//! A [`ScriptEvent`] is something a script reports:
//!
//! - [`ScriptEvent::Progress`]: how far it is, with the same three fields as a
//!   `<<<PROGRESS>>>` line: `doing`, and optionally `done` of `total`.
//! - [`ScriptEvent::WaitPerson`]: it can't go on until a person does what `message` says.
//! - [`ScriptEvent::WaitQuiet`]: it expects to be quiet while it waits for `message`, and
//!   until `until` at the latest, if it knows.
//! - [`ScriptEvent::WaitClear`]: the wait is over.
//!
//! A [`StampedEvent`] is an event with the time the script reported it. `doing` and
//! `message` lose their control characters and are cut to [`TEXT_MAX_CHARS`] (200)
//! characters, by [`clean_text`], when an event is written and when it is read. The enum is
//! `#[non_exhaustive]`, so kinds can be added later. The model has no serde and knows
//! nothing of a format.
//!
//! # The format
//!
//! A format is a pair of an [`EventWriter`] and an [`EventReader`]. A reader gives the
//! events it read in [`ReadEvents`], with the ones it left out as [`RejectedEvent`]s, each
//! with its [`RejectReason`]: malformed, or over [`EVENT_MAX_BYTES`] (4 KiB, its line ending
//! included). The events after a rejected one are still read. An unfinished last event is
//! left for the next call, and [`ReadEvents::consumed`] says how far the reader got.
//!
//! The first format is `jsonl-1` ([`JsonlWriter`], [`JsonlReader`]): one JSON object per
//! line, with `at` (an RFC 3339 time in UTC), `kind`, and the kind's fields.
//!
//! ```text
//! {"at":"2026-12-31T18:02:11Z","kind":"progress","doing":"UI tests","done":43,"total":74}
//! {"at":"2026-12-31T18:02:11Z","kind":"wait_person","message":"Allow access in the dialog on this Mac"}
//! {"at":"2026-12-31T18:02:11Z","kind":"wait_quiet","message":"CI checks","until":"2026-12-31T18:22:11Z"}
//! {"at":"2026-12-31T18:02:11Z","kind":"wait_clear"}
//! ```
//!
//! - `done`, `total` and `until` are written as `null` when the script doesn't know them,
//!   and read as `None` when they are `null` or missing.
//! - A kind the reader doesn't know is skipped, and so are fields it doesn't know.
//! - A line that isn't an object with a string `kind`, or whose fields are missing or of
//!   the wrong type, is rejected as malformed.
//!
//! # The channel
//!
//! The engine tells a script step where to write its events through two environment
//! variables:
//!
//! | Variable | Value |
//! |---|---|
//! | `RUNKON_EVENTS_FILE` ([`EVENTS_FILE_VAR`]) | the absolute path of the attempt's events file |
//! | `RUNKON_EVENTS_FORMAT` ([`EVENTS_FORMAT_VAR`]) | the format's name, `jsonl-1` |
//!
//! [`writer_from_env`] gives the writer the variables ask for, or `None` when
//! `RUNKON_EVENTS_FILE` isn't set, since the program then doesn't run in a script step. A
//! missing `RUNKON_EVENTS_FORMAT` means `jsonl-1`. A format this crate doesn't write is an
//! error that names both: `this program writes jsonl-1, and the engine asks for jsonl-2`.
//!
//! ```no_run
//! use runkon_events::{EventWriter, ScriptEvent, StampedEvent};
//!
//! # fn main() -> Result<(), runkon_events::EventError> {
//! // In a Rust program that a script step runs:
//! if let Some(writer) = runkon_events::writer_from_env()? {
//!     writer.write(&StampedEvent::now(ScriptEvent::WaitPerson {
//!         message: "Unlock the keychain".into(),
//!     }))?;
//! }
//! # Ok(())
//! # }
//! ```
//!
//! The writer opens the file for each event and appends the event with a single write, so
//! several processes of one script can write to it at the same time, on macOS and Linux.
//! The engine side builds a [`Channel`], sets its [`Channel::vars`] on the step's process,
//! and reads the file with [`reader`].
//!
//! # The command
//!
//! [`command::run`] is the `runkon-event` command, so that scripts in any language report
//! events without writing a format themselves. The host supplies it, as its own binary
//! called through a link named `runkon-event`, so there is no program of runkon's own to
//! install and the command always matches the engine it talks to. The engine gives its
//! path to a script step in `RUNKON_EVENT` ([`EVENT_COMMAND_VAR`]).
//!
//! ```no_run
//! # fn called_as(_: &str) -> bool { true }
//! // The host's binary, called through a link named `runkon-event`:
//! if called_as("runkon-event") {
//!     std::process::exit(runkon_events::command::run(std::env::args_os().skip(1)));
//! }
//! ```
//!
//! A script calls it through a function that runs `true` outside a script step:
//!
//! ```sh
//! event() { "${RUNKON_EVENT:-true}" "$@"; }
//!
//! event progress "UI tests" 43 74
//! event wait person "Allow access in the dialog on this Mac"
//! event wait quiet "CI checks" --until 20m
//! event wait clear
//! ```
//!
//! It prints nothing on stdout, exits 0 when the event is sent, outside a script step and
//! when the event is lost (it then says why on stderr), and 2 on wrong use.

mod channel;
pub mod command;
mod error;
mod format;
mod jsonl;
mod model;

pub use channel::{
    formats, reader, writer_from_env, Channel, EVENTS_FILE_VAR, EVENTS_FORMAT_VAR,
    EVENT_COMMAND_VAR,
};
pub use error::EventError;
pub use format::{
    EventReader, EventWriter, ReadEvents, RejectReason, RejectedEvent, EVENT_MAX_BYTES,
};
pub use jsonl::{JsonlReader, JsonlWriter, JSONL_1};
pub use model::{clean_text, ScriptEvent, StampedEvent, TEXT_MAX_CHARS};

#[cfg(test)]
mod tests;
