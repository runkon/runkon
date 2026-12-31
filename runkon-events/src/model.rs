//! The event model: what a running script reports. It knows nothing of any format.

use chrono::{DateTime, Utc};

/// The most characters `doing` and `message` keep, as a `<<<PROGRESS>>>` line's `doing` does.
pub const TEXT_MAX_CHARS: usize = 200;

/// Something a running script reports.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScriptEvent {
    /// How far it is. The same three fields as a `<<<PROGRESS>>>` line.
    Progress {
        /// What it is doing now.
        doing: String,
        /// How many of `total` are done, if it counts.
        done: Option<u64>,
        /// How many there are in all, if it knows.
        total: Option<u64>,
    },
    /// It can't go on until a person does something.
    WaitPerson {
        /// What the person has to do.
        message: String,
    },
    /// It expects to be quiet, and until when at the latest, if it knows.
    WaitQuiet {
        /// What it waits for.
        message: String,
        /// The latest time it expects the wait to end, if it knows.
        until: Option<DateTime<Utc>>,
    },
    /// The wait is over.
    WaitClear,
}

impl ScriptEvent {
    /// The event with [`clean_text`] applied to its `doing` or `message`.
    ///
    /// Every format calls it when it writes an event and when it reads one, so an event
    /// a script wrote to the file by hand keeps to the same rules.
    pub fn cleaned(self) -> Self {
        match self {
            ScriptEvent::Progress { doing, done, total } => ScriptEvent::Progress {
                doing: clean_text(&doing),
                done,
                total,
            },
            ScriptEvent::WaitPerson { message } => ScriptEvent::WaitPerson {
                message: clean_text(&message),
            },
            ScriptEvent::WaitQuiet { message, until } => ScriptEvent::WaitQuiet {
                message: clean_text(&message),
                until,
            },
            ScriptEvent::WaitClear => ScriptEvent::WaitClear,
        }
    }
}

/// An event with the time the script reported it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StampedEvent {
    /// When the script reported it.
    pub at: DateTime<Utc>,
    /// What it reported.
    pub event: ScriptEvent,
}

impl StampedEvent {
    /// The event, stamped with the time now.
    pub fn now(event: ScriptEvent) -> Self {
        Self {
            at: Utc::now(),
            event,
        }
    }

    /// The event, stamped with `at`.
    pub fn new(at: DateTime<Utc>, event: ScriptEvent) -> Self {
        Self { at, event }
    }
}

/// `text` without its control characters, and cut to its first [`TEXT_MAX_CHARS`] characters.
pub fn clean_text(text: &str) -> String {
    text.chars()
        .filter(|c| !c.is_control())
        .take(TEXT_MAX_CHARS)
        .collect()
}
