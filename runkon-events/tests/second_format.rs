//! A second format, written outside the crate with only its public items: it needs no
//! change to the event model. `tsv-test` puts an event on one line of tab-separated fields:
//! the time, the kind, then the kind's fields, with `-` for an unknown value.

use std::cell::RefCell;

use chrono::{DateTime, TimeZone, Utc};
use runkon_events::{
    EventError, EventReader, EventWriter, ReadEvents, RejectReason, RejectedEvent, ScriptEvent,
    StampedEvent,
};

/// Writes `tsv-test` lines to memory.
#[derive(Default)]
struct TsvWriter {
    out: RefCell<String>,
}

fn opt<T: ToString>(value: &Option<T>) -> String {
    value.as_ref().map_or_else(|| "-".to_string(), T::to_string)
}

impl EventWriter for TsvWriter {
    fn write(&self, event: &StampedEvent) -> Result<(), EventError> {
        let at = event.at.to_rfc3339();
        let fields = match event.event.clone().cleaned() {
            ScriptEvent::Progress { doing, done, total } => {
                vec![at, "p".into(), doing, opt(&done), opt(&total)]
            }
            ScriptEvent::WaitPerson { message } => vec![at, "wp".into(), message],
            ScriptEvent::WaitQuiet { message, until } => vec![
                at,
                "wq".into(),
                message,
                opt(&until.map(|u| u.to_rfc3339())),
            ],
            ScriptEvent::WaitClear => vec![at, "wc".into()],
            // The model is #[non_exhaustive]: a kind this format doesn't know is left out.
            _ => return Ok(()),
        };
        let mut out = self.out.borrow_mut();
        out.push_str(&fields.join("\t"));
        out.push('\n');
        Ok(())
    }
}

/// Reads `tsv-test` lines.
struct TsvReader;

fn time(text: &str) -> Result<DateTime<Utc>, String> {
    DateTime::parse_from_rfc3339(text)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|e| e.to_string())
}

fn count(text: &str) -> Result<Option<u64>, String> {
    match text {
        "-" => Ok(None),
        n => n.parse::<u64>().map(Some).map_err(|e| e.to_string()),
    }
}

fn decode(line: &str) -> Result<StampedEvent, String> {
    let fields: Vec<&str> = line.split('\t').collect();
    let at = time(fields[0])?;
    let event = match fields.get(1..) {
        Some(["p", doing, done, total]) => ScriptEvent::Progress {
            doing: doing.to_string(),
            done: count(done)?,
            total: count(total)?,
        },
        Some(["wp", message]) => ScriptEvent::WaitPerson {
            message: message.to_string(),
        },
        Some(["wq", message, until]) => ScriptEvent::WaitQuiet {
            message: message.to_string(),
            until: match *until {
                "-" => None,
                u => Some(time(u)?),
            },
        },
        Some(["wc"]) => ScriptEvent::WaitClear,
        _ => return Err(format!("not a tsv-test event: {line}")),
    };
    Ok(StampedEvent::new(at, event.cleaned()))
}

impl EventReader for TsvReader {
    fn read(&self, bytes: &[u8]) -> ReadEvents {
        let mut out = ReadEvents::default();
        let mut pos = 0;
        while let Some(end) = bytes[pos..].iter().position(|&b| b == b'\n') {
            let line = String::from_utf8_lossy(&bytes[pos..pos + end]);
            match decode(&line) {
                Ok(event) => out.events.push(event),
                Err(detail) => out.rejected.push(RejectedEvent {
                    at_byte: pos,
                    reason: RejectReason::Malformed { detail },
                }),
            }
            pos += end + 1;
        }
        out.consumed = pos;
        out
    }
}

#[test]
fn a_second_format_needs_no_change_to_the_event_model() {
    let at = Utc.with_ymd_and_hms(2026, 12, 31, 18, 2, 11).unwrap();
    let until = Utc.with_ymd_and_hms(2026, 12, 31, 18, 22, 11).unwrap();
    let events = vec![
        StampedEvent::new(
            at,
            ScriptEvent::Progress {
                doing: "UI tests".into(),
                done: Some(43),
                total: Some(74),
            },
        ),
        StampedEvent::new(
            at,
            ScriptEvent::Progress {
                doing: "UI tests".into(),
                done: None,
                total: None,
            },
        ),
        StampedEvent::new(
            at,
            ScriptEvent::WaitPerson {
                message: "Unlock the keychain".into(),
            },
        ),
        StampedEvent::new(
            at,
            ScriptEvent::WaitQuiet {
                message: "CI checks".into(),
                until: Some(until),
            },
        ),
        StampedEvent::new(
            at,
            ScriptEvent::WaitQuiet {
                message: "CI checks".into(),
                until: None,
            },
        ),
        StampedEvent::new(at, ScriptEvent::WaitClear),
    ];

    let writer = TsvWriter::default();
    for event in &events {
        writer.write(event).unwrap();
    }
    let text = writer.out.into_inner();
    assert!(text.starts_with("2026-12-31T18:02:11+00:00\tp\tUI tests\t43\t74\n"));

    let read = TsvReader.read(text.as_bytes());
    assert_eq!(read.events, events);
    assert!(read.rejected.is_empty());
    assert_eq!(read.consumed, text.len());
}
