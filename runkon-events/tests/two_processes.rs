//! Two processes that write to one events file at the same time don't damage each other's
//! events. The test runs its own test binary twice, as two children that each run
//! `child_writes` with the channel's variables set. Plain std, so it runs on macOS and Linux.

use std::process::Command;

use runkon_events::{
    EventReader, EventWriter, JsonlReader, ScriptEvent, StampedEvent, EVENTS_FILE_VAR,
    EVENTS_FORMAT_VAR, JSONL_1, TEXT_MAX_CHARS,
};

/// Which child a process is, `a` or `b`. Unset in the parent and in a normal test run.
const CHILD_VAR: &str = "RUNKON_EVENTS_TEST_CHILD";

const EVENTS_PER_CHILD: usize = 1_000;

/// The `doing` of a child's `seq`th event: the child, the number, and padding to the
/// longest text an event keeps.
fn doing(child: &str, seq: usize) -> String {
    let head = format!("{child} {seq:04} ");
    let pad = child.repeat(TEXT_MAX_CHARS - head.len());
    format!("{head}{pad}")
}

/// What a child runs. Outside a child it returns at once.
#[test]
fn child_writes() {
    let Some(child) = std::env::var_os(CHILD_VAR) else {
        return;
    };
    let child = child.to_string_lossy().into_owned();
    let writer = runkon_events::writer_from_env()
        .expect("the channel is valid")
        .expect("the parent sets the channel");
    for seq in 0..EVENTS_PER_CHILD {
        writer
            .write(&StampedEvent::now(ScriptEvent::Progress {
                doing: doing(&child, seq),
                done: Some(seq as u64),
                total: Some(EVENTS_PER_CHILD as u64),
            }))
            .expect("the event is written");
    }
}

#[test]
fn two_processes_that_write_at_the_same_time_keep_each_others_events_whole() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.jsonl");
    let exe = std::env::current_exe().unwrap();

    let children: Vec<_> = ["a", "b"]
        .into_iter()
        .map(|child| {
            let process = Command::new(&exe)
                .args(["--exact", "child_writes", "--nocapture", "--test-threads=1"])
                .env(EVENTS_FILE_VAR, &path)
                .env(EVENTS_FORMAT_VAR, JSONL_1)
                .env(CHILD_VAR, child)
                .spawn()
                .unwrap();
            (child, process)
        })
        .collect();
    for (child, mut process) in children {
        let status = process.wait().unwrap();
        assert!(status.success(), "child {child} failed: {status}");
    }

    let bytes = std::fs::read(&path).unwrap();
    let read = JsonlReader::new().read(&bytes);
    assert!(read.rejected.is_empty(), "{:?}", read.rejected);
    assert_eq!(read.consumed, bytes.len());
    assert_eq!(read.events.len(), 2 * EVENTS_PER_CHILD);

    for child in ["a", "b"] {
        let seen: Vec<(String, Option<u64>)> = read
            .events
            .iter()
            .filter_map(|e| match &e.event {
                ScriptEvent::Progress { doing, done, .. } if doing.starts_with(child) => {
                    Some((doing.clone(), *done))
                }
                _ => None,
            })
            .collect();
        let expected: Vec<(String, Option<u64>)> = (0..EVENTS_PER_CHILD)
            .map(|seq| (doing(child, seq), Some(seq as u64)))
            .collect();
        assert_eq!(seen, expected, "the events of child {child}");
    }
}
