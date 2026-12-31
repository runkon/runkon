//! The engine's side of a script step's events channel (#482): the private file each
//! attempt writes its events to, named in `RUNKON_EVENTS_FILE` and `RUNKON_EVENTS_FORMAT`,
//! and the follower that reads it while the script runs.
//!
//! The follower knows no format: it reads through a `dyn` [`EventReader`] that
//! [`events_format`] gives, the one place that names a format. Progress events go to the
//! attempt's [`LiveOutput`] as `<<<PROGRESS>>>` lines do, and waits become its
//! [`ScriptWait`]. An event the reader rejects never fails the step: the follower counts
//! them, and [`EventsFollower::finish`] gives one line for the step's log.
//!
//! A script that writes events without end can't fill the disk: once the follower has
//! read [`EVENTS_FILE_CAP`] bytes of the file, it renames it to `<file>.1` and makes a new
//! one at the same path. The renamed file is read on each poll until a poll finds nothing
//! new in it, for a writer that opened it just before the rename, and then removed. Every
//! complete event is still read, so the newest progress and wait are never lost. The bound
//! holds for writers that open the file for each event, as `runkon-events` and a shell's
//! `>>` do; a process that holds the file open keeps writing to the renamed file, which is
//! read as long as it grows.

use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use runkon_events::{Channel, EventReader, RejectReason, ScriptEvent, EVENT_MAX_BYTES};

use super::script_live::LiveOutput;
use crate::types::{ScriptWait, StepProgress};

/// The most bytes the follower reads from one events file before it rotates the file.
pub(crate) const EVENTS_FILE_CAP: u64 = 1024 * 1024;

/// How many bytes the follower reads from the file at a time.
const READ_CHUNK: usize = 64 * 1024;

/// The most bytes [`EventsFollower::finish`] reads after the attempt ended, for a process
/// the script left behind that still writes.
const FINISH_READ_LIMIT: u64 = 4 * EVENTS_FILE_CAP;

/// A format the engine reads: its name, as `RUNKON_EVENTS_FORMAT` gives it, and its reader.
pub(super) struct EventsFormat {
    pub name: String,
    pub reader: Box<dyn EventReader + Send + Sync>,
}

/// The format the engine asks script steps to write: `jsonl-1`. Tests may plug in
/// another one. `None` when the format has no reader, which never happens for `jsonl-1`.
pub(super) fn events_format() -> Option<EventsFormat> {
    #[cfg(test)]
    if let Some(make) = tests::TEST_EVENTS_FORMAT.with(std::cell::Cell::get) {
        return Some(make());
    }
    let name = runkon_events::JSONL_1;
    match runkon_events::reader(name) {
        Ok(reader) => Some(EventsFormat {
            name: name.to_string(),
            reader,
        }),
        Err(e) => {
            tracing::warn!("script: no reader for the events format {name}: {e}");
            None
        }
    }
}

/// The most bytes of one events file before it is rotated. Tests may lower it.
fn events_file_cap() -> u64 {
    #[cfg(test)]
    if let Some(cap) = tests::TEST_EVENTS_FILE_CAP.with(std::cell::Cell::get) {
        return cap;
    }
    EVENTS_FILE_CAP
}

/// The private directory that holds a step's events files, one per attempt: 0700 on unix,
/// in the system's temporary directory, and removed with what is left in it when the step
/// ends.
pub(super) struct StepEventsDir {
    dir: Option<tempfile::TempDir>,
    path: PathBuf,
}

impl StepEventsDir {
    /// A new directory for `step`. `None`, with a warning, when it can't be made: the
    /// step then runs without the channel and never fails for it.
    pub(super) fn new(step: &str) -> Option<Self> {
        let made = tempfile::Builder::new()
            .prefix("runkon-script-events-")
            .tempdir()
            .and_then(|dir| {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))?;
                }
                Ok(dir)
            });
        match made {
            Ok(dir) => {
                let path =
                    std::path::absolute(dir.path()).unwrap_or_else(|_| dir.path().to_path_buf());
                Some(Self {
                    dir: Some(dir),
                    path,
                })
            }
            Err(e) => {
                tracing::warn!(
                    "script '{step}': could not create a directory for its events file, so \
                     it runs without RUNKON_EVENTS_FILE: {e}"
                );
                None
            }
        }
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for StepEventsDir {
    fn drop(&mut self) {
        if let Some(dir) = self.dir.take() {
            if let Err(e) = dir.close() {
                tracing::warn!(
                    "could not remove the script events directory {}: {e}",
                    self.path.display()
                );
            }
        }
    }
}

/// Create (or tighten) a private events file at `path` without truncating it: a writer
/// may have made it first. Returns a handle that reads from its start.
fn open_private_events_file(path: &Path) -> std::io::Result<File> {
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(file)
}

/// Remove `path`, when it is there.
fn remove_quietly(path: &Path) {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => tracing::warn!("script: could not remove {}: {e}", path.display()),
    }
}

/// The first event left out, for the log line.
struct FirstRejected {
    at_byte: u64,
    reason: String,
}

/// Reads events through the format's reader, applies them, and counts what it rejected.
struct Decoder {
    reader: Box<dyn EventReader + Send + Sync>,
    rejected: u64,
    first_rejected: Option<FirstRejected>,
}

impl Decoder {
    /// Give `src`'s pending bytes to the reader, apply its events in order and count what
    /// it rejected.
    fn apply(&mut self, src: &mut Source, live: &LiveOutput) {
        let read = self.reader.read(&src.pending);
        for event in read.events {
            match event.event {
                ScriptEvent::Progress { doing, done, total } => {
                    live.record_progress(StepProgress { doing, done, total });
                }
                ScriptEvent::WaitPerson { message } => {
                    live.set_wait(Some(ScriptWait::Person {
                        message,
                        since_at: event.at,
                    }));
                }
                ScriptEvent::WaitQuiet { message, until } => {
                    live.set_wait(Some(ScriptWait::Quiet {
                        message,
                        since_at: event.at,
                        until,
                    }));
                }
                ScriptEvent::WaitClear => {
                    live.set_wait(None);
                }
                // A kind this engine doesn't know yet changes nothing.
                _ => {}
            }
        }
        for rejected in read.rejected {
            let reason = match rejected.reason {
                RejectReason::Malformed { detail } => format!("malformed: {detail}"),
                RejectReason::TooLarge { bytes } => too_large(bytes),
                other => format!("{other:?}"),
            };
            self.reject(src.pending_at + rejected.at_byte as u64, reason);
        }
        let consumed = read.consumed.min(src.pending.len());
        src.pending.drain(..consumed);
        src.pending_at += consumed as u64;
        // A reader that keeps an unfinished event without end would let the buffer grow;
        // past a size no event can have, it is left out.
        if src.pending.len() > EVENT_MAX_BYTES + READ_CHUNK {
            let bytes = src.pending.len();
            self.reject(src.pending_at, too_large(bytes));
            src.skip_pending();
        }
    }

    /// The file of `src` ended with bytes the reader didn't consume: one unfinished event.
    fn end_of_file(&mut self, src: &mut Source) {
        if !src.pending.iter().all(u8::is_ascii_whitespace) {
            self.reject(src.pending_at, "unfinished (no line end)".to_string());
        }
        src.skip_pending();
    }

    fn reject(&mut self, at_byte: u64, reason: String) {
        self.rejected += 1;
        if self.first_rejected.is_none() {
            self.first_rejected = Some(FirstRejected { at_byte, reason });
        }
    }
}

fn too_large(bytes: usize) -> String {
    format!("over {EVENT_MAX_BYTES} bytes ({bytes} bytes)")
}

/// One events file being read: its handle, and the start of an unfinished event.
struct Source {
    file: File,
    /// Bytes read from this file.
    read: u64,
    /// Bytes read but not yet consumed by the reader.
    pending: Vec<u8>,
    /// Where `pending` starts among all the bytes of the attempt's files.
    pending_at: u64,
}

impl Source {
    fn new(file: File, base: u64) -> Self {
        Self {
            file,
            read: 0,
            pending: Vec::new(),
            pending_at: base,
        }
    }

    fn skip_pending(&mut self) {
        self.pending_at += self.pending.len() as u64;
        self.pending.clear();
    }

    /// Read from where the last read stopped to the end of the file, or `limit` bytes,
    /// and apply the events. Returns how many bytes it read, or `None` after a read error.
    fn read_new(&mut self, decoder: &mut Decoder, live: &LiveOutput, limit: u64) -> Option<u64> {
        let mut chunk = vec![0u8; READ_CHUNK];
        let mut read = 0u64;
        while read < limit {
            match self.file.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => {
                    read += n as u64;
                    self.read += n as u64;
                    self.pending.extend_from_slice(&chunk[..n]);
                    decoder.apply(self, live);
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    tracing::warn!("script: could not read its events file: {e}");
                    return None;
                }
            }
        }
        Some(read)
    }
}

/// Reads one attempt's events file while the script runs.
pub(super) struct EventsFollower {
    step: String,
    path: PathBuf,
    rotated_path: PathBuf,
    format: String,
    decoder: Decoder,
    /// The file at `path`; `None` after a read error turned the follower off.
    current: Option<Source>,
    /// The rotated file, read on each poll until a poll finds nothing new in it.
    rotated: Option<Source>,
    /// Bytes of the attempt's files before `current`.
    base: u64,
    cap: u64,
    /// Set when a rotation failed: it is not tried again, so its warning is logged once.
    rotation_failed: bool,
}

impl EventsFollower {
    /// The follower of attempt `attempt` (from 0) of `step`, with its empty private file
    /// in `dir`. `None`, with a warning, when the file can't be made or there is no format:
    /// the attempt then runs without the channel.
    pub(super) fn new(dir: &StepEventsDir, step: &str, attempt: u32) -> Option<Self> {
        let format = events_format()?;
        let path = dir.path().join(format!("attempt-{attempt}.events"));
        let rotated_path = dir.path().join(format!("attempt-{attempt}.events.1"));
        // A file left by an attempt that couldn't remove it is not this attempt's.
        remove_quietly(&path);
        remove_quietly(&rotated_path);
        match open_private_events_file(&path) {
            Ok(file) => Some(Self {
                step: step.to_string(),
                path,
                rotated_path,
                format: format.name,
                decoder: Decoder {
                    reader: format.reader,
                    rejected: 0,
                    first_rejected: None,
                },
                current: Some(Source::new(file, 0)),
                rotated: None,
                base: 0,
                cap: events_file_cap(),
                rotation_failed: false,
            }),
            Err(e) => {
                tracing::warn!(
                    "script '{step}': could not create its events file {}, so it runs \
                     without RUNKON_EVENTS_FILE: {e}",
                    path.display()
                );
                None
            }
        }
    }

    /// The two variables to set on the script's process.
    pub(super) fn channel_vars(&self) -> [(&'static str, std::ffi::OsString); 2] {
        Channel::new(self.path.clone(), self.format.clone()).vars()
    }

    /// The events file, for tests.
    #[cfg(test)]
    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    /// Read what the script wrote since the last poll and apply it to `live`, in order.
    pub(super) fn poll(&mut self, live: &LiveOutput) {
        if let Some(mut rotated) = self.rotated.take() {
            // A writer may have opened the file just before the rename, or hold it open:
            // it is read until a poll finds nothing new in it.
            match rotated.read_new(&mut self.decoder, live, u64::MAX) {
                Some(0) | None => {
                    self.decoder.end_of_file(&mut rotated);
                    drop(rotated);
                    remove_quietly(&self.rotated_path);
                }
                Some(_) => self.rotated = Some(rotated),
            }
        }
        let Some(mut current) = self.current.take() else {
            return;
        };
        if current
            .read_new(&mut self.decoder, live, u64::MAX)
            .is_none()
        {
            tracing::warn!(
                "script '{}': later events in {} are left out",
                self.step,
                self.path.display()
            );
            return;
        }
        self.current = Some(current);
        let full = self.current.as_ref().is_some_and(|c| c.read >= self.cap);
        if full && self.rotated.is_none() && !self.rotation_failed {
            self.rotate();
        }
    }

    /// Rename the current file to `<file>.1` and make a new one at the same path.
    fn rotate(&mut self) {
        if let Err(e) = std::fs::rename(&self.path, &self.rotated_path) {
            self.rotation_failed = true;
            tracing::warn!(
                "script '{}': could not rotate its events file {}, so its size is no longer \
                 capped: {e}",
                self.step,
                self.path.display()
            );
            return;
        }
        let Some(old) = self.current.take() else {
            return;
        };
        self.base = old.pending_at + old.pending.len() as u64;
        match open_private_events_file(&self.path) {
            Ok(file) => self.current = Some(Source::new(file, self.base)),
            Err(e) => {
                // The renamed file is still read, so no event already written is lost.
                tracing::warn!(
                    "script '{}': could not make a new events file {} after rotating it; \
                     later events are left out: {e}",
                    self.step,
                    self.path.display()
                );
            }
        }
        self.rotated = Some(old);
    }

    /// The attempt ended: read what is left, remove the files, and return the line for the
    /// step's log when events were left out.
    pub(super) fn finish(mut self, live: &LiveOutput) -> Option<String> {
        for src in [self.rotated.take(), self.current.take()]
            .into_iter()
            .flatten()
        {
            let mut src = src;
            // Bounded, for a process the script left behind that still writes.
            src.read_new(&mut self.decoder, live, FINISH_READ_LIMIT);
            self.decoder.end_of_file(&mut src);
        }
        self.remove_files();
        let first = self.decoder.first_rejected.as_ref()?;
        let rejected = self.decoder.rejected;
        let events = if rejected == 1 { "event" } else { "events" };
        Some(format!(
            "[runkon] left out {rejected} {events} from {}; the first, at byte {}, was {}",
            runkon_events::EVENTS_FILE_VAR,
            first.at_byte,
            first.reason
        ))
    }

    fn remove_files(&self) {
        remove_quietly(&self.path);
        remove_quietly(&self.rotated_path);
    }
}

impl Drop for EventsFollower {
    fn drop(&mut self) {
        self.current = None;
        self.rotated = None;
        self.remove_files();
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    thread_local! {
        /// Overrides [`events_format`] on the test's thread.
        pub(in crate::executors) static TEST_EVENTS_FORMAT:
            std::cell::Cell<Option<fn() -> EventsFormat>> = const { std::cell::Cell::new(None) };
        /// Overrides [`EVENTS_FILE_CAP`] on the test's thread.
        pub(in crate::executors) static TEST_EVENTS_FILE_CAP: std::cell::Cell<Option<u64>> =
            const { std::cell::Cell::new(None) };
    }

    fn append(path: &Path, bytes: &[u8]) {
        use std::io::Write;
        std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(path)
            .unwrap()
            .write_all(bytes)
            .unwrap();
    }

    const PROGRESS_A: &[u8] =
        b"{\"at\":\"2026-12-31T18:02:11Z\",\"kind\":\"progress\",\"doing\":\"a\",\"done\":1,\"total\":2}\n";
    const PERSON: &[u8] =
        b"{\"at\":\"2026-12-31T18:02:11Z\",\"kind\":\"wait_person\",\"message\":\"m\"}\n";

    #[test]
    fn events_are_applied_in_order_and_an_unfinished_one_waits_for_its_end() {
        let dir = StepEventsDir::new("s").unwrap();
        let mut f = EventsFollower::new(&dir, "s", 0).unwrap();
        let live = LiveOutput::new(None, 2);
        append(f.path(), PROGRESS_A);
        append(f.path(), &PERSON[..10]);
        f.poll(&live);
        let snap = live.snapshot();
        assert_eq!(snap.progress.as_ref().unwrap().doing, "a");
        assert_eq!(snap.wait, None);
        append(f.path(), &PERSON[10..]);
        f.poll(&live);
        assert_eq!(live.snapshot().wait.unwrap().message(), "m");
        assert_eq!(f.finish(&live), None);
    }

    #[test]
    fn rejected_events_give_one_note_naming_the_first() {
        let dir = StepEventsDir::new("s").unwrap();
        let mut f = EventsFollower::new(&dir, "s", 0).unwrap();
        let path = f.path().to_path_buf();
        let live = LiveOutput::new(None, 2);
        append(&path, b"not json\n");
        append(&path, PROGRESS_A);
        append(&path, b"{\"at\":\"x\"");
        f.poll(&live);
        let note = f.finish(&live).unwrap();
        assert!(
            note.starts_with("[runkon] left out 2 events from RUNKON_EVENTS_FILE; the first, at byte 0, was malformed: not JSON"),
            "{note}"
        );
        assert_eq!(live.snapshot().progress.unwrap().doing, "a");
        assert!(!path.exists(), "the file is removed");
    }

    #[test]
    fn a_failed_rotation_is_not_tried_again_and_events_are_still_read() {
        TEST_EVENTS_FILE_CAP.with(|c| c.set(Some(1024)));
        let dir = StepEventsDir::new("s").unwrap();
        let mut f = EventsFollower::new(&dir, "s", 0).unwrap();
        TEST_EVENTS_FILE_CAP.with(|c| c.set(None));
        let path = f.path().to_path_buf();
        // A non-empty directory in the way makes the rename fail.
        let rotated = dir.path().join("attempt-0.events.1");
        std::fs::remove_file(&rotated).ok();
        std::fs::create_dir(&rotated).unwrap();
        std::fs::write(rotated.join("x"), b"x").unwrap();
        let live = LiveOutput::new(None, 2);
        for _ in 0..20 {
            append(&path, PROGRESS_A);
        }
        f.poll(&live);
        assert!(f.rotation_failed);
        assert!(f.rotated.is_none());
        append(&path, PROGRESS_A);
        f.poll(&live);
        assert_eq!(live.snapshot().progress_seq, 21);
        std::fs::remove_dir_all(&rotated).unwrap();
    }

    #[test]
    fn a_full_file_is_rotated_and_no_event_is_lost() {
        TEST_EVENTS_FILE_CAP.with(|c| c.set(Some(1024)));
        let dir = StepEventsDir::new("s").unwrap();
        let mut f = EventsFollower::new(&dir, "s", 0).unwrap();
        TEST_EVENTS_FILE_CAP.with(|c| c.set(None));
        let path = f.path().to_path_buf();
        let rotated = dir.path().join("attempt-0.events.1");
        let live = LiveOutput::new(None, 2);
        for _ in 0..20 {
            append(&path, PROGRESS_A);
        }
        f.poll(&live);
        assert!(rotated.exists(), "the file was rotated");
        // A writer that opened the file before the rename writes to the rotated one.
        append(&rotated, PERSON);
        append(&path, PROGRESS_A);
        f.poll(&live);
        assert!(rotated.exists(), "read again while it grows");
        f.poll(&live);
        assert!(!rotated.exists(), "removed once a poll finds nothing new");
        let snap = live.snapshot();
        assert_eq!(snap.progress_seq, 21);
        assert_eq!(snap.wait.unwrap().message(), "m");
        assert_eq!(f.finish(&live), None);
    }

    #[test]
    fn a_dropped_follower_removes_its_file() {
        let dir = StepEventsDir::new("s").unwrap();
        let f = EventsFollower::new(&dir, "s", 0).unwrap();
        let path = f.path().to_path_buf();
        assert!(path.exists());
        drop(f);
        assert!(!path.exists());
        let dir_path = dir.path().to_path_buf();
        drop(dir);
        assert!(!dir_path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn the_file_and_its_directory_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = StepEventsDir::new("s").unwrap();
        let f = EventsFollower::new(&dir, "s", 0).unwrap();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(f.path()), 0o600);
        assert_eq!(mode(dir.path()), 0o700);
    }
}
