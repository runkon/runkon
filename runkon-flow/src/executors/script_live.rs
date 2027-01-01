//! A running script step's live output (#388): progress lines, the line filter that keeps
//! them and `FLOW_OUTPUT` blocks out of the log, and the log written while the script runs.
//!
//! The two pipe readers of [`super::script`] feed each chunk through a [`StreamFilter`] and
//! hand what it yields to the shared [`LiveOutput`], which appends to the [`LiveLog`] and
//! keeps the newest progress and the time of the last output for the executor's monitor.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use chrono::{DateTime, Utc};

use super::script::{create_private_dir_all, LOG_CAP};
use crate::constants::{PROGRESS_DOING_MAX_CHARS, PROGRESS_LINE_MAX_BYTES, PROGRESS_MARKER};
use crate::types::{ScriptWait, StepProgress};

const FLOW_OUTPUT_START: &[u8] = b"<<<FLOW_OUTPUT>>>";
const FLOW_OUTPUT_END: &[u8] = b"<<<END_FLOW_OUTPUT>>>";

/// Which pipe of the script a chunk came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StreamKind {
    Stdout,
    Stderr,
}

impl StreamKind {
    fn header(self) -> &'static [u8] {
        match self {
            Self::Stdout => b"--- stdout ---\n",
            Self::Stderr => b"--- stderr ---\n",
        }
    }
}

/// The progress a line reports, when it is a valid progress line: the
/// [`PROGRESS_MARKER`] at byte 0, at most [`PROGRESS_LINE_MAX_BYTES`] long (without its
/// line ending), valid UTF-8, and a JSON object whose `doing` is a string and whose
/// `done` and `total`, when present, are non-negative integers. Unknown fields are
/// ignored. `doing` is stripped of control characters and cut to
/// [`PROGRESS_DOING_MAX_CHARS`] characters. Anything else is `None`: an ordinary line.
pub(super) fn parse_progress_line(line: &[u8]) -> Option<StepProgress> {
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    if line.len() > PROGRESS_LINE_MAX_BYTES {
        return None;
    }
    let rest = line.strip_prefix(PROGRESS_MARKER.as_bytes())?;
    let rest = std::str::from_utf8(rest).ok()?;
    let value: serde_json::Value = serde_json::from_str(rest.trim()).ok()?;
    let obj = value.as_object()?;
    let doing = obj.get("doing")?.as_str()?;
    let count = |key: &str| -> Option<Option<u64>> {
        match obj.get(key) {
            None | Some(serde_json::Value::Null) => Some(None),
            Some(v) => v.as_u64().map(Some),
        }
    };
    let done = count("done")?;
    let total = count("total")?;
    let doing: String = doing
        .chars()
        .filter(|c| !c.is_control())
        .take(PROGRESS_DOING_MAX_CHARS)
        .collect();
    Some(StepProgress { doing, done, total })
}

/// What one chunk of a stream turned into.
#[derive(Debug, Default)]
pub(super) struct Filtered {
    /// Bytes for the captured output, which `FLOW_OUTPUT` and the step's errors read.
    pub tail: Vec<u8>,
    /// Bytes for the live log.
    pub log: Vec<u8>,
    /// The newest valid progress line in the chunk.
    pub progress: Option<StepProgress>,
}

/// Where the filter is in a `FLOW_OUTPUT` block (stdout only).
enum Block {
    /// Not in a block.
    Outside,
    /// In a block: its bytes go to the tail as they come but are held back from the log.
    /// `end_seen` is set on the line that starts with the end marker.
    Holding { held: Vec<u8>, end_seen: bool },
}

/// How the start of the current line is classified so far.
enum LineClass {
    /// It may still become a marker line: keep holding it.
    Undecided,
    /// An ordinary line, or one whose kind is known: pass it on.
    Known,
}

/// Splits one stream into lines. A valid progress line goes to neither the tail nor the
/// log. A `FLOW_OUTPUT` block on stdout goes to the tail but not the log; a block that
/// never closes, or that grows past `block_cap`, is released to the log. Every other byte
/// goes to both, as soon as it is known not to start a marker line, so a partial line
/// reaches the log while the script sleeps.
///
/// Invariant: for input with no valid progress line, the tail bytes equal the input.
pub(super) struct StreamFilter {
    stream: StreamKind,
    /// The start of the current line, held while it may still be a marker line.
    pending: Vec<u8>,
    /// The current line's kind is known; its bytes pass on until its newline.
    mid_line: bool,
    block: Block,
    block_cap: usize,
}

impl StreamFilter {
    pub(super) fn new(stream: StreamKind, block_cap: usize) -> Self {
        Self {
            stream,
            pending: Vec::new(),
            mid_line: false,
            block: Block::Outside,
            block_cap,
        }
    }

    /// Filter one chunk.
    pub(super) fn feed(&mut self, chunk: &[u8]) -> Filtered {
        let mut out = Filtered::default();
        let mut i = 0;
        while i < chunk.len() {
            if self.mid_line {
                let rest = &chunk[i..];
                match rest.iter().position(|&b| b == b'\n') {
                    Some(p) => {
                        self.emit(&rest[..=p], &mut out);
                        self.end_line();
                        i += p + 1;
                    }
                    None => {
                        self.emit(rest, &mut out);
                        i = chunk.len();
                    }
                }
                continue;
            }
            let b = chunk[i];
            i += 1;
            self.pending.push(b);
            if b == b'\n' {
                self.complete_line(&mut out);
                continue;
            }
            if let LineClass::Known = self.classify() {
                self.start_known_line();
                let pending = std::mem::take(&mut self.pending);
                self.emit(&pending, &mut out);
                self.mid_line = true;
            }
        }
        out
    }

    /// Flush what is held at the end of the stream: a partial line is ordinary output, and
    /// a block that never closed is released to the log.
    pub(super) fn finish(&mut self) -> Filtered {
        let mut out = Filtered::default();
        if !self.pending.is_empty() {
            self.start_known_line();
            let pending = std::mem::take(&mut self.pending);
            self.emit(&pending, &mut out);
        }
        self.end_line();
        if let Block::Holding { held, .. } = std::mem::replace(&mut self.block, Block::Outside) {
            out.log.extend_from_slice(&held);
        }
        out
    }

    /// Whether the held start of a line may still become a marker line.
    fn classify(&self) -> LineClass {
        let p = self.pending.as_slice();
        let marker = PROGRESS_MARKER.as_bytes();
        let may_be_progress = !self.in_block()
            && if p.len() <= marker.len() {
                marker.starts_with(p)
            } else {
                // A trailing `\r` is allowed past the limit.
                p.starts_with(marker) && p.len() <= PROGRESS_LINE_MAX_BYTES + 1
            };
        if may_be_progress {
            return LineClass::Undecided;
        }
        let block_marker = match self.block {
            Block::Outside if self.stream == StreamKind::Stdout => Some(FLOW_OUTPUT_START),
            Block::Holding { .. } => Some(FLOW_OUTPUT_END),
            Block::Outside => None,
        };
        if let Some(m) = block_marker {
            let trimmed = trim_start(p);
            // Leading whitespace may precede a block marker; bound how long it is held.
            if trimmed.len() < m.len()
                && m.starts_with(trimmed)
                && p.len() <= PROGRESS_LINE_MAX_BYTES
            {
                return LineClass::Undecided;
            }
        }
        LineClass::Known
    }

    fn in_block(&self) -> bool {
        matches!(self.block, Block::Holding { .. })
    }

    /// A whole line is held (it ends with `\n`): drop it as progress, or pass it on.
    fn complete_line(&mut self, out: &mut Filtered) {
        let line = std::mem::take(&mut self.pending);
        if !self.in_block() {
            if let Some(progress) = parse_progress_line(&line) {
                out.progress = Some(progress);
                return;
            }
        }
        self.pending = line;
        self.start_known_line();
        let line = std::mem::take(&mut self.pending);
        self.emit(&line, out);
        self.end_line();
    }

    /// The held start of the current line is known not to be a progress line: note
    /// whether it opens or closes a `FLOW_OUTPUT` block.
    fn start_known_line(&mut self) {
        let trimmed = trim_start(&self.pending);
        let opens = self.stream == StreamKind::Stdout && trimmed.starts_with(FLOW_OUTPUT_START);
        let closes = trimmed.starts_with(FLOW_OUTPUT_END);
        if opens && !self.in_block() {
            self.block = Block::Holding {
                held: Vec::new(),
                end_seen: false,
            };
        } else if let Block::Holding { end_seen, .. } = &mut self.block {
            if closes {
                *end_seen = true;
            }
        }
    }

    /// The current line ended: a closed block is dropped from the log.
    fn end_line(&mut self) {
        self.mid_line = false;
        if let Block::Holding { end_seen: true, .. } = self.block {
            self.block = Block::Outside;
        }
    }

    /// Pass bytes of a known line on: to the tail, and to the log or the held block.
    fn emit(&mut self, bytes: &[u8], out: &mut Filtered) {
        out.tail.extend_from_slice(bytes);
        let over_cap = match &mut self.block {
            Block::Holding { held, .. } => {
                held.extend_from_slice(bytes);
                held.len() > self.block_cap
            }
            Block::Outside => {
                out.log.extend_from_slice(bytes);
                false
            }
        };
        if over_cap {
            // Too large to be a block the capture keeps whole: log it after all.
            if let Block::Holding { held, .. } = std::mem::replace(&mut self.block, Block::Outside)
            {
                out.log.extend_from_slice(&held);
            }
        }
    }
}

fn trim_start(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|b| !matches!(b, b' ' | b'\t' | b'\r'))
        .unwrap_or(bytes.len());
    &bytes[start..]
}

/// The step's log as it is written while the script runs: chronological, with a
/// `--- stdout ---` or `--- stderr ---` header each time the stream changes.
///
/// [`append`](Self::append) only buffers, so a pipe reader never waits on the file;
/// [`flush`](Self::flush) writes what is new. The file is created by the first flush that
/// has bytes, owner-only on unix. When it would pass
/// [`LOG_CAP`] it is rewritten from its newest `LOG_CAP / 2` bytes after a
/// `… [truncated N bytes]` line, so disk and memory stay bounded for endless output. A
/// write error is logged once and turns the live log off for the attempt; it never fails
/// the step.
pub(super) struct LiveLog {
    /// `None` when the host asked for no log, or after a write error or `close`.
    path: Option<PathBuf>,
    file: Option<std::fs::File>,
    /// The file's text after the truncation line, newest bytes last.
    body: Vec<u8>,
    /// How much of `body` is in the file.
    written: usize,
    /// Set when bytes were cut from `body`, so the next flush replaces the file's text.
    rewrite: bool,
    /// Bytes dropped by rewrites so far.
    dropped: u64,
    last_stream: Option<StreamKind>,
}

impl LiveLog {
    pub(super) fn new(path: Option<PathBuf>) -> Self {
        Self {
            path,
            file: None,
            body: Vec::new(),
            written: 0,
            rewrite: false,
            dropped: 0,
            last_stream: None,
        }
    }

    /// Buffer `bytes` of `stream`, with a header when the stream changed.
    pub(super) fn append(&mut self, stream: StreamKind, bytes: &[u8]) {
        if bytes.is_empty() || self.path.is_none() {
            return;
        }
        if self.last_stream != Some(stream) {
            if !self.body.is_empty() && !self.body.ends_with(b"\n") {
                self.body.push(b'\n');
            }
            self.body.extend_from_slice(stream.header());
            self.last_stream = Some(stream);
        }
        self.body.extend_from_slice(bytes);
        if self.note().len() + self.body.len() > LOG_CAP {
            self.cut_to_newest_half();
        }
    }

    /// Keep the newest half, from a line start when one is near, else a char boundary.
    fn cut_to_newest_half(&mut self) {
        let mut cut = self.body.len() - LOG_CAP / 2;
        match self.body[cut..].iter().position(|&b| b == b'\n') {
            Some(nl) if nl < LOG_CAP / 4 => cut += nl + 1,
            _ => {
                while cut < self.body.len() && (self.body[cut] & 0b1100_0000) == 0b1000_0000 {
                    cut += 1;
                }
            }
        }
        self.dropped += cut as u64;
        self.body.drain(..cut);
        self.rewrite = true;
    }

    /// Write what was appended since the last flush to the file.
    pub(super) fn flush(&mut self) {
        if self.path.is_none() || (!self.rewrite && self.written == self.body.len()) {
            return;
        }
        if let Err(e) = self.write() {
            if let Some(path) = self.path.take() {
                tracing::warn!(
                    "script: failed to write live log {}: {e}; it is written again when the \
                     script ends",
                    path.to_string_lossy()
                );
            }
            self.file = None;
            self.body = Vec::new();
        }
    }

    fn write(&mut self) -> std::io::Result<()> {
        let Some(path) = self.path.as_deref() else {
            return Ok(());
        };
        let note = self.note();
        let file = match &mut self.file {
            Some(file) => file,
            closed => closed.insert(open_private_log(path)?),
        };
        if self.rewrite {
            use std::io::Seek;
            file.set_len(0)?;
            file.seek(std::io::SeekFrom::Start(0))?;
            file.write_all(note.as_bytes())?;
            file.write_all(&self.body)?;
        } else {
            file.write_all(&self.body[self.written..])?;
        }
        self.written = self.body.len();
        self.rewrite = false;
        Ok(())
    }

    fn note(&self) -> String {
        if self.dropped == 0 {
            String::new()
        } else {
            format!("… [truncated {} bytes]\n", self.dropped)
        }
    }

    /// Flush, then stop writing and close the file, so the final log can replace it. The
    /// flushed text is what stays when the final log can't be written.
    pub(super) fn close(&mut self) {
        self.flush();
        self.file = None;
        self.path = None;
        self.body = Vec::new();
    }
}

/// Create (truncating) the live log, owner-only on unix, with its directory.
fn open_private_log(path: &Path) -> std::io::Result<std::fs::File> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            create_private_dir_all(parent)?;
        }
    }
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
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

/// What the readers have seen so far, shared with the executor's monitor.
struct LiveState {
    /// What [`LiveOutput::snapshot`] copies out.
    seen: LiveSnapshot,
    open_streams: usize,
    /// Set when a stream closes, cleared by the monitor's wait.
    changed: bool,
    /// Counts changes of progress and of the wait together, so the reporter can tell
    /// which of the two changed last.
    changes: u64,
    log: LiveLog,
}

impl LiveState {
    /// Take in `progress`, which the engine got at `now`. `progress_at` moves to `now` only
    /// when it differs from the progress before in `doing`, `done` or `total`; the counters
    /// count every one, the same progress again included.
    fn progress_changed(&mut self, progress: StepProgress, now: DateTime<Utc>) {
        self.changes += 1;
        if self.seen.progress.as_ref() != Some(&progress) {
            self.seen.progress_at = Some(now);
        }
        self.seen.progress = Some(progress);
        self.seen.progress_seq += 1;
        self.seen.progress_change = self.changes;
    }

    fn wait_changed(&mut self, wait: Option<ScriptWait>) {
        self.changes += 1;
        self.seen.wait = wait;
        self.seen.wait_seq += 1;
        self.seen.wait_change = self.changes;
    }
}

/// A copy of the live state at one moment.
#[derive(Debug, Clone, Default)]
pub(super) struct LiveSnapshot {
    pub last_output_at: Option<DateTime<Utc>>,
    /// Counts chunks with output, so the monitor can tell that something changed.
    pub output_seq: u64,
    pub progress: Option<StepProgress>,
    /// When `progress` last changed, by the engine's clock: the same progress again leaves
    /// it, and the `at` of a progress event is never read.
    pub progress_at: Option<DateTime<Utc>>,
    /// Counts progress lines and progress events, so the monitor can tell new progress
    /// from old.
    pub progress_seq: u64,
    /// What the script says it waits for, from its events file.
    pub wait: Option<ScriptWait>,
    /// Counts changes of the wait, so the monitor can tell a new wait from an old one.
    pub wait_seq: u64,
    /// The place of the last progress change among all changes of progress and the wait.
    pub progress_change: u64,
    /// The place of the last wait change among all changes of progress and the wait.
    pub wait_change: u64,
}

/// The live state of one attempt, shared by both pipe readers and the monitor.
pub(super) struct LiveOutput {
    state: Mutex<LiveState>,
    changed: Condvar,
}

impl LiveOutput {
    pub(super) fn new(log_path: Option<PathBuf>, streams: usize) -> Self {
        Self {
            state: Mutex::new(LiveState {
                seen: LiveSnapshot::default(),
                open_streams: streams,
                changed: false,
                changes: 0,
                log: LiveLog::new(log_path),
            }),
            changed: Condvar::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, LiveState> {
        // A panicked reader leaves plain data behind; keep using it.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Record what a reader got from one read: `had_output` when the read returned bytes.
    /// Doesn't wake the monitor or touch the file: the monitor picks it up on its next tick.
    pub(super) fn record(&self, stream: StreamKind, had_output: bool, filtered: Filtered) {
        self.record_at(stream, had_output, filtered, Utc::now());
    }

    /// [`record`](Self::record) at `now`: a progress line and the output it came with get
    /// the same instant.
    fn record_at(
        &self,
        stream: StreamKind,
        had_output: bool,
        filtered: Filtered,
        now: DateTime<Utc>,
    ) {
        let mut s = self.lock();
        if had_output {
            s.seen.last_output_at = Some(now);
            s.seen.output_seq += 1;
        }
        if let Some(progress) = filtered.progress {
            s.progress_changed(progress, now);
        }
        s.log.append(stream, &filtered.log);
    }

    /// Record progress the script reported with an event. It replaces the progress of a
    /// `<<<PROGRESS>>>` line as a newer line does: the newest the engine sees wins. The
    /// time is the engine's, never the event's own `at`.
    pub(super) fn record_progress(&self, progress: StepProgress) {
        self.record_progress_at(progress, Utc::now());
    }

    /// [`record_progress`](Self::record_progress) at `now`.
    fn record_progress_at(&self, progress: StepProgress, now: DateTime<Utc>) {
        self.lock().progress_changed(progress, now);
    }

    /// Record what the script says it waits for; `None` ends the wait. The same wait
    /// again ([`ScriptWait::same_wait`]) changes nothing, so its `since_at` stays, and so
    /// does `None` when no wait is open. Returns whether the wait changed.
    pub(super) fn set_wait(&self, wait: Option<ScriptWait>) -> bool {
        let mut s = self.lock();
        let same = match (&s.seen.wait, &wait) {
            (None, None) => true,
            (Some(old), Some(new)) => old.same_wait(new),
            _ => false,
        };
        if same {
            return false;
        }
        s.wait_changed(wait);
        true
    }

    /// A reader reached the end of its stream.
    pub(super) fn stream_closed(&self) {
        let mut s = self.lock();
        s.open_streams = s.open_streams.saturating_sub(1);
        s.changed = true;
        drop(s);
        self.changed.notify_all();
    }

    /// Whether every reader reached the end of its stream.
    pub(super) fn streams_closed(&self) -> bool {
        self.lock().open_streams == 0
    }

    /// Wait until a stream closes, or `timeout` passes.
    pub(super) fn wait(&self, timeout: Duration) {
        let s = self.lock();
        let (mut s, _) = self
            .changed
            .wait_timeout_while(s, timeout, |s| !s.changed)
            .unwrap_or_else(PoisonError::into_inner);
        s.changed = false;
    }

    pub(super) fn snapshot(&self) -> LiveSnapshot {
        self.lock().seen.clone()
    }

    /// Write the output recorded since the last flush to the live log.
    pub(super) fn flush_log(&self) {
        self.lock().log.flush();
    }

    /// Stop the live log, so the final log can be written over it.
    pub(super) fn close_log(&self) {
        self.lock().log.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_helpers::step_progress as progress;

    /// Feed `chunks` through a filter and collect the tail, the log and every progress.
    fn run(stream: StreamKind, chunks: &[&[u8]]) -> (Vec<u8>, Vec<u8>, Vec<StepProgress>) {
        let mut f = StreamFilter::new(stream, 1024 * 1024);
        let (mut tail, mut log, mut progress) = (Vec::new(), Vec::new(), Vec::new());
        let mut take = |o: Filtered| {
            tail.extend(o.tail);
            log.extend(o.log);
            progress.extend(o.progress);
        };
        for c in chunks {
            take(f.feed(c));
        }
        take(f.finish());
        (tail, log, progress)
    }

    #[test]
    fn valid_progress_lines_parse() {
        assert_eq!(
            parse_progress_line(
                br#"<<<PROGRESS>>> {"doing": "UI tests", "done": 43, "total": 74}"#
            ),
            Some(progress("UI tests", Some(43), Some(74)))
        );
        assert_eq!(
            parse_progress_line(b"<<<PROGRESS>>>{\"doing\":\"x\",\"extra\":[1]}\r\n"),
            Some(progress("x", None, None))
        );
        assert_eq!(
            parse_progress_line(br#"<<<PROGRESS>>> {"doing":"x","done":null}"#),
            Some(progress("x", None, None))
        );
    }

    #[test]
    fn malformed_progress_lines_do_not_parse() {
        let long = format!(
            "<<<PROGRESS>>> {{\"doing\":\"{}\"}}",
            "a".repeat(PROGRESS_LINE_MAX_BYTES)
        );
        let lines: [&[u8]; 10] = [
            b"<<<PROGRESS>>> {not json",
            br#"<<<PROGRESS>>> {"done": 1}"#,
            br#"<<<PROGRESS>>> {"doing": 3}"#,
            br#"<<<PROGRESS>>> {"doing": "x", "done": -1}"#,
            br#"<<<PROGRESS>>> {"doing": "x", "total": 1.5}"#,
            br#"<<<PROGRESS>>> ["doing"]"#,
            br#" <<<PROGRESS>>> {"doing": "x"}"#,
            br#"log: <<<PROGRESS>>> {"doing": "x"}"#,
            b"<<<PROGRESS>>> {\"doing\": \"\xff\"}",
            long.as_bytes(),
        ];
        for line in lines {
            assert_eq!(
                parse_progress_line(line),
                None,
                "{}",
                String::from_utf8_lossy(line)
            );
        }
    }

    #[test]
    fn doing_is_stripped_of_control_characters_and_cut_on_a_char_boundary() {
        let p = parse_progress_line(
            "<<<PROGRESS>>> {\"doing\": \"a\\u001b[31mb\\tc\\u0007\"}".as_bytes(),
        )
        .unwrap();
        assert_eq!(p.doing, "a[31mbc");
        let long = "é".repeat(PROGRESS_DOING_MAX_CHARS + 10);
        let p = parse_progress_line(format!("<<<PROGRESS>>> {{\"doing\":\"{long}\"}}").as_bytes())
            .unwrap();
        assert_eq!(p.doing.chars().count(), PROGRESS_DOING_MAX_CHARS);
        assert!(p.doing.chars().all(|c| c == 'é'));
    }

    #[test]
    fn progress_lines_leave_the_tail_and_the_log() {
        let first: &[u8] = b"a\n<<<PROGRESS>>> {\"doing\":\"x\",\"done\":1}\n";
        let second: &[u8] = b"b\n<<<PROGRESS>>> {\"doing\":\"y\"}\n";
        // Within one chunk only the newest progress is reported.
        let (_, _, newest) = run(StreamKind::Stderr, &[&[first, second].concat()]);
        assert_eq!(newest, vec![progress("y", None, None)]);
        let (tail, log, progress_seen) = run(StreamKind::Stderr, &[first, second]);
        assert_eq!(tail, b"a\nb\n");
        assert_eq!(log, b"a\nb\n");
        assert_eq!(
            progress_seen,
            vec![progress("x", Some(1), None), progress("y", None, None)]
        );
    }

    #[test]
    fn malformed_progress_stays_ordinary_output() {
        let input = b"<<<PROGRESS>>> {bad\n<<<PROGRESS>>> {\"doing\":\n \"split\"}\n";
        let (tail, log, progress_seen) = run(StreamKind::Stdout, &[input]);
        assert_eq!(tail, input);
        assert_eq!(log, input);
        assert!(progress_seen.is_empty());
    }

    #[test]
    fn a_marker_split_across_chunks_is_still_progress() {
        let (tail, _, progress_seen) = run(
            StreamKind::Stdout,
            &[b"x\n<<<PRO", b"GRESS>>> {\"doi", b"ng\":\"z\"}", b"\ny\n"],
        );
        assert_eq!(tail, b"x\ny\n");
        assert_eq!(progress_seen, vec![progress("z", None, None)]);
    }

    #[test]
    fn a_partial_ordinary_line_passes_at_once() {
        let mut f = StreamFilter::new(StreamKind::Stdout, 1024);
        let out = f.feed(b"working");
        assert_eq!(out.log, b"working");
        assert_eq!(out.tail, b"working");
        // A prefix of the marker is held until it can't be one.
        let out = f.feed(b"\n<<<PR");
        assert_eq!(out.log, b"\n");
        let out = f.feed(b"X");
        assert_eq!(out.log, b"<<<PRX");
    }

    #[test]
    fn a_progress_prefix_held_at_eof_is_flushed_as_output() {
        let (tail, log, progress_seen) =
            run(StreamKind::Stdout, &[b"<<<PROGRESS>>> {\"doing\":\"x\"}"]);
        assert_eq!(tail, b"<<<PROGRESS>>> {\"doing\":\"x\"}");
        assert_eq!(log, tail);
        assert!(progress_seen.is_empty());
    }

    #[test]
    fn an_oversized_progress_line_is_ordinary_output() {
        let line = format!(
            "<<<PROGRESS>>> {{\"doing\":\"{}\"}}\n",
            "a".repeat(PROGRESS_LINE_MAX_BYTES * 3)
        );
        let (tail, log, progress_seen) = run(StreamKind::Stdout, &[line.as_bytes()]);
        assert_eq!(tail, line.as_bytes());
        assert_eq!(log, line.as_bytes());
        assert!(progress_seen.is_empty());
    }

    #[test]
    fn a_flow_output_block_stays_in_the_tail_but_out_of_the_log() {
        let input = b"before\n<<<FLOW_OUTPUT>>>\n{\"markers\":[]}\n<<<END_FLOW_OUTPUT>>>\nafter\n";
        let (tail, log, _) = run(
            StreamKind::Stdout,
            &[&input[..10], &input[10..30], &input[30..]],
        );
        assert_eq!(tail, input);
        assert_eq!(log, b"before\nafter\n");
    }

    #[test]
    fn a_flow_output_block_on_stderr_is_logged() {
        let input = b"<<<FLOW_OUTPUT>>>\n{}\n<<<END_FLOW_OUTPUT>>>\n";
        let (tail, log, _) = run(StreamKind::Stderr, &[input]);
        assert_eq!(tail, input);
        assert_eq!(log, input);
    }

    #[test]
    fn an_unclosed_block_is_released_to_the_log_at_eof() {
        let input = b"a\n<<<FLOW_OUTPUT>>> {\"markers\": []}\nstill going\n";
        let (tail, log, _) = run(StreamKind::Stdout, &[input]);
        assert_eq!(tail, input);
        assert_eq!(log, input);
    }

    #[test]
    fn an_oversized_block_is_released_to_the_log() {
        let mut f = StreamFilter::new(StreamKind::Stdout, 20);
        let out = f.feed(b"<<<FLOW_OUTPUT>>>\n");
        assert!(out.log.is_empty());
        let out = f.feed(b"0123456789\n");
        assert_eq!(out.log, b"<<<FLOW_OUTPUT>>>\n0123456789\n");
    }

    #[test]
    fn progress_inside_a_block_is_left_in_the_block() {
        let input =
            b"<<<FLOW_OUTPUT>>>\n<<<PROGRESS>>> {\"doing\":\"x\"}\n{}\n<<<END_FLOW_OUTPUT>>>\n";
        let (tail, log, progress_seen) = run(StreamKind::Stdout, &[input]);
        assert_eq!(tail, input);
        assert!(log.is_empty());
        assert!(progress_seen.is_empty());
    }

    #[test]
    fn without_progress_the_tail_is_the_input_byte_for_byte() {
        let input: Vec<u8> =
            b"plain\n  <<<FLOW_OUTPUT>>>\n{\"context\":\"c\"}\n<<<END_FLOW_OUTPUT>>>\n\
            <<<PROGRESS without json\n\xff\xfe binary\r\n<<<\n<<\nlast without newline"
                .to_vec();
        for split in [1, 2, 3, 7, 64, input.len()] {
            let chunks: Vec<&[u8]> = input.chunks(split).collect();
            let (tail, _, progress_seen) = run(StreamKind::Stdout, &chunks);
            assert_eq!(tail, input, "split {split}");
            assert!(progress_seen.is_empty());
        }
    }

    fn read(path: &Path) -> String {
        std::fs::read_to_string(path).unwrap()
    }

    #[test]
    fn live_log_writes_a_header_on_each_stream_switch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.log");
        let mut log = LiveLog::new(Some(path.clone()));
        log.append(StreamKind::Stdout, b"one\n");
        log.append(StreamKind::Stdout, b"two");
        log.append(StreamKind::Stderr, b"err\n");
        log.append(StreamKind::Stdout, b"three\n");
        log.flush();
        assert_eq!(
            read(&path),
            "--- stdout ---\none\ntwo\n--- stderr ---\nerr\n--- stdout ---\nthree\n"
        );
    }

    #[test]
    fn live_log_is_created_on_the_first_bytes_only() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sub/s.log");
        let mut log = LiveLog::new(Some(path.clone()));
        log.append(StreamKind::Stdout, b"");
        log.flush();
        assert!(!path.exists());
        assert!(!dir.path().join("sub").exists());
        log.append(StreamKind::Stdout, b"x");
        assert!(!path.exists(), "append only buffers");
        log.flush();
        assert!(path.exists());
    }

    #[test]
    fn live_log_reaches_the_file_on_flush_and_on_close() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.log");
        let mut log = LiveLog::new(Some(path.clone()));
        log.append(StreamKind::Stdout, b"one\n");
        log.flush();
        log.append(StreamKind::Stdout, b"two\n");
        assert_eq!(read(&path), "--- stdout ---\none\n");
        log.flush();
        log.flush();
        assert_eq!(read(&path), "--- stdout ---\none\ntwo\n");
        log.append(StreamKind::Stdout, b"three\n");
        log.close();
        assert_eq!(read(&path), "--- stdout ---\none\ntwo\nthree\n");
    }

    #[cfg(unix)]
    #[test]
    fn live_log_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a/s.log");
        let mut log = LiveLog::new(Some(path.clone()));
        log.append(StreamKind::Stderr, b"secret\n");
        log.flush();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&path), 0o600);
        assert_eq!(mode(path.parent().unwrap()), 0o700);
    }

    #[test]
    fn live_log_stays_within_its_cap_for_endless_output() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.log");
        let mut log = LiveLog::new(Some(path.clone()));
        let line = b"0123456789abcdefghijklmnopqrstuvwxyz\n";
        let mut total = 0usize;
        for i in 0..150_000 {
            let stream = if i % 1000 == 0 {
                StreamKind::Stderr
            } else {
                StreamKind::Stdout
            };
            log.append(stream, line);
            if i % 100 == 0 {
                log.flush();
            }
            total += line.len();
            if i % 5000 == 0 {
                log.flush();
                assert!(std::fs::metadata(&path).unwrap().len() as usize <= LOG_CAP + 64);
            }
            assert!(log.body.len() <= LOG_CAP + 64);
        }
        log.append(StreamKind::Stdout, b"NEWEST\n");
        log.flush();
        assert!(total > 5 * 1024 * 1024);
        let text = read(&path);
        assert!(text.len() <= LOG_CAP + 64, "{}", text.len());
        assert!(text.starts_with("… [truncated "), "{}", &text[..40]);
        assert!(text.ends_with("NEWEST\n"));
    }

    #[test]
    fn no_path_writes_nothing() {
        let mut log = LiveLog::new(None);
        log.append(StreamKind::Stdout, b"x\n");
        assert!(log.body.is_empty());
    }

    #[test]
    fn live_output_tracks_progress_and_output() {
        let live = LiveOutput::new(None, 2);
        assert_eq!(live.snapshot().output_seq, 0);
        live.record(
            StreamKind::Stdout,
            true,
            Filtered {
                progress: Some(progress("a", None, None)),
                ..Filtered::default()
            },
        );
        let snap = live.snapshot();
        assert_eq!(snap.output_seq, 1);
        assert_eq!(snap.progress_seq, 1);
        assert!(snap.last_output_at.is_some());
        assert_eq!(snap.progress, Some(progress("a", None, None)));
        assert!(!live.streams_closed());
        live.stream_closed();
        live.wait(Duration::from_secs(5));
        live.stream_closed();
        assert!(live.streams_closed());
    }

    fn person(message: &str, secs: i64) -> ScriptWait {
        ScriptWait::Person {
            message: message.to_string(),
            since_at: chrono::DateTime::from_timestamp(secs, 0).unwrap(),
        }
    }

    #[test]
    fn the_same_wait_again_changes_nothing_and_keeps_since_at() {
        let live = LiveOutput::new(None, 2);
        assert!(!live.set_wait(None), "no wait to end");
        assert!(live.set_wait(Some(person("a", 1))));
        assert!(!live.set_wait(Some(person("a", 2))));
        let snap = live.snapshot();
        assert_eq!(snap.wait, Some(person("a", 1)));
        assert_eq!(snap.wait_seq, 1);
        assert!(live.set_wait(Some(person("b", 3))));
        assert!(live.set_wait(None));
        let snap = live.snapshot();
        assert_eq!(snap.wait, None);
        assert_eq!(snap.wait_seq, 3);
    }

    #[test]
    fn progress_from_events_and_lines_shares_one_newest_and_leaves_the_wait() {
        let live = LiveOutput::new(None, 2);
        live.set_wait(Some(person("a", 1)));
        live.record_progress(progress("event", None, None));
        live.record(
            StreamKind::Stdout,
            true,
            Filtered {
                progress: Some(progress("line", None, None)),
                ..Filtered::default()
            },
        );
        let snap = live.snapshot();
        assert_eq!(snap.progress, Some(progress("line", None, None)));
        assert_eq!(snap.progress_seq, 2);
        assert_eq!(
            snap.wait,
            Some(person("a", 1)),
            "progress doesn't end a wait"
        );
        assert!(snap.wait_change < snap.progress_change);
        live.record_progress(progress("event 2", None, None));
        assert_eq!(
            live.snapshot().progress,
            Some(progress("event 2", None, None))
        );
        live.set_wait(None);
        let snap = live.snapshot();
        assert!(snap.progress_change < snap.wait_change);
    }

    fn t(secs: i64) -> DateTime<Utc> {
        chrono::DateTime::from_timestamp(1_800_000_000 + secs, 0).unwrap()
    }

    /// One read of a progress line, at `secs`.
    fn line_at(live: &LiveOutput, p: StepProgress, secs: i64) {
        live.record_at(
            StreamKind::Stdout,
            true,
            Filtered {
                progress: Some(p),
                ..Filtered::default()
            },
            t(secs),
        );
    }

    /// One read of ordinary output, at `secs`.
    fn output_at(live: &LiveOutput, secs: i64) {
        live.record_at(
            StreamKind::Stdout,
            true,
            Filtered {
                log: b"still running\n".to_vec(),
                tail: b"still running\n".to_vec(),
                ..Filtered::default()
            },
            t(secs),
        );
    }

    #[test]
    fn a_progress_line_gives_progress_at_the_time_of_its_read() {
        let live = LiveOutput::new(None, 2);
        line_at(&live, progress("UI tests", Some(43), Some(74)), 1);
        let snap = live.snapshot();
        assert_eq!(snap.progress_at, Some(t(1)));
        assert_eq!(snap.last_output_at, Some(t(1)), "the same instant");
    }

    #[test]
    fn output_alone_moves_last_output_at_and_leaves_progress_at() {
        let live = LiveOutput::new(None, 2);
        line_at(&live, progress("UI tests", Some(43), Some(74)), 1);
        output_at(&live, 5);
        output_at(&live, 9);
        let snap = live.snapshot();
        assert_eq!(snap.last_output_at, Some(t(9)));
        assert_eq!(snap.progress_at, Some(t(1)));
        assert_eq!(
            snap.progress,
            Some(progress("UI tests", Some(43), Some(74)))
        );
    }

    #[test]
    fn the_same_progress_line_again_leaves_progress_at() {
        let live = LiveOutput::new(None, 2);
        line_at(&live, progress("UI tests", Some(43), Some(74)), 1);
        line_at(&live, progress("UI tests", Some(43), Some(74)), 5);
        let snap = live.snapshot();
        assert_eq!(snap.progress_at, Some(t(1)));
        assert_eq!(snap.last_output_at, Some(t(5)));
        assert_eq!(snap.progress_seq, 2, "each line is still counted");
    }

    #[test]
    fn the_same_progress_event_again_leaves_progress_at() {
        let live = LiveOutput::new(None, 2);
        live.record_progress_at(progress("UI tests", Some(43), Some(74)), t(1));
        live.record_progress_at(progress("UI tests", Some(43), Some(74)), t(5));
        assert_eq!(live.snapshot().progress_at, Some(t(1)));
        // An event with the progress of the line before it changes nothing either.
        line_at(&live, progress("build", None, None), 7);
        live.record_progress_at(progress("build", None, None), t(9));
        assert_eq!(live.snapshot().progress_at, Some(t(7)));
    }

    #[test]
    fn a_change_of_only_doing_done_or_total_moves_progress_at() {
        let base = progress("UI tests", Some(43), Some(74));
        let changes = [
            progress("lint", Some(43), Some(74)),
            progress("UI tests", Some(44), Some(74)),
            progress("UI tests", Some(43), Some(75)),
            progress("UI tests", None, Some(74)),
            progress("UI tests", Some(43), None),
        ];
        for changed in changes {
            // As a line.
            let live = LiveOutput::new(None, 2);
            line_at(&live, base.clone(), 1);
            line_at(&live, changed.clone(), 5);
            assert_eq!(live.snapshot().progress_at, Some(t(5)), "line {changed:?}");
            // As an event.
            let live = LiveOutput::new(None, 2);
            live.record_progress_at(base.clone(), t(1));
            live.record_progress_at(changed.clone(), t(5));
            assert_eq!(live.snapshot().progress_at, Some(t(5)), "event {changed:?}");
        }
    }

    #[test]
    fn a_progress_event_gets_the_engines_time() {
        let live = LiveOutput::new(None, 2);
        let before = Utc::now();
        live.record_progress(progress("UI tests", Some(1), Some(2)));
        let after = Utc::now();
        let at = live.snapshot().progress_at.expect("a time");
        assert!(before <= at && at <= after, "{before} <= {at} <= {after}");
    }

    #[test]
    fn without_progress_progress_at_is_none() {
        let live = LiveOutput::new(None, 2);
        assert_eq!(live.snapshot().progress_at, None);
        output_at(&live, 1);
        let snap = live.snapshot();
        assert_eq!(snap.progress_at, None);
        assert_eq!(snap.last_output_at, Some(t(1)));
    }
}
