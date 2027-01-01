use std::collections::{HashMap, VecDeque};
use std::io::Read;
use std::path::Path;

use crate::dsl::{InputDecl, ScriptNode, WorkflowDef};
use crate::engine::{handle_on_fail, record_step_stopped, record_step_success, ExecutionState};
use crate::engine_error::Result;
use crate::prompt_builder::build_variable_map;
use crate::traits::persistence::{ScriptSource, StepProgressUpdate, StepUpdate};
use crate::types::ScriptWait;

use super::script_events::{EventsFollower, StepEventsDir};
use super::script_live::{LiveOutput, LiveSnapshot, StreamFilter, StreamKind};
use crate::cancellation_reason::CancellationReason;
use std::process::{Child, ExitStatus};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// The variable that gives every script step the run's script endings
/// ([`RunContext::script_extensions`](crate::traits::run_context::RunContext::script_extensions)),
/// space-separated and defaults first. A step's own `env` may set it.
const SCRIPT_EXTENSIONS_ENV: &str = "RUNKON_SCRIPT_EXTENSIONS";

/// The variables of a script step's events channel. The engine sets them on every
/// attempt, after everything else, or removes them when the step has no channel.
const EVENTS_CHANNEL_VARS: [&str; 2] = [
    runkon_events::EVENTS_FILE_VAR,
    runkon_events::EVENTS_FORMAT_VAR,
];

/// Whether the engine sets `name` for a script step's events: the channel variables
/// ([`EVENTS_CHANNEL_VARS`]) and the event command (`RUNKON_EVENT`). It sets them on every
/// attempt, after everything else, so neither a step's `env`, the workflow inputs nor the
/// env provider can set them.
fn is_engine_event_var(name: &str) -> bool {
    EVENTS_CHANNEL_VARS.contains(&name) || name == runkon_events::EVENT_COMMAND_VAR
}

/// Variables that neither workflow inputs nor the `env = { ... }` block may
/// set: overriding them would change what the script loads or who it acts as.
const SENSITIVE_ENV_VARS: &[&str] = &[
    "LD_PRELOAD",
    "LD_LIBRARY_PATH",
    "DYLD_LIBRARY_PATH",
    "PATH",
    "DYLD_INSERT_LIBRARIES",
    "PYTHONPATH",
    "RUBYLIB",
    "NODE_PATH",
    // Protect the bot-identity token resolved by `as = "..."` from being
    // silently overwritten by a workflow-authored env block.
    "GH_TOKEN",
];

/// A script step `env` value that references a declared input with no value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnresolvedEnvVar {
    pub step: String,
    pub env_key: String,
    pub variable: String,
}

impl std::fmt::Display for UnresolvedEnvVar {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "unresolved variable {{{{{}}}}} in env {} of step {}",
            self.variable, self.env_key, self.step
        )
    }
}

/// Check one script step's `env` without executing it.
///
/// Reports each `{{name}}` in an env value where `name` is a declared input that
/// should have a value (required, has a `default`, or boolean) but is missing from
/// `inputs`. Optional inputs with no default and undeclared names are not reported.
/// The engine runs this at run start; `execute_script` called directly does not.
pub fn check_script_env(
    node: &ScriptNode,
    input_decls: &[InputDecl],
    inputs: &HashMap<String, String>,
) -> Vec<UnresolvedEnvVar> {
    let mut keys: Vec<&String> = node.env.keys().collect();
    keys.sort();
    let mut out = Vec::new();
    for key in keys {
        if key.contains('=')
            || key.contains('\0')
            || SENSITIVE_ENV_VARS.contains(&key.as_str())
            || is_engine_event_var(key)
        {
            continue;
        }
        for name in crate::prompt_builder::placeholder_names(&node.env[key]) {
            let expected = input_decls
                .iter()
                .any(|d| d.name == name && d.expects_value());
            if expected && !inputs.contains_key(name) {
                let found = UnresolvedEnvVar {
                    step: node.name.clone(),
                    env_key: key.clone(),
                    variable: name.to_string(),
                };
                if !out.contains(&found) {
                    out.push(found);
                }
            }
        }
    }
    out
}

/// Run [`check_script_env`] on every script step of a workflow (body and `always`,
/// including steps nested in control-flow bodies).
pub fn check_workflow_script_env(
    def: &WorkflowDef,
    inputs: &HashMap<String, String>,
) -> Vec<UnresolvedEnvVar> {
    use crate::dsl::validation::collect_script_nodes;
    collect_script_nodes(&def.body)
        .into_iter()
        .chain(collect_script_nodes(&def.always))
        .flat_map(|n| check_script_env(n, &def.inputs, inputs))
        .collect()
}

/// How much of a script's stderr is kept in memory: the newest bytes.
const STDERR_CAPTURE_CAP: usize = 64 * 1024;
/// How much of a script's stdout is kept in memory: the newest bytes. Larger
/// than stderr's because it carries the FLOW_OUTPUT block, whose `context` and
/// extras can legitimately pass 64 KiB. A block cut by this cap fails to parse.
const STDOUT_CAPTURE_CAP: usize = 1024 * 1024;
/// Cap on a script log file (both sections together), in bytes. The live log keeps to it
/// as well.
pub(super) const LOG_CAP: usize = 64 * 1024;
/// Share of [`LOG_CAP`] the stderr section may take when stdout needs room too.
const LOG_STDERR_BUDGET: usize = 48 * 1024;
/// How many characters of stderr a failed step's `step_error` keeps (the last).
const STEP_ERROR_STDERR_CHARS: usize = 2000;
/// The longest the monitor waits before it checks the script again when no output wakes
/// it, and so the most a script's exit is noticed late.
const MONITOR_POLL: Duration = Duration::from_millis(100);
/// How long a script's process group has to exit after SIGTERM, on a run cancel, a lost
/// lease or a timeout, before it gets SIGKILL.
const KILL_GRACE: Duration = Duration::from_secs(10);
/// How long the output of a stopped script is waited for after the kill. A process that
/// left the script's process group can hold the pipes open; past this the output read so
/// far is kept and the step ends anyway.
const KILL_DRAIN: Duration = Duration::from_secs(2);
/// How often a running script checks the store for a run cancel (the run or an ancestor
/// marked cancelling by a host or another process). The run's cancel token is checked on
/// every [`MONITOR_POLL`].
const CANCEL_STORE_POLL: Duration = Duration::from_secs(1);

/// What a script printed, as kept for its log.
struct CapturedOutput {
    stderr: String,
    /// Bytes of stderr dropped by the capture cap.
    stderr_dropped: u64,
    /// Stdout outside the FLOW_OUTPUT block.
    stray_stdout: String,
    /// Bytes of stdout dropped by the capture cap.
    stdout_dropped: u64,
    /// The line that says which events of `RUNKON_EVENTS_FILE` were left out, if any.
    events_note: Option<String>,
}

/// How one run of the script ended.
enum ScriptAttempt {
    Succeeded {
        markers: Vec<String>,
        context: String,
        structured_output: Option<String>,
        duration_ms: i64,
        output: CapturedOutput,
    },
    /// A spawn error, timeout, non-zero exit or unparseable output block.
    /// `output` is `None` when the script never ran to produce any.
    Failed {
        error: String,
        output: Option<CapturedOutput>,
    },
    /// A non-zero exit whose last non-empty stderr line was the stop marker
    /// ([`crate::constants::STOP_MARKER`]): the script stopped the run on purpose.
    Stopped {
        reason: String,
        output: CapturedOutput,
    },
    /// The script was ended by SIGTERM, SIGINT or SIGHUP, or exited 143, 130 or 129
    /// ([`shutdown_signal`]): maybe by a shutdown that stops the engine too. Nothing it
    /// printed counts, the stop marker included. The engine waits before it records it,
    /// and then records it as failed with `error`, and a
    /// [`crate::types::StepFailureCause::Signal`] as its cause.
    Signalled {
        signal: i32,
        error: String,
        output: Option<CapturedOutput>,
    },
    /// The run was cancelled (or its lease lost): either the monitor stopped the script,
    /// or the attempt ended on its own around the cancel. `result_text` goes on the row.
    Cancelled {
        reason: CancellationReason,
        result_text: String,
        output: Option<CapturedOutput>,
    },
}

impl ScriptAttempt {
    /// What the script printed, when it ran.
    fn output_mut(&mut self) -> Option<&mut CapturedOutput> {
        match self {
            ScriptAttempt::Succeeded { output, .. } | ScriptAttempt::Stopped { output, .. } => {
                Some(output)
            }
            ScriptAttempt::Failed { output, .. }
            | ScriptAttempt::Signalled { output, .. }
            | ScriptAttempt::Cancelled { output, .. } => output.as_mut(),
        }
    }
}

/// The signals a shutdown ends a step with: SIGTERM, SIGINT and SIGHUP, whose numbers are
/// the same on Linux and macOS.
const SHUTDOWN_SIGNALS: [i32; 3] = [15, 2, 1];

/// The name of a signal in [`SHUTDOWN_SIGNALS`].
fn signal_name(signal: i32) -> &'static str {
    match signal {
        15 => "SIGTERM",
        2 => "SIGINT",
        1 => "SIGHUP",
        _ => "a signal",
    }
}

/// The signal that ended the script, when it was SIGTERM, SIGINT or SIGHUP: the script
/// died of it, or exited with 128 + its number (143, 130 or 129), as a script that catches
/// the signal does to say so. `None` for any other end, SIGKILL included.
fn shutdown_signal(status: &ExitStatus) -> Option<i32> {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return SHUTDOWN_SIGNALS.contains(&signal).then_some(signal);
        }
    }
    let signal = status.code()?.checked_sub(128)?;
    SHUTDOWN_SIGNALS.contains(&signal).then_some(signal)
}

/// The stop reason a script gave, if the last non-empty line of its stderr starts
/// with [`crate::constants::STOP_MARKER`]. An empty reason returns `Some("")`; the
/// caller supplies a default. Only meaningful on a non-zero exit.
fn parse_stop_marker(stderr: &str) -> Option<String> {
    let last = stderr.lines().map(str::trim).rfind(|l| !l.is_empty())?;
    last.strip_prefix(crate::constants::STOP_MARKER)
        .map(|reason| reason.trim().to_string())
}

impl ScriptAttempt {
    fn failed(error: String) -> Self {
        Self::Failed {
            error,
            output: None,
        }
    }

    /// The attempt as one a run cancel ended: a success or failure keeps its output, and a
    /// failure its error as the result text. A stop is final and is returned unchanged.
    /// The error, output and structured cause of a `Failed` or `Signalled` attempt. Any
    /// other attempt is not a failure: it gives its own text and no cause.
    fn into_failure(
        self,
    ) -> (
        String,
        Option<CapturedOutput>,
        Option<crate::types::StepFailureCause>,
    ) {
        match self {
            Self::Failed { error, output } => (error, output, None),
            Self::Signalled {
                signal,
                error,
                output,
            } => (
                error,
                output,
                Some(crate::types::StepFailureCause::Signal { signal }),
            ),
            Self::Succeeded { output, .. } | Self::Stopped { output, .. } => {
                (String::new(), Some(output), None)
            }
            Self::Cancelled {
                result_text,
                output,
                ..
            } => (result_text, output, None),
        }
    }

    fn into_cancelled(self, reason: CancellationReason) -> Self {
        match self {
            Self::Succeeded { output, .. } => Self::Cancelled {
                reason,
                result_text: crate::constants::RESULT_CANCELLED_AFTER_ATTEMPT.to_string(),
                output: Some(output),
            },
            Self::Failed { error, output } | Self::Signalled { error, output, .. } => {
                Self::Cancelled {
                    reason,
                    result_text: error,
                    output,
                }
            }
            other => other,
        }
    }
}

/// A byte buffer that keeps only the newest `cap` bytes pushed into it and
/// counts the bytes it dropped.
struct TailBuffer {
    buf: VecDeque<u8>,
    cap: usize,
    dropped: u64,
}

impl TailBuffer {
    fn new(cap: usize) -> Self {
        Self {
            buf: VecDeque::new(),
            cap,
            dropped: 0,
        }
    }

    fn push(&mut self, chunk: &[u8]) {
        if chunk.len() >= self.cap {
            self.dropped += (self.buf.len() + chunk.len() - self.cap) as u64;
            self.buf.clear();
            self.buf.extend(&chunk[chunk.len() - self.cap..]);
            return;
        }
        let over = (self.buf.len() + chunk.len()).saturating_sub(self.cap);
        self.buf.drain(..over);
        self.dropped += over as u64;
        self.buf.extend(chunk);
    }
}

/// The kept tail of a pipe and how many bytes were dropped before it.
struct Captured {
    bytes: Vec<u8>,
    dropped: u64,
}

/// Drop the continuation bytes a tail cut may have left at the front, so a cut
/// code point doesn't make the whole tail invalid UTF-8.
fn skip_partial_char(bytes: &[u8], dropped: u64) -> &[u8] {
    if dropped == 0 {
        return bytes;
    }
    let skip = bytes
        .iter()
        .take(3)
        .take_while(|b| (**b & 0b1100_0000) == 0b1000_0000)
        .count();
    &bytes[skip..]
}

/// A pipe reader thread and the tail it keeps. The tail is shared so the monitor can
/// copy it when it stops waiting for a reader a left-behind process keeps open.
struct PipeReader {
    handle: std::thread::JoinHandle<()>,
    tail: Arc<Mutex<TailBuffer>>,
    stream_name: &'static str,
}

/// A copy of the tail a reader has read so far.
fn copy_tail(tail: &Mutex<TailBuffer>) -> Captured {
    let tail = tail.lock().unwrap_or_else(PoisonError::into_inner);
    Captured {
        bytes: tail.buf.iter().copied().collect(),
        dropped: tail.dropped,
    }
}

/// Join a pipe reader thread and decode its bytes. With `detach`, a reader still running
/// is left behind and the tail it has read so far is used. A panicked reader yields an
/// empty string. Invalid UTF-8 is replaced when `lossy`, otherwise logged and yields an
/// empty string.
fn join_pipe(reader: PipeReader, lossy: bool, detach: bool) -> (String, u64) {
    let PipeReader {
        handle,
        tail,
        stream_name,
    } = reader;
    if detach && !handle.is_finished() {
        tracing::warn!(
            "script: {stream_name} is still held open by a process that left the script's \
             process group; keeping the output read so far"
        );
    } else if handle.join().is_err() {
        tracing::warn!("script: {stream_name} reader thread panicked");
        return (String::new(), 0);
    }
    let captured = copy_tail(&tail);
    let bytes = skip_partial_char(&captured.bytes, captured.dropped);
    let text = if lossy {
        String::from_utf8_lossy(bytes).into_owned()
    } else {
        String::from_utf8(bytes.to_vec()).unwrap_or_else(|e| {
            tracing::warn!("script: {stream_name} is not valid UTF-8: {e}");
            String::new()
        })
    };
    (text, captured.dropped)
}

/// Spawn a reader thread BEFORE waiting for the child to avoid pipe deadlock.
/// If the child writes more than the OS pipe buffer size to either stream
/// while the parent is blocked in wait(), the child would hang forever. The
/// thread reads to EOF but keeps only the newest `cap` bytes. Each chunk goes
/// through a [`StreamFilter`], which takes progress lines out, and what is left
/// for the log goes to `live` as it is read.
fn spawn_reader_thread<R: Read + Send + 'static>(
    mut pipe: R,
    stream: StreamKind,
    cap: usize,
    live: Arc<LiveOutput>,
) -> PipeReader {
    let stream_name = match stream {
        StreamKind::Stdout => "stdout",
        StreamKind::Stderr => "stderr",
    };
    let tail = Arc::new(Mutex::new(TailBuffer::new(cap)));
    let shared = Arc::clone(&tail);
    let handle = std::thread::spawn(move || {
        let push = |bytes: &[u8]| {
            shared
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(bytes)
        };
        let mut filter = StreamFilter::new(stream, STDOUT_CAPTURE_CAP);
        let mut chunk = [0u8; 8192];
        loop {
            match pipe.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => {
                    let filtered = filter.feed(&chunk[..n]);
                    push(&filtered.tail);
                    live.record(stream, true, filtered);
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => {
                    tracing::warn!("script: failed to read {stream_name} pipe: {e}");
                    break;
                }
            }
        }
        let filtered = filter.finish();
        push(&filtered.tail);
        live.record(stream, false, filtered);
        live.stream_closed();
    });
    PipeReader {
        handle,
        tail,
        stream_name,
    }
}

/// Whether both readers are done with their streams.
fn readers_done(stdout: &PipeReader, stderr: &PipeReader, live: &LiveOutput) -> bool {
    live.streams_closed() || (stdout.handle.is_finished() && stderr.handle.is_finished())
}

/// Join both readers into a [`CapturedOutput`], returning the full decoded
/// stdout alongside it for FLOW_OUTPUT parsing.
///
/// A process the script left behind can hold a pipe open after the script is gone. With
/// no `deadline` the readers are waited for however long that takes, as for a script that
/// ended on its own. After a kill, `deadline` bounds the wait: a reader still open then is
/// left behind, and the output it read so far is kept.
fn join_output(
    stdout_handle: PipeReader,
    stderr_handle: PipeReader,
    live: &LiveOutput,
    deadline: Option<Instant>,
) -> (String, CapturedOutput) {
    // Keep the left-behind process's output reaching the live log until the readers are
    // done.
    let mut expired = false;
    while !readers_done(&stdout_handle, &stderr_handle, live) {
        let mut wait = MONITOR_POLL;
        if let Some(deadline) = deadline {
            let now = Instant::now();
            if now >= deadline {
                expired = true;
                break;
            }
            wait = wait.min(deadline - now);
        }
        live.wait(wait);
        live.flush_log();
    }
    let (stdout, stdout_dropped) = join_pipe(stdout_handle, false, expired);
    let (stderr, stderr_dropped) = join_pipe(stderr_handle, true, expired);
    let output = CapturedOutput {
        stderr,
        stderr_dropped,
        stray_stdout: crate::helpers::strip_flow_output_block(&stdout),
        stdout_dropped,
        events_note: None,
    };
    (stdout, output)
}

/// The last `max_chars` characters of `s`.
fn last_chars(s: &str, max_chars: usize) -> &str {
    let count = s.chars().count();
    match s.char_indices().nth(count.saturating_sub(max_chars)) {
        Some((i, _)) => &s[i..],
        None => "",
    }
}

/// The last `budget` bytes of `s`, cut at a character boundary, and how many
/// bytes that left out.
fn tail_str(s: &str, budget: usize) -> (&str, usize) {
    if s.len() <= budget {
        return (s, 0);
    }
    let mut start = s.len() - budget;
    while !s.is_char_boundary(start) {
        start += 1;
    }
    (&s[start..], start)
}

/// One log section: its header, a truncation marker when bytes were dropped
/// (by the capture cap or by `budget`), and the newest bytes that fit.
fn log_section(header: &str, text: &str, reader_dropped: u64, budget: usize) -> String {
    let (tail, cut) = tail_str(text, budget);
    let dropped = reader_dropped + cut as u64;
    let mut section = format!("--- {header} ---\n");
    if dropped > 0 {
        section.push_str(&format!("… [truncated {dropped} bytes]\n"));
    }
    section.push_str(tail);
    if !section.ends_with('\n') {
        section.push('\n');
    }
    section
}

/// Write the script log to `path`. Returns `Ok(false)` without creating a file
/// when there is nothing to log. The log is about [`LOG_CAP`] bytes: each
/// section keeps its newest bytes, and a stream that needs less than its share
/// leaves the rest to the other.
fn write_script_log(path: &Path, out: &CapturedOutput) -> std::io::Result<bool> {
    let has_stderr = !out.stderr.trim().is_empty() || out.stderr_dropped > 0;
    let has_stdout = !out.stray_stdout.trim().is_empty() || out.stdout_dropped > 0;
    if !has_stderr && !has_stdout && out.events_note.is_none() {
        return Ok(false);
    }
    let stderr_len = out.stderr.len();
    let stdout_len = out.stray_stdout.len();
    let stderr_budget = if stdout_len <= LOG_CAP - LOG_STDERR_BUDGET {
        LOG_CAP - stdout_len
    } else {
        stderr_len.min(LOG_STDERR_BUDGET)
    };
    let stdout_budget = LOG_CAP - stderr_len.min(stderr_budget);

    let mut log = String::new();
    if has_stderr {
        log.push_str(&log_section(
            "stderr",
            &out.stderr,
            out.stderr_dropped,
            stderr_budget,
        ));
    }
    if has_stdout {
        log.push_str(&log_section(
            "stdout (outside FLOW_OUTPUT)",
            &out.stray_stdout,
            out.stdout_dropped,
            stdout_budget,
        ));
    }
    if let Some(note) = &out.events_note {
        log.push_str(note);
        log.push('\n');
    }
    // The log holds raw script output, which can contain tokens (`set -x`
    // traces, error text), so create it owner-only on unix.
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            create_private_dir_all(parent)?;
        }
    }
    write_private_file(path, log.as_bytes())?;
    Ok(true)
}

/// `create_dir_all` with mode 0o700 for newly created directories on unix.
pub(super) fn create_private_dir_all(dir: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(dir)
}

/// Write `data` to `path` (truncating), creating it with mode 0o600 on unix.
/// A pre-existing file is tightened to 0o600 as well.
pub(super) fn write_private_file(path: &Path, data: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    file.write_all(data)
}

/// Write the final log for one attempt when the host asked for one, over the live
/// log. Returns the path to record on the step row: only a file that exists. When
/// there is nothing to log, a live log left behind is removed. A write failure is
/// logged and never fails the step; the live log, if any, is then kept.
fn write_attempt_log(path: Option<&Path>, output: Option<&CapturedOutput>) -> Option<String> {
    let path = path?;
    let Some(output) = output else {
        remove_stale_log(path);
        return None;
    };
    match write_script_log(path, output) {
        Ok(true) => Some(path.to_string_lossy().into_owned()),
        Ok(false) => {
            remove_stale_log(path);
            None
        }
        Err(e) => {
            tracing::warn!(
                "script: failed to write log {}: {e}",
                path.to_string_lossy()
            );
            path.exists().then(|| path.to_string_lossy().into_owned())
        }
    }
}

/// Remove a live log whose attempt ended with nothing to log.
fn remove_stale_log(path: &Path) {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => tracing::warn!(
            "script: failed to remove empty log {}: {e}",
            path.to_string_lossy()
        ),
    }
}

/// End an attempt's output: write its final log over the live one, then its last live
/// state to the step row (the log path, cleared when nothing was logged), emitting the
/// last progress that wasn't sent yet. Runs before the attempt's terminal update.
fn finish_attempt_output(
    log_path: Option<&Path>,
    output: Option<&CapturedOutput>,
    live: &LiveOutput,
    reporter: LiveReporter<'_>,
) -> Option<String> {
    live.close_log();
    let log_file = write_attempt_log(log_path, output);
    reporter.finish(&live.snapshot(), log_file.clone());
    log_file
}

/// How often a running attempt's live state is written. Tests may shorten it.
fn progress_interval() -> Duration {
    #[cfg(test)]
    if let Some(interval) = tests::TEST_PROGRESS_INTERVAL.with(std::cell::Cell::get) {
        return interval;
    }
    crate::constants::PROGRESS_INTERVAL
}

/// Writes a running attempt's live state (log path, progress, wait, last output time) to
/// its step row with [`StepStore::set_step_progress`](crate::traits::persistence::StepStore::set_step_progress),
/// at most once per [`progress_interval`], and emits `EngineEvent::StepProgress` and
/// `EngineEvent::StepWaitChanged` after a write that carries new progress or another wait.
/// A new wait for a person is written at once. A failed write is logged and never fails
/// the step.
struct LiveReporter<'a> {
    state: &'a ExecutionState,
    step_id: &'a str,
    step_name: &'a str,
    generation: i64,
    output_file: Option<String>,
    interval: Duration,
    /// When the last write during the run was made; the first change writes at once.
    last_write: Option<Instant>,
    written_output_seq: u64,
    written_progress_seq: u64,
    written_wait_seq: u64,
    /// The wait of the last write that reached the store.
    written_wait: Option<ScriptWait>,
    emitted_progress_seq: u64,
    /// The wait of the last `StepWaitChanged`; `None` before the first.
    emitted_wait: Option<ScriptWait>,
    /// Whether any write reached the store.
    wrote: bool,
    /// Set when the lease was lost: later writes would fail the same way.
    lease_lost: bool,
}

impl<'a> LiveReporter<'a> {
    fn new(
        state: &'a ExecutionState,
        step_id: &'a str,
        step_name: &'a str,
        output_file: Option<String>,
    ) -> Self {
        Self {
            state,
            step_id,
            step_name,
            generation: state.expect_lease_generation(),
            output_file,
            interval: progress_interval(),
            last_write: None,
            written_output_seq: 0,
            written_progress_seq: 0,
            written_wait_seq: 0,
            written_wait: None,
            emitted_progress_seq: 0,
            emitted_wait: None,
            wrote: false,
            lease_lost: false,
        }
    }

    /// Record the log path on the row when the attempt starts, before the script runs.
    fn record_start(&mut self) {
        if self.output_file.is_some() {
            self.write(&LiveSnapshot::default());
        }
    }

    /// Write the live state when it changed and the interval has passed since the last
    /// write, or at once when the script started to wait for a person.
    fn tick(&mut self, snap: &LiveSnapshot) {
        let changed = snap.output_seq != self.written_output_seq
            || snap.progress_seq != self.written_progress_seq
            || snap.wait_seq != self.written_wait_seq;
        let due = self
            .last_write
            .is_none_or(|at| at.elapsed() >= self.interval);
        let person_waits =
            matches!(snap.wait, Some(ScriptWait::Person { .. })) && snap.wait != self.written_wait;
        if changed && (due || person_waits) {
            self.write(snap);
            self.last_write = Some(Instant::now());
        }
    }

    /// The last write of the attempt, whatever the interval, with the final log path. The
    /// attempt has ended, so it waits for nothing: the write clears the wait, and when a
    /// wait was sent, `StepWaitChanged` with `None` follows, before the step's
    /// `StepCompleted`.
    fn finish(mut self, snap: &LiveSnapshot, output_file: Option<String>) {
        let nothing_to_write = !self.wrote
            && output_file.is_none()
            && snap.last_output_at.is_none()
            && snap.progress.is_none();
        self.output_file = output_file;
        let ended = LiveSnapshot {
            wait: None,
            wait_seq: snap.wait_seq + 1,
            wait_change: u64::MAX,
            ..snap.clone()
        };
        if !nothing_to_write {
            self.write(&ended);
        }
        // Also when the write failed: the attempt is over, and a host must not keep
        // telling a person that the step needs them.
        if self.emitted_wait.is_some() {
            self.emit_wait(None);
        }
    }

    fn write(&mut self, snap: &LiveSnapshot) {
        if self.lease_lost {
            return;
        }
        let update = StepProgressUpdate {
            generation: self.generation,
            output_file: self.output_file.clone(),
            progress: snap.progress.clone(),
            progress_at: snap.progress_at,
            last_output_at: snap.last_output_at,
            script_wait: snap.wait.clone(),
        };
        match self
            .state
            .persistence
            .set_step_progress(self.step_id, update)
        {
            Ok(()) => {
                self.wrote = true;
                self.written_output_seq = snap.output_seq;
                self.written_progress_seq = snap.progress_seq;
                self.written_wait_seq = snap.wait_seq;
                self.written_wait = snap.wait.clone();
                let progress = if snap.progress_seq != self.emitted_progress_seq {
                    snap.progress.as_ref()
                } else {
                    None
                };
                self.emitted_progress_seq = snap.progress_seq;
                let wait_changed = snap.wait != self.emitted_wait;
                // In the order they changed, so a host sees what the script did.
                if wait_changed && snap.wait_change < snap.progress_change {
                    self.emit_wait(snap.wait.clone());
                    self.emit_progress(progress);
                } else {
                    self.emit_progress(progress);
                    if wait_changed {
                        self.emit_wait(snap.wait.clone());
                    }
                }
            }
            Err(e) => {
                self.lease_lost = matches!(
                    e,
                    crate::engine_error::EngineError::Cancelled(
                        crate::cancellation_reason::CancellationReason::LeaseLost
                    )
                );
                tracing::warn!(
                    "script '{}': failed to write the step's progress: {e}",
                    self.step_name
                );
            }
        }
    }

    fn emit_progress(&self, progress: Option<&crate::types::StepProgress>) {
        if let Some(progress) = progress {
            crate::engine::emit_event(
                self.state,
                crate::events::EngineEvent::StepProgress {
                    step_name: self.step_name.to_string(),
                    progress: progress.clone(),
                },
            );
        }
    }

    fn emit_wait(&mut self, wait: Option<ScriptWait>) {
        self.emitted_wait = wait.clone();
        crate::engine::emit_event(
            self.state,
            crate::events::EngineEvent::StepWaitChanged {
                step_name: self.step_name.to_string(),
                wait,
            },
        );
    }
}

/// Watches a running attempt for a run cancel: the run's cancel token on every check, and
/// the store (the run and its ancestors) at most once per [`CANCEL_STORE_POLL`].
struct CancelWatch<'a> {
    state: &'a ExecutionState,
    last_store_check: Instant,
}

impl<'a> CancelWatch<'a> {
    fn new(state: &'a ExecutionState) -> Self {
        Self {
            state,
            last_store_check: Instant::now(),
        }
    }

    /// Why the run was cancelled, once it is. `lease_lost` is set when a progress write
    /// found the lease lost; the token is then cancelled with that reason.
    fn check(&mut self, lease_lost: bool) -> Option<CancellationReason> {
        let token = &self.state.cancellation;
        if lease_lost && !token.is_cancelled() {
            token.cancel(CancellationReason::LeaseLost);
        }
        if token.is_cancelled() {
            return Some(
                token
                    .reason()
                    .unwrap_or(CancellationReason::ParentCancelled),
            );
        }
        if self.last_store_check.elapsed() < CANCEL_STORE_POLL {
            return None;
        }
        self.last_store_check = Instant::now();
        super::run_cancel_reason(self.state)
    }
}

/// Signal the script's process group. A group already gone is not an error.
#[cfg(unix)]
fn signal_group(pgid: libc::pid_t, signal: libc::c_int) {
    // SAFETY: `kill` takes plain integers and has no memory effects; a negative pid
    // addresses the process group, and `stop_script` never passes 0 or -1.
    let ret = unsafe { libc::kill(-pgid, signal) };
    if ret != 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() != Some(libc::ESRCH) {
            tracing::warn!("script: signal {signal} to process group {pgid} failed: {err}");
        }
    }
}

/// Whether the script's process group has no process left.
#[cfg(unix)]
fn group_gone(pgid: libc::pid_t) -> bool {
    // SAFETY: as in `signal_group`; signal 0 only checks that the group exists.
    let ret = unsafe { libc::kill(-pgid, 0) };
    ret != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

/// Stop a script and every process in its process group: SIGTERM, up to `grace` for the
/// group to exit, then SIGKILL. A zero `grace` sends SIGKILL at once. The direct child is
/// reaped while waiting, since its zombie would keep the group alive. Also works on a child
/// already reaped, for the processes it left behind. Returns the child's exit status, or
/// `None` when it can't be read. Never panics; signal errors are logged.
///
/// Callers pass [`KILL_GRACE`]; tests may pass a shorter grace.
#[cfg(unix)]
fn stop_script(child: &mut Child, grace: Duration) -> Option<ExitStatus> {
    let pid = child.id();
    let Some(pgid) = libc::pid_t::try_from(pid).ok().filter(|&p| p > 1) else {
        tracing::warn!("script: pid {pid} is invalid, refusing to signal its process group");
        let _ = child.kill();
        return child.wait().ok();
    };
    if !grace.is_zero() {
        signal_group(pgid, libc::SIGTERM);
        let deadline = Instant::now() + grace;
        loop {
            // Reap the leader once it exits; an error here is caught by the `wait` below.
            let _ = child.try_wait();
            if group_gone(pgid) {
                return wait_logged(child);
            }
            if Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        tracing::warn!(
            "script: process group {pgid} still running {}ms after SIGTERM, sending SIGKILL",
            grace.as_millis()
        );
    }
    signal_group(pgid, libc::SIGKILL);
    // The leader is in the group, so this is only a fallback should it have left it.
    let _ = child.kill();
    wait_logged(child)
}

/// Stop a script where there are no process groups: kill the child at once. Processes it
/// started are not reached.
#[cfg(not(unix))]
fn stop_script(child: &mut Child, _grace: Duration) -> Option<ExitStatus> {
    let _ = child.kill();
    wait_logged(child)
}

/// Wait for the stopped child, logging a failure.
fn wait_logged(child: &mut Child) -> Option<ExitStatus> {
    child
        .wait()
        .map_err(|e| tracing::warn!("script: failed to wait for the stopped script: {e}"))
        .ok()
}

/// Run the script once. Its output goes to `live` as it is read, and so do the events
/// `follower` reads from its events file; `reporter` writes the live state to the step row
/// while the script runs, and `watch` stops it on a run cancel. `event_command` is the
/// host's event command, given to the script in `RUNKON_EVENT`. Leaves `step_results` alone.
#[allow(clippy::too_many_arguments)]
fn run_script_once(
    node: &ScriptNode,
    script_cmd: &str,
    env_vars: &std::collections::HashMap<String, String>,
    working_dir: &str,
    live: &Arc<LiveOutput>,
    reporter: &mut LiveReporter<'_>,
    watch: &mut CancelWatch<'_>,
    mut follower: Option<&mut EventsFollower>,
    event_command: Option<&std::path::Path>,
) -> ScriptAttempt {
    let mut cmd = std::process::Command::new("sh");
    cmd.arg("-c").arg(script_cmd);
    cmd.current_dir(working_dir);
    for (k, v) in env_vars {
        cmd.env(k, v);
    }
    // The events channel is set last, so nothing a step sets can redirect it. Without a
    // channel, a value the engine's own process inherited is not passed on.
    match follower.as_deref() {
        Some(f) => {
            for (k, v) in f.channel_vars() {
                cmd.env(k, v);
            }
        }
        None => {
            for k in EVENTS_CHANNEL_VARS {
                cmd.env_remove(k);
            }
        }
    }
    // The event command too, whether or not there is a channel: without one, the command
    // does nothing. Without a command, neither an inherited value nor one a step set is
    // passed on.
    match event_command {
        Some(path) => {
            cmd.env(runkon_events::EVENT_COMMAND_VAR, path);
        }
        None => {
            cmd.env_remove(runkon_events::EVENT_COMMAND_VAR);
        }
    }
    // The host's stdin may carry a protocol stream; a step must never read it.
    cmd.stdin(std::process::Stdio::null());
    cmd.stdout(std::process::Stdio::piped());
    cmd.stderr(std::process::Stdio::piped());
    // Its own process group, so a cancel or a timeout can stop everything it started.
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            #[cfg_attr(not(unix), allow(unused_mut))]
            let mut err_msg = format!("Script '{}' failed to execute: {e}", node.name);
            // The whole environment (or the arguments) is over the kernel's total limit:
            // say which variables are largest, never their values.
            #[cfg(unix)]
            {
                if e.raw_os_error() == Some(libc::E2BIG) {
                    err_msg.push_str(&format!(
                        "; the environment is too large to start the script. Largest variables: {}",
                        super::script_env::largest_vars_summary(env_vars, 5)
                    ));
                }
            }
            return ScriptAttempt::failed(err_msg);
        }
    };

    let stdout_handle = match child.stdout.take() {
        Some(p) => spawn_reader_thread(p, StreamKind::Stdout, STDOUT_CAPTURE_CAP, Arc::clone(live)),
        None => {
            stop_script(&mut child, Duration::ZERO);
            return ScriptAttempt::failed(format!(
                "script '{}': stdout pipe unavailable after spawn",
                node.name
            ));
        }
    };
    let stderr_handle = match child.stderr.take() {
        Some(p) => spawn_reader_thread(p, StreamKind::Stderr, STDERR_CAPTURE_CAP, Arc::clone(live)),
        None => {
            stop_script(&mut child, Duration::ZERO);
            let _ = join_pipe(stdout_handle, false, false);
            return ScriptAttempt::failed(format!(
                "script '{}': stderr pipe unavailable after spawn",
                node.name
            ));
        }
    };

    let start = Instant::now();
    let deadline = node
        .timeout
        // A timeout too large to add to the clock is no deadline.
        .and_then(|secs| {
            start
                .checked_add(Duration::from_secs(secs))
                .map(|deadline| (secs, deadline))
        });

    // Poll the child instead of blocking in `wait`, so the live log and state can be
    // written while the script runs, at most once per `MONITOR_POLL` however much it
    // prints. A stream closing wakes the loop early.
    let mut idle_wait = Duration::from_millis(1);
    let status = loop {
        match child.try_wait() {
            Ok(Some(s)) => break s,
            Ok(None) => {}
            Err(e) => {
                stop_script(&mut child, Duration::ZERO);
                let (_, output) =
                    join_output(stdout_handle, stderr_handle, live, Some(drain_deadline()));
                return ScriptAttempt::Failed {
                    error: format!("Script '{}' wait failed: {e}", node.name),
                    output: Some(output),
                };
            }
        }
        if let Some(reason) = watch.check(reporter.lease_lost) {
            return stop_for_cancel(node, &mut child, stdout_handle, stderr_handle, live, reason);
        }
        let now = Instant::now();
        let mut wait = MONITOR_POLL;
        if let Some((timeout_secs, deadline)) = deadline {
            if now >= deadline {
                tracing::info!("script '{}': timed out, stopping it", node.name);
                let output = stop_and_drain(&mut child, stdout_handle, stderr_handle, live);
                return ScriptAttempt::Failed {
                    error: format!("Script '{}' timed out after {}s", node.name, timeout_secs),
                    output: Some(output),
                };
            }
            wait = wait.min(deadline - now);
        }
        if live.streams_closed() {
            // Both pipes are at EOF, so nothing will wake the loop: only the exit is
            // left to see. Back off from a short sleep so a quick exit returns at once.
            std::thread::sleep(wait.min(idle_wait));
            idle_wait = (idle_wait * 2).min(MONITOR_POLL);
        } else {
            live.wait(wait);
        }
        live.flush_log();
        if let Some(f) = follower.as_deref_mut() {
            f.poll(live);
        }
        reporter.tick(&live.snapshot());
    };
    let duration_ms = start.elapsed().as_millis() as i64;

    // A process the script left behind may still hold its output: a cancel while waiting
    // for it stops what is left of the group.
    while !readers_done(&stdout_handle, &stderr_handle, live) {
        if let Some(reason) = watch.check(reporter.lease_lost) {
            return stop_for_cancel(node, &mut child, stdout_handle, stderr_handle, live, reason);
        }
        live.wait(MONITOR_POLL);
        live.flush_log();
        if let Some(f) = follower.as_deref_mut() {
            f.poll(live);
        }
    }
    let (stdout, output) = join_output(stdout_handle, stderr_handle, live, None);

    if !status.success() {
        // The reason a script fails is usually at the end of its stderr.
        let with_stderr = |head: String| {
            let captured_stderr = last_chars(output.stderr.trim(), STEP_ERROR_STDERR_CHARS);
            if captured_stderr.is_empty() {
                head
            } else {
                format!("{head}\n{captured_stderr}")
            }
        };

        // Ended by a signal a shutdown sends: what it printed doesn't count, the stop
        // marker included.
        if let Some(signal) = shutdown_signal(&status) {
            let how = match status.code() {
                Some(code) => format!("exited with code {code}"),
                None => format!("was ended by signal {signal}"),
            };
            let error = with_stderr(format!(
                "Script '{}' {how} ({})",
                node.name,
                signal_name(signal)
            ));
            tracing::info!("script '{}': {how} ({})", node.name, signal_name(signal));
            return ScriptAttempt::Signalled {
                signal,
                error,
                output: Some(output),
            };
        }

        let exit_code = status.code().unwrap_or(-1);

        // A script stops the run on purpose by ending its stderr with the stop marker.
        // The capture keeps the newest stderr bytes, so the last line is always there.
        if let Some(reason) = parse_stop_marker(&output.stderr) {
            let reason = if reason.is_empty() {
                format!("Script '{}' stopped", node.name)
            } else {
                reason
            };
            tracing::info!(
                "script '{}': stopped (exit code {}): {}",
                node.name,
                exit_code,
                reason
            );
            return ScriptAttempt::Stopped { reason, output };
        }

        let error = with_stderr(format!(
            "Script '{}' exited with code {}",
            node.name, exit_code
        ));
        return ScriptAttempt::Failed {
            error,
            output: Some(output),
        };
    }

    tracing::info!(
        "script '{}': completed successfully in {}ms",
        node.name,
        duration_ms
    );

    // Parse FLOW_OUTPUT once; keep the full struct so we can persist its
    // JSON shape (including any `extras` fields) as structured_output for
    // downstream variable injection — see prompt_builder::build_variable_map.
    let (markers, context, structured_output) = match crate::helpers::parse_flow_output(&stdout) {
        Some(out) => {
            let json = serde_json::to_string(&out)
                .map_err(|e| {
                    tracing::warn!(
                        step = %node.name,
                        error = %e,
                        "script: failed to re-serialize FlowOutput as structured_output \
                         — downstream `{{name}}` variable injection from this step's \
                         extras will be unavailable",
                    );
                })
                .ok();
            (out.markers, out.context, json)
        }
        None => {
            // An output block that didn't parse must fail the step: recording
            // `markers: []` would silently turn every downstream `if` false.
            if let Some(marker) = crate::helpers::find_output_block_marker(&stdout) {
                let detail = match marker {
                    "<<<FLOW_OUTPUT>>>" => "a <<<FLOW_OUTPUT>>> block that could not be \
                         parsed (invalid JSON or missing <<<END_FLOW_OUTPUT>>>)"
                        .to_string(),
                    other => format!(
                        "an unrecognised {other} block; expected <<<FLOW_OUTPUT>>> … \
                         <<<END_FLOW_OUTPUT>>>"
                    ),
                };
                // Log the whole stdout: the bad block is what to look at.
                let output = CapturedOutput {
                    stray_stdout: stdout,
                    ..output
                };
                return ScriptAttempt::Failed {
                    error: format!("Script '{}' ({}) printed {detail}", node.name, node.run),
                    output: Some(output),
                };
            }
            let ctx: String = stdout.chars().take(2000).collect();
            (vec![], ctx, None)
        }
    };

    ScriptAttempt::Succeeded {
        markers,
        context,
        structured_output,
        duration_ms,
        output,
    }
}

/// When the output of a script just stopped is no longer waited for.
fn drain_deadline() -> Instant {
    Instant::now() + KILL_DRAIN
}

/// Stop a script with the usual grace and collect what it printed. A timeout and a run
/// cancel both end a script this way, so they keep one kill and drain policy.
fn stop_and_drain(
    child: &mut Child,
    stdout_handle: PipeReader,
    stderr_handle: PipeReader,
    live: &LiveOutput,
) -> CapturedOutput {
    stop_script(child, KILL_GRACE);
    let (_, output) = join_output(stdout_handle, stderr_handle, live, Some(drain_deadline()));
    output
}

/// Stop a script the run cancel ended, keeping what it printed.
fn stop_for_cancel(
    node: &ScriptNode,
    child: &mut Child,
    stdout_handle: PipeReader,
    stderr_handle: PipeReader,
    live: &LiveOutput,
    reason: CancellationReason,
) -> ScriptAttempt {
    tracing::info!(
        "script '{}': run cancelled ({reason:?}), stopping the script",
        node.name
    );
    let output = stop_and_drain(child, stdout_handle, stderr_handle, live);
    ScriptAttempt::Cancelled {
        reason,
        result_text: format!("Script '{}' was stopped by the run cancel", node.name),
        output: Some(output),
    }
}

/// The command a script step runs, and the file it names with its layer.
///
/// A templated `run` keeps `script_cmd` and records no file. Otherwise
/// [`crate::dsl::resolve_run`], over the worktree, repo and fallback layers, decides what
/// `run` is, as validation does. A shell command keeps `script_cmd` and records nothing.
/// The file at `run` in the worktree also keeps `script_cmd`; any other file runs its
/// shell-quoted canonical path. A missing script, two matches in one folder, or a
/// candidate that can't be validated (unresolvable, or escaping its root) is an `Err`,
/// never a silent fallback.
fn layered_script_cmd(
    state: &ExecutionState,
    node: &ScriptNode,
    script_cmd: String,
) -> Result<(String, Option<ScriptSource>), String> {
    let ctx = &state.run_ctx;
    if node.run.contains("{{") {
        return Ok((script_cmd, None));
    }
    let working_dir = ctx.working_dir();
    let layers = crate::dsl::script_search_layers(
        working_dir,
        ctx.repo_path(),
        ctx.fallback_roots(),
        ctx.config_dir(),
        None,
    );
    let Some(found) =
        crate::dsl::resolve_run(&node.run, working_dir, &layers, ctx.script_extensions())
            .map_err(|e| e.to_string())?
    else {
        tracing::debug!(
            "script '{}': '{}' is left to the shell; running as written",
            node.name,
            node.run
        );
        return Ok((script_cmd, None));
    };
    // The file in the worktree at `run` runs as written, as it always has.
    let as_written = found.root == working_dir && found.candidate == working_dir.join(&node.run);
    let file = if as_written {
        &found.candidate
    } else {
        &found.path
    };
    let source = ScriptSource {
        file: file.to_string_lossy().into_owned(),
        layer: found.layer.label(),
    };
    if as_written {
        return Ok((script_cmd, Some(source)));
    }
    tracing::debug!(
        "script '{}': resolved from the {} layer: {}",
        node.name,
        found.layer,
        found.path.display()
    );
    Ok((
        crate::prompt_builder::shell_quote(&found.path.to_string_lossy()),
        Some(source),
    ))
}

pub fn execute_script(state: &mut ExecutionState, node: &ScriptNode, iteration: u32) -> Result<()> {
    let pos = state.position;
    state.position += 1;

    // Skip completed script steps on resume
    if super::skip_if_already_completed(state, &node.name, iteration, &node.name) {
        return Ok(());
    }

    // The step boundary: a script takes a place only in a pool it declares.
    crate::pools::enter_step(
        state,
        &node.name,
        crate::pools::StepPool::Declared(node.resource.as_deref()),
    )?;

    if state.exec_config.dry_run {
        let step_id = super::insert_step_record(
            state,
            &node.name,
            crate::constants::STEP_ROLE_SCRIPT,
            pos,
            iteration,
            Some(0),
        )?;
        tracing::info!("script '{}': dry-run, skipping execution", node.name);
        super::persist_completed_step(
            state,
            super::StepRef {
                id: &step_id,
                name: &node.name,
            },
            None,
            Some("dry-run: script not executed".to_string()),
            None,
            None,
            0,
            None,
            None,
        )?;
        record_step_success(
            state,
            node.name.clone(),
            crate::types::StepSuccess {
                step_name: node.name.clone(),
                result_text: Some("dry-run: script not executed".to_string()),
                iteration,
                ..crate::types::StepSuccess::default()
            },
        );
        return Ok(());
    }

    // `run_inner` rejects an invalid prefix before the run starts; this covers
    // callers that execute a script step directly. The error is about the
    // configuration, so it is never retried.
    let input_prefix = state.script_env_provider.input_env_prefix().to_string();
    if let Err(e) = crate::traits::script_env_provider::validate_input_env_prefix(&input_prefix) {
        let step_id = super::insert_step_record(
            state,
            &node.name,
            crate::constants::STEP_ROLE_SCRIPT,
            pos,
            iteration,
            Some(0),
        )?;
        let err_msg = format!("Script '{}': {e}", node.name);
        tracing::warn!("{}", err_msg);
        mark_attempt_failed(state, &step_id, &node.name, &err_msg, 0, None, None)?;
        return fail_step(state, node, err_msg, iteration, 1);
    }

    // Build variable map for substitution, shell-quoting all values to prevent
    // injection when they are interpolated into the sh -c command string.
    // `{{#if}}` sees the raw values; only rendered placeholders are quoted.
    let vars = build_variable_map(state);
    let script_cmd = crate::prompt_builder::substitute_with(
        &node.run,
        |k| vars.get(k).map(String::as_str),
        |v, out| out.push_str(&crate::prompt_builder::shell_quote(v)),
        crate::prompt_builder::Unresolved::Strip,
    );

    let (script_cmd, script_source) = match layered_script_cmd(state, node, script_cmd) {
        Ok(found) => found,
        Err(e) => {
            let step_id = super::insert_step_record(
                state,
                &node.name,
                crate::constants::STEP_ROLE_SCRIPT,
                pos,
                iteration,
                Some(0),
            )?;
            let err_msg = format!("Script '{}': {e}", node.name);
            tracing::warn!("{}", err_msg);
            mark_attempt_failed(state, &step_id, &node.name, &err_msg, 0, None, None)?;
            return fail_step(state, node, err_msg, iteration, 1);
        }
    };

    tracing::info!("script '{}': executing command", node.name);

    // Build environment variables
    let mut env_vars: std::collections::HashMap<String, String> = std::collections::HashMap::new();

    // Inject PATH, GH_TOKEN (when `as = "..."` resolves to a host-known bot),
    // and other env from the script env provider. Falls back to the
    // workflow-level default bot when the step doesn't specify one.
    {
        let effective_bot = node
            .as_identity
            .as_deref()
            .or(state.default_as_identity.as_deref());
        let provider_env = state
            .script_env_provider
            .env(state.run_ctx.as_ref(), effective_bot);
        // The engine sets the event variables itself, at spawn.
        env_vars.extend(
            provider_env
                .into_iter()
                .filter(|(k, _)| !is_engine_event_var(k)),
        );
    }

    // Inject all current workflow inputs as env vars, prefixed with the
    // provider's `input_env_prefix()` (`FLOW_` by default).
    // Validate that keys consist only of alphanumeric characters and underscores to
    // prevent malformed env var names if a key contains `=` or a null byte.
    for (k, v) in &state.inputs {
        if !k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            tracing::warn!(
                "script '{}': input key {:?} contains characters invalid in an env var name, skipping",
                node.name,
                k
            );
            continue;
        }
        let name = format!("{input_prefix}{}", k.to_uppercase());
        if SENSITIVE_ENV_VARS.contains(&name.as_str()) {
            tracing::warn!(
                "script '{}': input {:?} would set security-sensitive variable {:?} — skipping",
                node.name,
                k,
                name
            );
            continue;
        }
        if is_engine_event_var(&name) {
            tracing::warn!(
                "script '{}': input {:?} would set {:?}, which the engine sets for the \
                 step's events — skipping",
                node.name,
                k,
                name
            );
            continue;
        }
        env_vars.insert(name, v.clone());
    }

    // The run's script endings, for code that finds sibling scripts by name the way the
    // engine does. Set after the provider and the inputs, so only the step's `env` below
    // can override it.
    env_vars.insert(
        SCRIPT_EXTENSIONS_ENV.to_string(),
        state.run_ctx.script_extensions().to_string(),
    );

    // Inject explicit env vars from the workflow `env = { ... }` block.
    // Template variables (e.g. `{{prior_output}}`) are substituted using the raw
    // (non-shell-quoted) variable map because values are passed as discrete env
    // var values, not interpolated into a shell command string.
    for (k, v) in &node.env {
        if k.contains('=') || k.contains('\0') {
            tracing::warn!(
                "script '{}': env key {:?} contains '=' or null byte, skipping",
                node.name,
                k
            );
            continue;
        }
        if SENSITIVE_ENV_VARS.contains(&k.as_str()) {
            tracing::warn!(
                "script '{}': env block overrides security-sensitive variable {:?} — skipping",
                node.name,
                k
            );
            continue;
        }
        if is_engine_event_var(k) {
            tracing::warn!(
                "script '{}': env block sets {:?}, which the engine sets for the step's \
                 events — skipping",
                node.name,
                k
            );
            continue;
        }
        let resolved = crate::prompt_builder::substitute_variables(v, &vars);
        env_vars.insert(k.clone(), resolved);
    }

    // On Linux, a value too large for one environment string goes to a file, passed as
    // `NAME_FILE`. The directory lives until this function returns, so every attempt
    // sees the file and every outcome removes it. A configuration error is not retried.
    let _env_files = match super::script_env::spill_oversized(
        &node.name,
        &mut env_vars,
        super::script_env::single_string_limit(),
        SENSITIVE_ENV_VARS,
    ) {
        Ok(files) => files,
        Err(err_msg) => {
            let step_id = super::insert_step_record(
                state,
                &node.name,
                crate::constants::STEP_ROLE_SCRIPT,
                pos,
                iteration,
                Some(0),
            )?;
            tracing::warn!("{}", err_msg);
            mark_attempt_failed(state, &step_id, &node.name, &err_msg, 0, None, None)?;
            return fail_step(state, node, err_msg, iteration, 1);
        }
    };

    let working_dir = state.run_ctx.working_dir_str();

    // The private directory of the step's events files, one per attempt, removed when the
    // step ends. Without it the step runs without the channel; it never fails for it.
    let events_dir = StepEventsDir::new(&node.name);
    // The host's event command, the same on every attempt.
    let event_command = state.run_ctx.event_command();

    // One step row per attempt, as `call` records its retries. Retries are
    // immediate: `call` has no backoff either.
    let max_attempts = 1 + node.retries;
    let mut last_error = String::new();
    for attempt in 0..max_attempts {
        // A retry that is due is a step boundary for a pause: the failed attempt's row is
        // kept, and the resumed run runs the script again.
        if attempt > 0 {
            crate::pause::check_pause(state, &node.name)?;
        }
        let step_id = super::begin_retry_attempt_with_script(
            state,
            &node.name,
            crate::constants::STEP_ROLE_SCRIPT,
            pos,
            iteration,
            attempt,
            script_source.clone(),
        )?;

        let log_path = state.script_env_provider.script_log_path(
            state.run_ctx.as_ref(),
            &step_id,
            &node.name,
            iteration,
        );

        // The log path goes on the row before the script runs; the file is created on
        // the script's first output.
        let mut reporter = LiveReporter::new(
            state,
            &step_id,
            &node.name,
            log_path.as_ref().map(|p| p.to_string_lossy().into_owned()),
        );
        reporter.record_start();
        let live = Arc::new(LiveOutput::new(log_path.clone(), 2));
        let mut watch = CancelWatch::new(state);
        let mut follower = events_dir
            .as_ref()
            .and_then(|dir| EventsFollower::new(dir, &node.name, attempt));
        let mut attempt_result = run_script_once(
            node,
            &script_cmd,
            &env_vars,
            &working_dir,
            &live,
            &mut reporter,
            &mut watch,
            follower.as_mut(),
            event_command.as_deref(),
        );
        // The last events, before the final write; the file is removed here.
        if let Some(note) = follower.and_then(|f| f.finish(&live)) {
            match attempt_result.output_mut() {
                Some(output) if log_path.is_some() => output.events_note = Some(note),
                _ => tracing::warn!("script '{}': {note}", node.name),
            }
        }

        // A script a signal ended may have been stopped by a shutdown that stops the engine
        // too: wait before recording anything, so an engine stopped in that time leaves the
        // step running for a resume. A run already cancelled is recorded at once below.
        if let ScriptAttempt::Signalled { signal, .. } = &attempt_result {
            super::wait_after_signal_end(
                &state.cancellation,
                state.persistence.as_ref(),
                &state.workflow_run_id,
                &format!("script '{}'", node.name),
                *signal,
            );
        }

        // A run cancel stops a running script: the monitor kills its process group and
        // the attempt ends `Cancelled`. An attempt that ended on its own just before or
        // after the cancel is checked here. A cancelled run starts no retry and no
        // `on_fail`, and an attempt that finished after the cancel isn't recorded
        // `completed`. A deliberate stop is already final and is recorded as one.
        let attempt_result = match attempt_result {
            ScriptAttempt::Succeeded { .. }
            | ScriptAttempt::Failed { .. }
            | ScriptAttempt::Signalled { .. } => match super::run_cancel_reason(state) {
                Some(reason) => attempt_result.into_cancelled(reason),
                None => attempt_result,
            },
            other => other,
        };

        match attempt_result {
            ScriptAttempt::Succeeded {
                markers,
                context,
                structured_output,
                duration_ms,
                output,
            } => {
                let log_file =
                    finish_attempt_output(log_path.as_deref(), Some(&output), &live, reporter);
                let markers_json = crate::helpers::serialize_or_empty_array(
                    &markers,
                    &format!("script '{}'", node.name),
                );

                // The log path goes on the step row only: `StepSuccess.output_file`
                // stays `None` so `{{prior_output_file}}` is unchanged.
                super::persist_completed_step(
                    state,
                    super::StepRef {
                        id: &step_id,
                        name: &node.name,
                    },
                    None,
                    Some(format!("Script '{}' completed", node.name)),
                    Some(context.clone()),
                    Some(markers_json),
                    attempt,
                    structured_output.clone(),
                    log_file,
                )?;

                record_step_success(
                    state,
                    node.name.clone(),
                    crate::types::StepSuccess {
                        step_name: node.name.clone(),
                        result_text: Some(format!("Script '{}' completed", node.name)),
                        metadata: std::collections::HashMap::from([(
                            crate::constants::metadata_keys::DURATION_MS.to_string(),
                            duration_ms.to_string(),
                        )]),
                        markers,
                        context,
                        iteration,
                        structured_output,
                        ..crate::types::StepSuccess::default()
                    },
                );

                return Ok(());
            }
            // A signal end is recorded here after its wait, with the signal as its cause.
            failed @ (ScriptAttempt::Failed { .. } | ScriptAttempt::Signalled { .. }) => {
                let (err_msg, output, cause) = failed.into_failure();
                let log_file =
                    finish_attempt_output(log_path.as_deref(), output.as_ref(), &live, reporter);
                tracing::warn!(
                    "script '{}' (attempt {}/{}): {}",
                    node.name,
                    attempt + 1,
                    max_attempts,
                    err_msg
                );
                mark_attempt_failed(
                    state, &step_id, &node.name, &err_msg, attempt, log_file, cause,
                )?;
                last_error = err_msg;
            }
            ScriptAttempt::Stopped { reason, output } => {
                // A deliberate stop: no retry and no on_fail.
                let log_file =
                    finish_attempt_output(log_path.as_deref(), Some(&output), &live, reporter);
                let generation = state.expect_lease_generation();
                super::finish_step(
                    state,
                    super::StepRef {
                        id: &step_id,
                        name: &node.name,
                    },
                    StepUpdate::stopped(generation, reason.clone(), attempt, None)
                        .with_output_file(log_file),
                )?;
                return record_step_stopped(state, node.name.clone(), &node.name, reason);
            }
            ScriptAttempt::Cancelled {
                reason,
                result_text,
                output,
            } => {
                let log_file =
                    finish_attempt_output(log_path.as_deref(), output.as_ref(), &live, reporter);
                return super::stop_attempt_for_cancel(
                    state,
                    super::StepRef {
                        id: &step_id,
                        name: &node.name,
                    },
                    &format!("script '{}'", node.name),
                    super::CancelledAttempt {
                        result_text,
                        attempt,
                        max_attempts,
                        child_run_id: None,
                        output_file: log_file,
                    },
                    reason,
                );
            }
        }
    }

    fail_step(state, node, last_error, iteration, max_attempts)
}

/// Record a failed attempt on its step row.
fn mark_attempt_failed(
    state: &ExecutionState,
    step_id: &str,
    step_name: &str,
    err_msg: &str,
    retry_count: u32,
    output_file: Option<String>,
    cause: Option<crate::types::StepFailureCause>,
) -> Result<()> {
    let generation = state.expect_lease_generation();
    super::finish_step(
        state,
        super::StepRef {
            id: step_id,
            name: step_name,
        },
        StepUpdate::failed(generation, err_msg.to_string(), retry_count)
            .with_output_file(output_file)
            .with_failure_cause(cause),
    )
}

/// Route a step that has failed for good through its `on_fail` policy.
fn fail_step(
    state: &mut ExecutionState,
    node: &ScriptNode,
    err_msg: String,
    iteration: u32,
    attempts: u32,
) -> Result<()> {
    handle_on_fail(
        state,
        node.name.clone(),
        &node.name,
        &node.on_fail,
        err_msg,
        node.retries,
        iteration,
        attempts,
    )
}

#[cfg(test)]
mod tests {

    #[cfg(unix)]
    #[test]
    fn script_log_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a/b/step.log");
        let out = CapturedOutput {
            stderr: "boom".to_string(),
            stderr_dropped: 0,
            stray_stdout: String::new(),
            stdout_dropped: 0,
            events_note: None,
        };
        assert!(write_script_log(&path, &out).unwrap());
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&path), 0o600);
        assert_eq!(mode(path.parent().unwrap()), 0o700);
    }

    #[cfg(unix)]
    #[test]
    fn script_log_tightens_and_replaces_existing_file() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("step.log");
        std::fs::write(&path, "old content that is much longer than the new log").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let out = CapturedOutput {
            stderr: "boom".to_string(),
            stderr_dropped: 0,
            stray_stdout: String::new(),
            stdout_dropped: 0,
            events_note: None,
        };
        assert!(write_script_log(&path, &out).unwrap());
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let content = std::fs::read_to_string(&path).unwrap();
        assert!(content.contains("boom"));
        assert!(!content.contains("old content"));
    }
    use super::*;
    use crate::dsl::{InputType, ScriptNode, WorkflowNode};
    use crate::engine::ExecutionState;
    use crate::engine_error::EngineError;
    use crate::persistence_memory::InMemoryWorkflowPersistence;
    use crate::status::WorkflowStepStatus;

    use crate::test_helpers::{create_test_run, step_progress as progress};
    use crate::traits::persistence::prelude::*;
    use crate::traits::run_context::NoopRunContext;

    use std::collections::HashMap;
    use std::sync::Arc;

    fn make_persistence() -> (Arc<InMemoryWorkflowPersistence>, String) {
        let p = Arc::new(InMemoryWorkflowPersistence::new());
        let run_id = create_test_run(p.as_ref());
        (p, run_id)
    }

    /// A death by SIGTERM, SIGINT or SIGHUP, and an exit of 143, 130 or 129, are a
    /// shutdown's signal; any other exit or signal, SIGKILL included, isn't.
    #[cfg(unix)]
    #[test]
    fn shutdown_signal_reads_a_signal_death_and_the_codes_128_plus_the_signal() {
        use std::os::unix::process::ExitStatusExt;
        // Raw wait statuses: a signal death is the signal's number, an exit code sits in
        // the second byte.
        let status = ExitStatus::from_raw;
        for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
            assert_eq!(shutdown_signal(&status(signal)), Some(signal));
            assert_eq!(shutdown_signal(&status((128 + signal) << 8)), Some(signal));
        }
        for raw in [
            0,
            1 << 8,
            2 << 8,
            137 << 8,
            255 << 8,
            libc::SIGKILL,
            libc::SIGSEGV,
        ] {
            assert_eq!(shutdown_signal(&status(raw)), None, "raw status {raw}");
        }
    }

    /// A script that exits 143 with the stop marker is ended by a signal, not stopped, and
    /// its error names the signal.
    #[cfg(unix)]
    #[test]
    fn an_exit_143_with_the_stop_marker_fails_naming_the_signal() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        crate::test_helpers::set_signal_end_wait(&run_id, Duration::ZERO);
        let node = make_node("caught", "echo 'FLOW_STOP: caught' >&2; exit 143");
        let result = execute_script(&mut state, &node, 0);
        crate::test_helpers::clear_signal_end_wait(&run_id);
        assert!(result.is_err(), "the step fails: {result:?}");
        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        assert_eq!(
            steps[0].status,
            WorkflowStepStatus::Failed,
            "{:?}",
            steps[0]
        );
        let error = steps[0].step_error.as_deref().unwrap_or_default();
        assert!(
            error.starts_with("Script 'caught' exited with code 143 (SIGTERM)"),
            "{error}"
        );
    }

    fn make_state(
        persistence: Arc<impl WorkflowPersistence + 'static>,
        run_id: String,
    ) -> ExecutionState {
        let mut state = crate::test_helpers::make_test_execution_state(persistence, run_id);
        state.run_ctx = Arc::new(NoopRunContext::default().with_working_dir(std::env::temp_dir()))
            as Arc<dyn crate::traits::run_context::RunContext>;
        state
    }

    fn make_node(name: &str, run: &str) -> ScriptNode {
        ScriptNode {
            name: name.to_string(),
            run: run.to_string(),
            env: Default::default(),
            timeout: None,
            retries: 0,
            on_fail: None,
            as_identity: None,
            resource: None,
        }
    }

    fn decl(name: &str, required: bool, default: Option<&str>, ty: InputType) -> InputDecl {
        InputDecl {
            name: name.to_string(),
            required,
            default: default.map(str::to_string),
            description: None,
            input_type: ty,
        }
    }

    fn env_node(env: &[(&str, &str)]) -> ScriptNode {
        let mut node = make_node("check", "true");
        node.env = env
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        node
    }

    #[test]
    fn env_check_flags_defaulted_input_missing_from_inputs() {
        let decls = [decl(
            "auto_rereview",
            false,
            Some("true"),
            InputType::String,
        )];
        let node = env_node(&[("AUTO_REREVIEW", "{{auto_rereview}}")]);
        let found = check_script_env(&node, &decls, &HashMap::new());
        assert_eq!(found.len(), 1);
        assert_eq!(
            found[0].to_string(),
            "unresolved variable {{auto_rereview}} in env AUTO_REREVIEW of step check"
        );
    }

    #[test]
    fn env_check_allows_optional_undeclared_present_and_engine_vars() {
        let decls = [
            decl("opt", false, None, InputType::String),
            decl("d", false, Some("x"), InputType::String),
        ];
        let node = env_node(&[
            ("A", "{{opt}}"),
            ("B", "{{whatever}}"),
            ("C", "{{prior_output}}"),
            ("D", "{{d}}"),
        ]);
        let inputs = HashMap::from([("d".to_string(), String::new())]);
        assert!(check_script_env(&node, &decls, &inputs).is_empty());
    }

    #[test]
    fn env_check_flags_required_and_boolean_inputs() {
        let decls = [
            decl("req", true, None, InputType::String),
            decl("flag", false, None, InputType::Boolean),
        ];
        let node = env_node(&[("A", "{{req}}"), ("B", "{{ flag }}")]);
        let found = check_script_env(&node, &decls, &HashMap::new());
        let vars: Vec<&str> = found.iter().map(|f| f.variable.as_str()).collect();
        assert_eq!(vars, vec!["req", "flag"]);
    }

    #[test]
    fn workflow_env_check_finds_body_and_always_steps() {
        let mut def = crate::test_helpers::make_def(
            "w",
            vec![WorkflowNode::Script(env_node(&[("X", "{{x}}")]))],
        );
        def.inputs = vec![decl("x", false, Some("1"), InputType::String)];
        let mut always = env_node(&[("X", "{{x}}")]);
        always.name = "cleanup".to_string();
        def.always = vec![WorkflowNode::Script(always)];
        let found = check_workflow_script_env(&def, &HashMap::new());
        let steps: Vec<&str> = found.iter().map(|f| f.step.as_str()).collect();
        assert_eq!(steps, vec!["check", "cleanup"]);
        let supplied = HashMap::from([("x".to_string(), "1".to_string())]);
        assert!(check_workflow_script_env(&def, &supplied).is_empty());
    }

    /// When the script emits a valid FLOW_OUTPUT block, markers and context
    /// must be extracted and stored on the step record.
    #[test]
    fn flow_output_markers_propagate_to_step_record() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        // Use printf to avoid shell newline differences across platforms.
        let script = concat!(
            "printf '<<<FLOW_OUTPUT>>>\\n",
            r#"{"markers":["test_passed"],"context":"step ctx"}"#,
            "\\n<<<END_FLOW_OUTPUT>>>\\n'"
        );
        let node = make_node("check", script);
        execute_script(&mut state, &node, 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
        let markers: Vec<String> = step
            .markers_out
            .as_deref()
            .and_then(|m| serde_json::from_str(m).ok())
            .unwrap_or_default();
        assert_eq!(markers, vec!["test_passed"]);
        assert_eq!(step.context_out.as_deref(), Some("step ctx"));
    }

    /// `{{#if}}` sees the raw value while a rendered `{{var}}` is shell-quoted.
    #[test]
    fn script_if_branch_and_quoted_value() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        state
            .inputs
            .insert("greeting".to_string(), "it's a $HOME `x`".to_string());
        state.inputs.insert("empty".to_string(), String::new());
        let node = make_node(
            "quote",
            "printf '%s|' {{#if greeting}}{{greeting}}{{else}}none{{/if}} {{#if empty}}E{{else}}empty-branch{{/if}}",
        );
        execute_script(&mut state, &node, 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Completed);
        let ctx = steps[0].context_out.as_deref().unwrap_or("");
        assert!(
            ctx.contains("it's a $HOME `x`|empty-branch|"),
            "value must arrive as one literal argument, correct branches taken: {ctx:?}"
        );
    }

    /// When the script produces no FLOW_OUTPUT block, context falls back to
    /// raw stdout truncated to 2000 characters.
    #[test]
    fn falls_back_to_raw_stdout_when_no_flow_output_block() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let node = make_node("info", "echo 'plain output'");
        execute_script(&mut state, &node, 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
        let ctx = step.context_out.as_deref().unwrap_or("");
        assert!(
            ctx.contains("plain output"),
            "context should contain stdout: {ctx:?}"
        );
        let markers: Vec<String> = step
            .markers_out
            .as_deref()
            .and_then(|m| serde_json::from_str(m).ok())
            .unwrap_or_default();
        assert!(markers.is_empty(), "no markers expected for plain stdout");
    }

    /// A step reads nothing from the host's stdin, which keeps its pending data.
    #[test]
    fn script_step_does_not_read_host_stdin() {
        use runkon_test_support::*;

        if !is_stdin_probe_child() {
            run_in_child_with_piped_stdin(
                "executors::script::tests::script_step_does_not_read_host_stdin",
            );
            return;
        }

        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let node = make_node("probe", "printf '[%s]' \"$(cat)\"");
        execute_script(&mut state, &node, 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Completed);
        assert_eq!(steps[0].context_out.as_deref().unwrap_or("").trim(), "[]");

        assert_stdin_untouched_and_report();
    }

    /// A script that prints an unrecognised output block (e.g. from an older
    /// protocol) must fail the step instead of silently recording `markers: []`.
    #[test]
    fn unrecognised_output_block_fails_step() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let script = concat!(
            "printf '<<<LEGACY_OUTPUT>>>\\n",
            r#"{"markers":["has_code_changes"],"context":"Found 6 code files"}"#,
            "\\n<<<END_LEGACY_OUTPUT>>>\\n'"
        );
        let node = make_node("detect-file-types", script);
        let result = execute_script(&mut state, &node, 0);
        assert!(
            result.is_err(),
            "expected failure for unrecognised output block"
        );

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Failed);
        let err_text = step.result_text.as_deref().unwrap_or("");
        assert!(
            err_text.contains("detect-file-types") && err_text.contains("LEGACY_OUTPUT"),
            "error should name the step and the marker found: {err_text}"
        );
    }

    /// A `<<<FLOW_OUTPUT>>>` block with invalid JSON must fail the step.
    #[test]
    fn malformed_flow_output_block_fails_step() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let script =
            "printf '<<<FLOW_OUTPUT>>>\\n{\"markers\": [oops]}\\n<<<END_FLOW_OUTPUT>>>\\n'";
        let node = make_node("broken", script);
        let result = execute_script(&mut state, &node, 0);
        assert!(result.is_err(), "expected failure for unparseable block");

        let steps = persistence.get_steps(&run_id).unwrap();
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Failed);
        let err_text = step.result_text.as_deref().unwrap_or("");
        assert!(
            err_text.contains("could not be parsed"),
            "error should say the block could not be parsed: {err_text}"
        );
    }

    /// A one-line `<<<FLOW_OUTPUT>>> {…}` with no end marker must fail the step
    /// instead of completing with `markers: []` (#89).
    #[test]
    fn one_line_flow_output_without_end_marker_fails_step() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let script = "echo '<<<FLOW_OUTPUT>>> {\"markers\": [\"pushed_new_commits\"]}'";
        let node = make_node("push", script);
        let result = execute_script(&mut state, &node, 0);
        assert!(result.is_err(), "expected failure for one-line block");

        let steps = persistence.get_steps(&run_id).unwrap();
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Failed);
        let err_text = step.result_text.as_deref().unwrap_or("");
        assert!(
            err_text.contains("could not be parsed")
                && err_text.contains("missing <<<END_FLOW_OUTPUT>>>"),
            "error should point at the missing end marker: {err_text}"
        );
    }

    /// `on_fail = continue` still applies to an unparseable output block.
    #[test]
    fn unrecognised_output_block_respects_on_fail_continue() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let mut node = make_node(
            "lenient",
            "printf '<<<LEGACY_OUTPUT>>>\\n{}\\n<<<END_LEGACY_OUTPUT>>>\\n'",
        );
        node.on_fail = Some(crate::dsl::OnFail::Continue);
        execute_script(&mut state, &node, 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        assert_eq!(
            state.step_results["lenient"].status,
            WorkflowStepStatus::Skipped
        );
    }

    /// When state.inputs contains a key with invalid env-var characters (e.g. `=`),
    /// that key must be silently dropped while a valid key is still injected.
    #[test]
    fn invalid_env_var_key_is_dropped_valid_key_is_injected() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());

        // One valid key and one invalid key (contains `=`).
        state
            .inputs
            .insert("VALID_KEY".to_string(), "hello".to_string());
        state
            .inputs
            .insert("INVALID=KEY".to_string(), "world".to_string());

        // The script prints the value of the env var for the valid key and exits 0.
        let node = make_node("env_test", "echo $FLOW_VALID_KEY");
        execute_script(&mut state, &node, 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
        let ctx = step.context_out.as_deref().unwrap_or("");
        assert!(
            ctx.contains("hello"),
            "valid key should be injected as FLOW_VALID_KEY; context: {ctx:?}"
        );
    }

    /// A provider that only overrides the input env-var prefix.
    struct PrefixProvider(&'static str);

    impl crate::traits::script_env_provider::ScriptEnvProvider for PrefixProvider {
        fn env(
            &self,
            _ctx: &dyn crate::traits::run_context::RunContext,
            _as_identity: Option<&str>,
        ) -> HashMap<String, String> {
            HashMap::new()
        }

        fn input_env_prefix(&self) -> &str {
            self.0
        }
    }

    /// Run `script` with one input, `rk_env_probe = "T-1"`, and return the step's context.
    ///
    /// The key is one no host sets: script steps inherit the parent environment,
    /// and a test run inside a conductor workflow already has `CONDUCTOR_RK_ENV_PROBE`.
    fn run_with_ticket_input(state: &mut ExecutionState, run_id: &str, script: &str) -> String {
        state
            .inputs
            .insert("rk_env_probe".to_string(), "T-1".to_string());
        execute_script(state, &make_node("env_prefix", script), 0).unwrap();
        let steps = state.persistence.get_steps(run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Completed);
        steps[0].context_out.clone().unwrap_or_default()
    }

    const PRINT_BOTH_PREFIXES: &str =
        "echo \"flow=${FLOW_RK_ENV_PROBE:-unset} conductor=${CONDUCTOR_RK_ENV_PROBE:-unset}\"";

    /// With the default provider, inputs use the neutral `FLOW_` prefix only.
    #[test]
    fn inputs_use_flow_prefix_by_default() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(persistence, run_id.clone());
        let ctx = run_with_ticket_input(&mut state, &run_id, PRINT_BOTH_PREFIXES);
        assert!(ctx.contains("flow=T-1 conductor=unset"), "context: {ctx:?}");
    }

    /// A provider can override the prefix, e.g. conductor keeping `CONDUCTOR_`.
    #[test]
    fn provider_overrides_input_env_prefix() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(persistence, run_id.clone());
        state.script_env_provider = Arc::new(PrefixProvider("CONDUCTOR_"));
        let ctx = run_with_ticket_input(&mut state, &run_id, PRINT_BOTH_PREFIXES);
        assert!(ctx.contains("flow=unset conductor=T-1"), "context: {ctx:?}");
    }

    /// An invalid prefix fails the step without running the script, rather than
    /// injecting a variable the host didn't intend (`PATH=` + `RK_ENV_PROBE`).
    #[test]
    fn invalid_prefix_fails_the_step_without_running_it() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(persistence, run_id.clone());
        state.script_env_provider = Arc::new(PrefixProvider("PATH="));
        state
            .inputs
            .insert("rk_env_probe".to_string(), "T-1".to_string());
        // With fail_fast (the default) the failed step also fails the call.
        let res = execute_script(&mut state, &make_node("env_prefix", "echo ran"), 0);
        assert!(res.is_err(), "fail_fast should surface the step failure");
        let steps = state.persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        let result = steps[0].result_text.as_deref().unwrap_or("");
        assert!(
            result.contains("invalid script input env prefix"),
            "result: {result:?}"
        );
        assert!(
            !result.contains("ran"),
            "script must not run; result: {result:?}"
        );
    }

    /// With an empty prefix, an input must not be able to replace a
    /// security-sensitive variable such as `PATH`.
    #[test]
    fn empty_prefix_cannot_override_sensitive_vars() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(persistence, run_id.clone());
        state.script_env_provider = Arc::new(PrefixProvider(""));
        state
            .inputs
            .insert("path".to_string(), "/nonexistent".to_string());
        let ctx = run_with_ticket_input(
            &mut state,
            &run_id,
            "echo \"probe=$RK_ENV_PROBE path=$PATH\"",
        );
        assert!(ctx.contains("probe=T-1"), "context: {ctx:?}");
        assert!(!ctx.contains("path=/nonexistent"), "context: {ctx:?}");
    }

    /// env block vars from node.env are passed to the subprocess.
    #[test]
    fn node_env_vars_are_injected_into_subprocess() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());

        let mut env = HashMap::new();
        env.insert("MY_TEST_VAR".to_string(), "expected_value".to_string());
        let node = ScriptNode {
            name: "env-inject".to_string(),
            run: "echo $MY_TEST_VAR".to_string(),
            env,
            timeout: None,
            retries: 0,
            on_fail: None,
            as_identity: None,
            resource: None,
        };
        execute_script(&mut state, &node, 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
        let ctx = step.context_out.as_deref().unwrap_or("");
        assert!(
            ctx.contains("expected_value"),
            "MY_TEST_VAR should be injected from node.env; context: {ctx:?}"
        );
    }

    /// Template variables in node.env values are substituted from workflow state.
    #[test]
    fn node_env_vars_support_template_substitution() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        // prior_context comes from state.contexts.last().context in build_variable_map
        state.contexts.push(crate::types::ContextEntry {
            step: "prev-step".to_string(),
            iteration: 0,
            context: "substituted".to_string(),
            markers: vec![],
            structured_output: None,
            output_file: None,
        });

        let mut env = HashMap::new();
        env.insert("TEMPLATED_VAR".to_string(), "{{prior_context}}".to_string());
        let node = ScriptNode {
            name: "env-template".to_string(),
            run: "echo $TEMPLATED_VAR".to_string(),
            env,
            timeout: None,
            retries: 0,
            on_fail: None,
            as_identity: None,
            resource: None,
        };
        execute_script(&mut state, &node, 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
        let ctx = step.context_out.as_deref().unwrap_or("");
        assert!(
            ctx.contains("substituted"),
            "template in env value should be substituted; context: {ctx:?}"
        );
    }

    /// Security-sensitive env vars in node.env are skipped, not injected.
    #[test]
    fn sensitive_env_vars_are_blocked() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());

        let mut env = HashMap::new();
        env.insert("LD_PRELOAD".to_string(), "/malicious/lib.so".to_string());
        env.insert(
            "DYLD_LIBRARY_PATH".to_string(),
            "/malicious/lib".to_string(),
        );
        env.insert("SAFE_VAR".to_string(), "allowed_value".to_string());
        let node = ScriptNode {
            name: "sensitive-test".to_string(),
            run: "echo SAFE_VAR=[$SAFE_VAR] LD_PRELOAD=[$LD_PRELOAD] DYLD_LIBRARY_PATH=[$DYLD_LIBRARY_PATH]".to_string(),
            env,
            timeout: None,
            retries: 0,
            on_fail: None,
            as_identity: None,
            resource: None,
        };
        execute_script(&mut state, &node, 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
        let ctx = step.context_out.as_deref().unwrap_or("");
        assert!(
            ctx.contains("SAFE_VAR=[allowed_value]"),
            "SAFE_VAR should be injected; context: {ctx:?}"
        );
        assert!(
            !ctx.contains("/malicious/lib.so"),
            "LD_PRELOAD should be blocked; context: {ctx:?}"
        );
        assert!(
            !ctx.contains("/malicious/lib"),
            "DYLD_LIBRARY_PATH should be blocked; context: {ctx:?}"
        );
    }

    /// A script that exceeds its timeout is killed and the step is marked Failed.
    #[test]
    fn script_timeout_kills_long_running_process() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let node = ScriptNode {
            name: "sleepy".to_string(),
            run: "sleep 5".to_string(),
            env: Default::default(),
            timeout: Some(1), // 1 second timeout
            retries: 0,
            on_fail: None,
            as_identity: None,
            resource: None,
        };
        let result = execute_script(&mut state, &node, 0);
        // on_fail is None, so failure should return Err.
        assert!(result.is_err(), "expected timeout error");

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Failed);
        let err_text = step.result_text.as_deref().unwrap_or("");
        assert!(
            err_text.contains("timed out"),
            "error should mention timeout: {err_text}"
        );
    }

    /// A script that writes more than the OS pipe buffer to stdout must not deadlock.
    /// This is a regression test for the pipe-deadlock fix (reader threads spawned
    /// before wait()).
    #[test]
    fn pipe_deadlock_regression_large_stdout() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        // Output 128KB of 'x' to stdout — well above the typical 64KB pipe buffer.
        let node = ScriptNode {
            name: "bigout".to_string(),
            run: "python3 -c \"import sys; sys.stdout.write('x' * 131072)\"".to_string(),
            env: Default::default(),
            timeout: None,
            retries: 0,
            on_fail: None,
            as_identity: None,
            resource: None,
        };
        execute_script(&mut state, &node, 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
    }

    /// Non-UTF-8 stdout is handled gracefully: the step still completes and the
    /// invalid bytes are dropped with a logged warning.
    #[test]
    fn non_utf8_stdout_is_handled_gracefully() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let node = ScriptNode {
            name: "binary".to_string(),
            run: "python3 -c \"import sys; sys.stdout.buffer.write(bytes([0x80,0x81,0x82]))\""
                .to_string(),
            env: Default::default(),
            timeout: None,
            retries: 0,
            on_fail: None,
            as_identity: None,
            resource: None,
        };
        execute_script(&mut state, &node, 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
    }

    /// A non-success exit code with stderr output must capture stderr in the step error.
    #[test]
    fn non_success_exit_with_stderr_capture() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let node = ScriptNode {
            name: "fails-with-stderr".to_string(),
            run: "echo 'error details' >&2 && exit 1".to_string(),
            env: Default::default(),
            timeout: None,
            retries: 0,
            on_fail: None,
            as_identity: None,
            resource: None,
        };
        let result = execute_script(&mut state, &node, 0);
        assert!(result.is_err(), "expected failure for non-zero exit");

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Failed);
        let err_text = step.result_text.as_deref().unwrap_or("");
        assert!(
            err_text.contains("error details"),
            "stderr should be captured in error message: {err_text}"
        );
    }

    /// Non-UTF-8 stderr on a failed script must not panic; the step is marked Failed.
    #[test]
    fn non_utf8_stderr_is_handled_gracefully() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let node = ScriptNode {
            name: "bad-stderr".to_string(),
            run: "python3 -c \"import sys; sys.stderr.buffer.write(bytes([0x80,0x81,0x82])); sys.exit(1)\"".to_string(),
            env: Default::default(),
            timeout: None,
            retries: 0,
            on_fail: None,
            as_identity: None,
            resource: None,
        };
        let result = execute_script(&mut state, &node, 0);
        assert!(result.is_err(), "expected failure for non-zero exit");

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Failed);
    }

    /// A unique marker path so retry tests can tell the first run from the next.
    fn marker_path(tag: &str) -> String {
        std::env::temp_dir()
            .join(format!(
                "runkon-script-retry-{tag}-{}-{:?}",
                std::process::id(),
                std::thread::current().id()
            ))
            .to_string_lossy()
            .replace(['(', ')'], "")
    }

    /// Steps ordered by attempt; the in-memory store only sorts by position, which
    /// is shared by every attempt of a step.
    fn attempts(
        persistence: &Arc<InMemoryWorkflowPersistence>,
        run_id: &str,
    ) -> Vec<crate::types::WorkflowRunStep> {
        let mut steps = persistence.get_steps(run_id).unwrap();
        steps.sort_by_key(|s| s.retry_count);
        steps
    }

    /// Fails on the first run (creating the marker) and succeeds on the second.
    fn fail_once_script(marker: &str, fail_cmd: &str) -> String {
        format!("if [ -f '{marker}' ]; then echo ok; else touch '{marker}'; {fail_cmd}; fi")
    }

    #[test]
    fn retries_then_succeeds() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let marker = marker_path("succeeds");
        let _ = std::fs::remove_file(&marker);
        let mut node = make_node("flaky", &fail_once_script(&marker, "exit 1"));
        node.retries = 1;

        execute_script(&mut state, &node, 0).unwrap();
        let _ = std::fs::remove_file(&marker);

        let steps = attempts(&persistence, &run_id);
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        assert_eq!(steps[0].retry_count, 0);
        assert_eq!(steps[1].status, WorkflowStepStatus::Completed);
        assert_eq!(steps[1].retry_count, 1);
        assert_eq!(
            state.step_results["flaky"].status,
            WorkflowStepStatus::Completed
        );
    }

    #[test]
    fn unparseable_output_is_retried() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let marker = marker_path("unparseable");
        let _ = std::fs::remove_file(&marker);
        let bad = "echo '<<<FLOW_OUTPUT>>> not json <<<END_FLOW_OUTPUT>>>'";
        let mut node = make_node("bad_output_once", &fail_once_script(&marker, bad));
        node.retries = 1;

        execute_script(&mut state, &node, 0).unwrap();
        let _ = std::fs::remove_file(&marker);

        let steps = attempts(&persistence, &run_id);
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        assert!(steps[0]
            .result_text
            .as_deref()
            .unwrap_or("")
            .contains("could not be parsed"));
        assert_eq!(steps[1].status, WorkflowStepStatus::Completed);
    }

    #[test]
    fn timeout_is_retried() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let marker = marker_path("timeout");
        let _ = std::fs::remove_file(&marker);
        let mut node = make_node("slow_once", &fail_once_script(&marker, "sleep 5"));
        node.timeout = Some(1);
        node.retries = 1;

        execute_script(&mut state, &node, 0).unwrap();
        let _ = std::fs::remove_file(&marker);

        let steps = attempts(&persistence, &run_id);
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        assert!(steps[0]
            .result_text
            .as_deref()
            .unwrap_or("")
            .contains("timed out"));
        assert_eq!(steps[1].status, WorkflowStepStatus::Completed);
    }

    #[test]
    fn on_fail_continue_after_retries_skips() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let mut node = make_node("always_bad", "exit 1");
        node.retries = 1;
        node.on_fail = Some(crate::dsl::OnFail::Continue);

        execute_script(&mut state, &node, 0).unwrap();

        let steps = attempts(&persistence, &run_id);
        assert_eq!(steps.len(), 2);
        assert!(steps.iter().all(|s| s.status == WorkflowStepStatus::Failed));
        assert_eq!(
            state.step_results["always_bad"].status,
            WorkflowStepStatus::Skipped
        );
    }

    #[test]
    fn exhausted_retries_run_the_on_fail_agent_once() {
        use crate::traits::action_executor::{
            ActionExecutor, ActionOutput, ActionParams, ActionRegistry, StepInfo,
        };
        use std::sync::Mutex;

        struct Recorder(Arc<Mutex<Vec<HashMap<String, String>>>>);
        impl ActionExecutor for Recorder {
            fn name(&self) -> &str {
                "fixer"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &StepInfo,
                params: &ActionParams,
            ) -> std::result::Result<ActionOutput, crate::engine_error::EngineError> {
                self.0.lock().unwrap().push((*params.inputs).clone());
                Ok(ActionOutput::default())
            }
        }

        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut named: HashMap<String, Box<dyn ActionExecutor>> = HashMap::new();
        named.insert(
            "fixer".to_string(),
            Box::new(Recorder(Arc::clone(&calls))) as Box<dyn ActionExecutor>,
        );

        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        state.action_registry = Arc::new(ActionRegistry::new(named, None));
        let mut node = make_node("doomed", "exit 3");
        node.retries = 2;
        node.on_fail = Some(crate::dsl::OnFail::Agent(crate::dsl::AgentRef::Name(
            "fixer".to_string(),
        )));

        // fail_fast is on, so the exhausted step still fails the call.
        assert!(execute_script(&mut state, &node, 0).is_err());

        let steps = attempts(&persistence, &run_id);
        let script_rows: Vec<_> = steps.iter().filter(|s| s.role == "script").collect();
        assert_eq!(script_rows.len(), 3);
        assert!(script_rows
            .iter()
            .all(|s| s.status == WorkflowStepStatus::Failed));
        let counts: Vec<i64> = script_rows.iter().map(|s| s.retry_count).collect();
        assert_eq!(counts, vec![0, 1, 2]);

        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "on_fail agent should run exactly once");
        assert_eq!(calls[0]["failed_step"], "doomed");
        assert!(calls[0]["failure_reason"].contains("exited with code 3"));
        assert_eq!(calls[0]["retry_count"], "2");
    }

    /// Returns `<dir>/<step_name>-<iteration>-<step_id>.log` for every attempt.
    struct LogPathProvider(std::path::PathBuf);

    impl crate::traits::script_env_provider::ScriptEnvProvider for LogPathProvider {
        fn env(
            &self,
            _ctx: &dyn crate::traits::run_context::RunContext,
            _as_identity: Option<&str>,
        ) -> HashMap<String, String> {
            HashMap::new()
        }

        fn script_log_path(
            &self,
            _ctx: &dyn crate::traits::run_context::RunContext,
            step_id: &str,
            step_name: &str,
            iteration: u32,
        ) -> Option<std::path::PathBuf> {
            Some(
                self.0
                    .join(format!("{step_name}-{iteration}-{step_id}.log")),
            )
        }
    }

    fn state_with_log_dir(
        dir: &tempfile::TempDir,
    ) -> (Arc<InMemoryWorkflowPersistence>, String, ExecutionState) {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        state.script_env_provider = Arc::new(LogPathProvider(dir.path().to_path_buf()));
        (persistence, run_id, state)
    }

    thread_local! {
        /// Overrides [`progress_interval`] on the test's thread.
        pub(super) static TEST_PROGRESS_INTERVAL: std::cell::Cell<Option<Duration>> =
            const { std::cell::Cell::new(None) };
    }

    /// A state over a [`CountingPersistence`] with a log directory and an event sink.
    fn counting_state(
        dir: &tempfile::TempDir,
    ) -> (
        Arc<crate::test_helpers::CountingPersistence>,
        String,
        ExecutionState,
        Arc<crate::test_helpers::VecSink>,
    ) {
        let cp = Arc::new(crate::test_helpers::CountingPersistence::new());
        let run_id = create_test_run(cp.as_ref());
        let mut state = make_state(Arc::clone(&cp), run_id.clone());
        state.script_env_provider = Arc::new(LogPathProvider(dir.path().to_path_buf()));
        let sink = crate::test_helpers::VecSink::new();
        state.event_sinks = Arc::from(vec![Arc::clone(&sink) as Arc<dyn crate::events::EventSink>]);
        (cp, run_id, state, sink)
    }

    /// Calls `check` on another thread every 20 ms until it returns true or the poller is
    /// stopped; `stop` reports whether `check` ever returned true.
    struct Poller {
        stop: Arc<std::sync::atomic::AtomicBool>,
        handle: std::thread::JoinHandle<bool>,
    }

    impl Poller {
        fn spawn(mut check: impl FnMut() -> bool + Send + 'static) -> Self {
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let stopped = Arc::clone(&stop);
            let handle = std::thread::spawn(move || loop {
                if check() {
                    return true;
                }
                if stopped.load(std::sync::atomic::Ordering::Relaxed) {
                    return false;
                }
                std::thread::sleep(Duration::from_millis(20));
            });
            Self { stop, handle }
        }

        fn stop(self) -> bool {
            self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
            self.handle.join().unwrap()
        }
    }

    /// The text of every file in `dir`, joined.
    fn logs_in(dir: &Path) -> String {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return String::new();
        };
        entries
            .filter_map(|e| e.ok())
            .filter_map(|e| std::fs::read(e.path()).ok())
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect()
    }

    fn progress_events(sink: &crate::test_helpers::VecSink) -> Vec<crate::types::StepProgress> {
        sink.collected()
            .into_iter()
            .filter_map(|e| match e.event {
                crate::events::EngineEvent::StepProgress { progress, .. } => Some(progress),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_timeout_too_large_for_the_clock_is_no_deadline() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let mut node = make_node("forever", "sleep 0.2");
        node.timeout = Some(u64::MAX);
        execute_script(&mut state, &node, 0).unwrap();
        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Completed);
    }

    #[test]
    fn output_after_the_script_exits_reaches_the_live_log() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, mut state) = state_with_log_dir(&dir);
        let log_dir = dir.path().to_path_buf();
        let started = Instant::now();
        // The left-behind process holds the pipes until about 3 s, when the final log is
        // written: seeing "late" well before that means the live log got it.
        let seen_live = Poller::spawn(move || {
            logs_in(&log_dir).contains("late") && started.elapsed() < Duration::from_secs(2)
        });
        execute_script(
            &mut state,
            &make_node("left", "(sleep 0.3; echo late; sleep 3) &"),
            0,
        )
        .unwrap();
        assert!(seen_live.stop());
    }

    #[test]
    fn log_holds_the_first_line_while_the_script_sleeps() {
        let dir = tempfile::tempdir().unwrap();
        let (persistence, run_id, mut state) = state_with_log_dir(&dir);
        let log_dir = dir.path().to_path_buf();
        let seen_log = Poller::spawn(move || {
            let log = logs_in(&log_dir);
            log.contains("first") && !log.contains("second")
        });
        let p = Arc::clone(&persistence);
        let rid = run_id.clone();
        let seen_path = Poller::spawn(move || {
            p.get_steps(&rid)
                .unwrap()
                .iter()
                .any(|s| s.status == WorkflowStepStatus::Running && s.output_file.is_some())
        });
        execute_script(
            &mut state,
            &make_node("live", "echo first; sleep 2; echo second"),
            0,
        )
        .unwrap();
        assert!(
            seen_log.stop(),
            "the first line must be in the log while the script sleeps"
        );
        assert!(
            seen_path.stop(),
            "the log path must be on the row while the script runs"
        );

        let steps = persistence.get_steps(&run_id).unwrap();
        let log = std::fs::read_to_string(steps[0].output_file.as_ref().unwrap()).unwrap();
        assert_eq!(log, "--- stdout (outside FLOW_OUTPUT) ---\nfirst\nsecond\n");
    }

    #[test]
    fn a_timed_out_script_keeps_what_it_printed() {
        let dir = tempfile::tempdir().unwrap();
        let (persistence, run_id, mut state) = state_with_log_dir(&dir);
        let log_dir = dir.path().to_path_buf();
        let seen_live = Poller::spawn(move || logs_in(&log_dir).contains("--- stdout ---\nbefore"));
        let mut node = make_node("slow", "echo before; sleep 5");
        node.timeout = Some(2);
        assert!(execute_script(&mut state, &node, 0).is_err());
        assert!(
            seen_live.stop(),
            "the live log must hold the output before the timeout"
        );

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        let log = std::fs::read_to_string(steps[0].output_file.as_ref().unwrap()).unwrap();
        assert!(log.contains("before"), "{log}");
    }

    #[cfg(unix)]
    use runkon_test_support::process::{gone_soon, read_pid, wait_for_pid};

    #[cfg(unix)]
    #[test]
    fn a_timeout_stops_the_scripts_whole_process_group() {
        let dir = tempfile::tempdir().unwrap();
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let bg = dir.path().join("bg.pid");
        let mut node = make_node(
            "grandchild",
            &format!("sleep 600 & echo $! > '{}'; sleep 600", bg.display()),
        );
        node.timeout = Some(1);
        let started = Instant::now();
        assert!(execute_script(&mut state, &node, 0).is_err());
        // Were only the shell killed, the background `sleep` would hold the output open.
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "took {:?}",
            started.elapsed()
        );

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        assert!(steps[0]
            .result_text
            .as_deref()
            .unwrap_or("")
            .contains("timed out"));
        let pid = read_pid(&bg).expect("the script wrote the background pid");
        assert!(gone_soon(pid), "the background sleep is gone");
    }

    #[cfg(unix)]
    #[test]
    fn a_script_that_ignores_sigterm_is_killed_after_the_grace() {
        use std::os::unix::process::{CommandExt, ExitStatusExt};
        let dir = tempfile::tempdir().unwrap();
        let ready = dir.path().join("ready.pid");
        let mut child = std::process::Command::new("sh")
            .arg("-c")
            .arg(format!(
                "trap '' TERM; echo $$ > '{}'; sleep 600",
                ready.display()
            ))
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        let pgid = wait_for_pid(&ready);

        let grace = Duration::from_millis(300);
        let started = Instant::now();
        let status = stop_script(&mut child, grace).expect("the exit status");
        assert!(
            started.elapsed() >= grace,
            "the SIGTERM must not have ended it"
        );
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        assert!(gone_soon(-pgid), "the process group is gone");
    }

    /// Run a script that prints a line, writes its pid and sleeps, with retries, and call
    /// `cancel` once the pid is there. The step must end soon as cancelled, with no retry
    /// and the line in its log, and the script must be gone. Returns the cancel's reason.
    #[cfg(unix)]
    fn cancel_mid_script(
        cancel: impl FnOnce(&InMemoryWorkflowPersistence, &str, &crate::cancellation::CancellationToken)
            + Send
            + 'static,
    ) -> crate::cancellation_reason::CancellationReason {
        let logs = tempfile::tempdir().unwrap();
        let pids = tempfile::tempdir().unwrap();
        let (persistence, run_id, mut state) = state_with_log_dir(&logs);
        let pid_file = pids.path().join("sh.pid");
        let mut node = make_node(
            "long",
            &format!(
                "echo before-cancel; echo $$ > '{}'; sleep 600",
                pid_file.display()
            ),
        );
        node.retries = 2;
        // Only a net should the cancel never be seen; it fails the checks below.
        node.timeout = Some(60);
        let canceller = {
            let (p, id) = (Arc::clone(&persistence), run_id.clone());
            let (token, file) = (state.cancellation.clone(), pid_file.clone());
            std::thread::spawn(move || {
                let pid = wait_for_pid(&file);
                cancel(p.as_ref(), id.as_str(), &token);
                pid
            })
        };
        let started = Instant::now();
        let result = execute_script(&mut state, &node, 0);
        let pid = canceller.join().unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "took {:?}",
            started.elapsed()
        );
        let reason = match result {
            Err(EngineError::Cancelled(reason)) => reason,
            other => panic!("expected a cancel, got {other:?}"),
        };

        let steps = attempts(&persistence, &run_id);
        assert_eq!(steps.len(), 1, "no retry after a cancel");
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        assert_eq!(
            steps[0].step_error.as_deref(),
            Some(crate::constants::STEP_ERROR_CANCELLED)
        );
        assert_eq!(
            steps[0].result_text.as_deref(),
            Some("Script 'long' was stopped by the run cancel")
        );
        let log = std::fs::read_to_string(steps[0].output_file.as_ref().unwrap()).unwrap();
        assert!(log.contains("before-cancel"), "{log}");
        assert!(gone_soon(pid), "the script is gone");
        assert!(gone_soon(-pid), "its process group is gone");
        reason
    }

    #[cfg(unix)]
    #[test]
    fn a_cancel_through_the_token_stops_a_running_script() {
        use crate::cancellation_reason::CancellationReason as R;
        let reason = cancel_mid_script(|_, _, token| token.cancel(R::Timeout));
        assert_eq!(reason, R::Timeout);
    }

    #[cfg(unix)]
    #[test]
    fn a_cancel_written_to_the_store_stops_a_running_script() {
        use crate::cancellation_reason::CancellationReason as R;
        use crate::status::WorkflowRunStatus;
        use crate::traits::persistence::RunStatusWrite;
        let reason = cancel_mid_script(|p, run_id, _| {
            let write = p
                .update_run_status(
                    run_id,
                    WorkflowRunStatus::Cancelling,
                    None,
                    None,
                    chrono::Utc::now(),
                )
                .expect("mark cancelling");
            assert_eq!(write, RunStatusWrite::Applied);
        });
        assert_eq!(reason, R::UserRequested(None));
    }

    #[test]
    fn endless_output_keeps_the_live_log_within_its_cap() {
        let dir = tempfile::tempdir().unwrap();
        let (persistence, run_id, mut state) = state_with_log_dir(&dir);
        let log_dir = dir.path().to_path_buf();
        let largest = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let largest_seen = Arc::clone(&largest);
        let poller = Poller::spawn(move || {
            for e in std::fs::read_dir(&log_dir).into_iter().flatten().flatten() {
                // The final log replaces the live one at the same path and may pass the
                // cap by its header and note; only the live log is measured here.
                if let Ok(bytes) = std::fs::read(e.path()) {
                    if !bytes.starts_with(b"--- stdout (outside FLOW_OUTPUT) ---") {
                        largest_seen
                            .fetch_max(bytes.len() as u64, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            }
            false
        });
        let script =
            "yes 0123456789abcdefghijklmnopqrstuvwxyz | head -c 6000000; echo; echo LAST_LINE; sleep 1";
        execute_script(&mut state, &make_node("endless", script), 0).unwrap();
        poller.stop();

        let largest = largest.load(std::sync::atomic::Ordering::Relaxed) as usize;
        assert!(largest > 0, "the live log was written while the script ran");
        assert!(largest <= LOG_CAP, "the live log reached {largest} bytes");
        let steps = persistence.get_steps(&run_id).unwrap();
        let log = std::fs::read_to_string(steps[0].output_file.as_ref().unwrap()).unwrap();
        assert!(log.len() <= LOG_CAP + 100, "log is {} bytes", log.len());
        assert!(log.contains("… [truncated "), "{}", &log[..60]);
        assert!(log.ends_with("LAST_LINE\n"));
    }

    #[test]
    fn last_output_time_moves_while_the_script_prints_and_stands_still_after() {
        TEST_PROGRESS_INTERVAL.with(|c| c.set(Some(Duration::from_millis(100))));
        let dir = tempfile::tempdir().unwrap();
        let (cp, run_id, mut state, _) = counting_state(&dir);
        execute_script(
            &mut state,
            &make_node("ticks", "echo a; sleep 1; echo b; sleep 2"),
            0,
        )
        .unwrap();
        TEST_PROGRESS_INTERVAL.with(|c| c.set(None));

        let times: Vec<_> = cp
            .progress_writes()
            .iter()
            .filter_map(|w| w.last_output_at)
            .collect();
        let (first, last) = (times[0], *times.last().unwrap());
        assert!(
            last - first >= chrono::Duration::milliseconds(800),
            "last_output_at must move with the second line: {times:?}"
        );
        let step = &cp.get_steps(&run_id).unwrap()[0];
        let stored =
            chrono::DateTime::parse_from_rfc3339(step.last_output_at.as_deref().unwrap()).unwrap();
        assert_eq!(stored, last);
        let ended =
            chrono::DateTime::parse_from_rfc3339(step.ended_at.as_deref().unwrap()).unwrap();
        assert!(
            ended - stored >= chrono::Duration::milliseconds(1500),
            "last_output_at must stand still while the script is quiet: {stored} vs {ended}"
        );
    }

    /// Run a script that reports progress and sleeps, and return whether `steps` showed
    /// the progress on the running row while it slept.
    fn progress_seen_while_running(
        persistence: Arc<dyn crate::traits::persistence::WorkflowPersistence>,
        run_id: String,
        mut state: ExecutionState,
    ) -> bool {
        let want = progress("x", Some(1), Some(2));
        let expected = want.clone();
        let p = Arc::clone(&persistence);
        let rid = run_id.clone();
        let poller = Poller::spawn(move || {
            p.get_steps(&rid).unwrap().iter().any(|s| {
                s.status == WorkflowStepStatus::Running
                    && s.progress.as_ref() == Some(&expected)
                    && s.last_output_at.is_some()
            })
        });
        let script = "printf '<<<PROGRESS>>> {\"doing\":\"x\",\"done\":1,\"total\":2}\\n'; sleep 2";
        execute_script(&mut state, &make_node("reports", script), 0).unwrap();
        let seen = poller.stop();
        let step = &persistence.get_steps(&run_id).unwrap()[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
        assert_eq!(
            step.progress.as_ref(),
            Some(&want),
            "an ended step keeps its progress"
        );
        seen
    }

    #[test]
    fn progress_is_readable_while_the_step_runs() {
        let (persistence, run_id) = make_persistence();
        let state = make_state(Arc::clone(&persistence), run_id.clone());
        assert!(progress_seen_while_running(persistence, run_id, state));
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn progress_is_readable_while_the_step_runs_in_sqlite() {
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        crate::persistence_sqlite::create_canonical_schema(&conn).unwrap();
        runkon_test_support::sql::record_sql(&mut conn);
        let persistence = Arc::new(
            crate::persistence_sqlite::SqliteWorkflowPersistence::from_shared_connection(Arc::new(
                std::sync::Mutex::new(conn),
            )),
        );
        let run_id = create_test_run(persistence.as_ref());
        let state = make_state(Arc::clone(&persistence), run_id.clone());
        assert!(progress_seen_while_running(persistence, run_id, state));
    }

    #[test]
    fn many_progress_lines_cause_few_writes_and_the_last_is_stored() {
        let dir = tempfile::tempdir().unwrap();
        let (cp, run_id, mut state, sink) = counting_state(&dir);
        let script = "awk 'BEGIN { for (i = 1; i <= 10000; i++) \
             printf \"<<<PROGRESS>>> {\\\"doing\\\": \\\"step %d\\\", \\\"done\\\": %d, \\\"total\\\": 10000}\\n\", i, i }'";
        let started = Instant::now();
        execute_script(&mut state, &make_node("busy", script), 0).unwrap();
        let elapsed = started.elapsed();

        let last = progress("step 10000", Some(10000), Some(10000));
        // The write that records the log path when the attempt starts carries no
        // progress; only writes with progress count.
        let writes: Vec<_> = cp
            .progress_writes()
            .into_iter()
            .filter(|w| w.progress.is_some())
            .collect();
        if elapsed < Duration::from_secs(2) {
            assert!(writes.len() <= 3, "{} progress writes", writes.len());
        }
        assert_eq!(writes.last().unwrap().progress.as_ref(), Some(&last));
        let step = &cp.get_steps(&run_id).unwrap()[0];
        assert_eq!(step.progress.as_ref(), Some(&last));
        assert_eq!(step.context_out.as_deref(), Some(""));
        let events = progress_events(&sink);
        assert!(
            !events.is_empty() && events.len() <= writes.len(),
            "{events:?}"
        );
        assert_eq!(events.last(), Some(&last));
    }

    /// Lines that look like progress but aren't valid stay ordinary output; a valid one
    /// changes nothing but the stored progress.
    #[test]
    fn invalid_progress_never_fails_the_step_or_changes_its_output() {
        let oversized = format!(
            "<<<PROGRESS>>> {{\"doing\": \"{}\"}}",
            "a".repeat(crate::constants::PROGRESS_LINE_MAX_BYTES)
        );
        let base = format!(
            "echo start; echo '<<<PROGRESS>>> {{bad json'; echo '{oversized}'; \
             printf '<<<PROGRESS>>> {{\"doing\":\\n \"multi\"}}\\n'; echo end"
        );
        let with_valid = format!(
            "{base}; printf '%s\\n' '<<<PROGRESS>>> {{\"doing\": \"ctl\\u0007x\"}}' >&2; \
             printf '%s\\n' '<<<PROGRESS>>> {{\"doing\": \"ctl\\u0007x\"}}'"
        );
        let run = |script: &str| {
            let (persistence, run_id) = make_persistence();
            let mut state = make_state(Arc::clone(&persistence), run_id.clone());
            execute_script(&mut state, &make_node("odd", script), 0).unwrap();
            persistence.get_steps(&run_id).unwrap().remove(0)
        };
        let plain = run(&base);
        let reported = run(&with_valid);
        for step in [&plain, &reported] {
            assert_eq!(step.status, WorkflowStepStatus::Completed);
        }
        assert_eq!(reported.context_out, plain.context_out);
        assert_eq!(reported.markers_out, plain.markers_out);
        let ctx = plain.context_out.as_deref().unwrap();
        for part in ["start", "{bad json", "\"multi\"", "aaaa", "end"] {
            assert!(ctx.contains(part), "{part} must stay in the output: {ctx}");
        }
        assert_eq!(plain.progress, None);
        assert_eq!(reported.progress, Some(progress("ctlx", None, None)));
    }

    #[test]
    fn progress_lines_leave_flow_output_and_stop_unchanged() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let script = concat!(
            "echo '<<<PROGRESS>>> {\"doing\": \"a\"}'; ",
            "printf '<<<FLOW_OUTPUT>>>\\n{\"markers\":[\"m\"],\"context\":\"c\"}\\n<<<END_FLOW_OUTPUT>>>\\n'; ",
            "echo '<<<PROGRESS>>> {\"doing\": \"b\"}'"
        );
        execute_script(&mut state, &make_node("out", script), 0).unwrap();
        let step = &persistence.get_steps(&run_id).unwrap()[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
        assert_eq!(step.markers_out.as_deref(), Some("[\"m\"]"));
        assert_eq!(step.context_out.as_deref(), Some("c"));
        assert_eq!(step.progress, Some(progress("b", None, None)));

        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let script = "echo 'FLOW_STOP: enough' >&2; \
                      echo '<<<PROGRESS>>> {\"doing\": \"late\"}'; \
                      echo '<<<PROGRESS>>> {\"doing\": \"later\"}' >&2; exit 3";
        let err = execute_script(&mut state, &make_node("halt", script), 0).unwrap_err();
        assert!(matches!(err, EngineError::Stopped(_)), "{err:?}");
        let step = &persistence.get_steps(&run_id).unwrap()[0];
        assert_eq!(step.status, WorkflowStepStatus::Stopped);
        assert_eq!(step.step_error.as_deref(), Some("enough"));
    }

    #[test]
    fn a_retry_starts_without_progress() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let marker = marker_path("progress");
        let _ = std::fs::remove_file(&marker);
        let script = format!(
            "if [ -f '{marker}' ]; then exit 1; else touch '{marker}'; \
             echo '<<<PROGRESS>>> {{\"doing\": \"first try\"}}'; exit 1; fi"
        );
        let mut node = make_node("again", &script);
        node.retries = 1;
        assert!(execute_script(&mut state, &node, 0).is_err());
        let _ = std::fs::remove_file(&marker);

        let steps = attempts(&persistence, &run_id);
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[0].progress, Some(progress("first try", None, None)));
        assert!(
            steps[0].progress_at.is_some(),
            "the ended attempt keeps its progress_at"
        );
        assert_eq!(steps[1].progress, None);
        assert_eq!(steps[1].progress_at, None);
        assert_eq!(steps[1].last_output_at, None);
    }

    // ---- When the progress last changed (#525) ----

    fn parse_time(text: Option<&str>) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339(text.expect("a time"))
            .unwrap()
            .with_timezone(&chrono::Utc)
    }

    /// The `progress_at` of every write that has one, in order.
    fn progress_at_writes(
        cp: &crate::test_helpers::CountingPersistence,
    ) -> Vec<chrono::DateTime<chrono::Utc>> {
        cp.progress_writes()
            .iter()
            .filter_map(|w| w.progress_at)
            .collect()
    }

    #[test]
    fn a_progress_line_then_other_lines_moves_last_output_at_and_keeps_progress_at() {
        let script =
            "printf '<<<PROGRESS>>> {\"doing\":\"UI tests\",\"done\":43,\"total\":74}\\n'; \
                      sleep 0.4; echo still running; sleep 0.4; echo still running; sleep 0.2";
        let (cp, run_id, _sink, _, result, _dir) = run_watched("prints", script, |_| false);
        result.unwrap();

        let times = progress_at_writes(&cp);
        assert!(times.len() >= 2, "written more than once: {times:?}");
        assert!(
            times.iter().all(|t| *t == times[0]),
            "progress_at stays while the script only prints: {times:?}"
        );
        let step = &cp.get_steps(&run_id).unwrap()[0];
        assert_eq!(
            step.progress,
            Some(progress("UI tests", Some(43), Some(74)))
        );
        let progress_at = parse_time(step.progress_at.as_deref());
        let last_output_at = parse_time(step.last_output_at.as_deref());
        assert_eq!(progress_at, times[0]);
        assert!(
            last_output_at - progress_at >= chrono::Duration::milliseconds(600),
            "last_output_at moves with the later lines: {progress_at} vs {last_output_at}"
        );
    }

    #[test]
    fn the_same_progress_line_again_keeps_progress_at() {
        let line = "printf '<<<PROGRESS>>> {\"doing\":\"UI tests\",\"done\":43,\"total\":74}\\n'";
        let script = format!("{line}; sleep 0.3; {line}; sleep 0.3; {line}; sleep 0.2");
        let (cp, run_id, _sink, _, result, _dir) = run_watched("repeats", &script, |_| false);
        result.unwrap();

        let times = progress_at_writes(&cp);
        assert!(times.len() >= 2, "written more than once: {times:?}");
        assert!(
            times.iter().all(|t| *t == times[0]),
            "the same progress again leaves progress_at: {times:?}"
        );
        let step = &cp.get_steps(&run_id).unwrap()[0];
        let progress_at = parse_time(step.progress_at.as_deref());
        let last_output_at = parse_time(step.last_output_at.as_deref());
        assert_eq!(progress_at, times[0]);
        assert!(
            last_output_at - progress_at >= chrono::Duration::milliseconds(400),
            "each line is output, so last_output_at moves: {progress_at} vs {last_output_at}"
        );
    }

    #[test]
    fn a_changed_progress_line_moves_progress_at() {
        let line = |doing: &str, done: u32, total: u32| {
            format!(
                "printf '<<<PROGRESS>>> {{\"doing\":\"{doing}\",\"done\":{done},\"total\":{total}}}\\n'"
            )
        };
        let script = [
            line("a", 1, 3),
            "sleep 0.3".to_string(),
            line("b", 1, 3),
            "sleep 0.3".to_string(),
            line("b", 2, 3),
            "sleep 0.3".to_string(),
            line("b", 2, 4),
            "sleep 0.2".to_string(),
        ]
        .join("; ");
        let (cp, run_id, _sink, _, result, _dir) = run_watched("moves", &script, |_| false);
        result.unwrap();

        let mut times = progress_at_writes(&cp);
        times.dedup();
        assert_eq!(
            times.len(),
            4,
            "doing, done and total each move it: {times:?}"
        );
        let step = &cp.get_steps(&run_id).unwrap()[0];
        assert_eq!(parse_time(step.progress_at.as_deref()), times[3]);
    }

    /// An event with the same progress again changes no `progress_at`, though each one is
    /// taken in.
    #[test]
    fn the_same_progress_event_again_keeps_progress_at() {
        let script = [
            emit(&ev_progress("a")),
            "sleep 0.3".to_string(),
            emit(&ev_progress("a")),
            "sleep 0.3".to_string(),
            emit(&ev_progress("a")),
            "sleep 0.3".to_string(),
        ]
        .join("; ");
        let (cp, run_id, _sink, _, result, _dir) = run_watched("events", &script, |_| false);
        result.unwrap();

        let times = progress_at_writes(&cp);
        assert!(times.len() >= 2, "written more than once: {times:?}");
        assert!(
            times.iter().all(|t| *t == times[0]),
            "the same progress event again leaves progress_at: {times:?}"
        );
        let step = &cp.get_steps(&run_id).unwrap()[0];
        let progress_at = parse_time(step.progress_at.as_deref());
        let ended_at = parse_time(step.ended_at.as_deref());
        assert_eq!(progress_at, times[0]);
        assert!(
            ended_at - progress_at >= chrono::Duration::milliseconds(500),
            "progress_at is the first event's: {progress_at} vs {ended_at}"
        );
    }

    /// A progress event whose `at` is years ahead gives the engine's time when it took the
    /// event in, not the event's.
    #[test]
    fn a_progress_event_with_a_future_at_gives_the_engines_time() {
        let event =
            r#"{"at":"2099-01-01T00:00:00Z","kind":"progress","doing":"later","done":1,"total":2}"#;
        let script = format!("{}; sleep 0.3", emit(event));
        let before = chrono::Utc::now();
        let (cp, run_id, _sink, _, result, _dir) = run_watched("future", &script, |_| false);
        result.unwrap();
        let after = chrono::Utc::now();

        let step = &cp.get_steps(&run_id).unwrap()[0];
        assert_eq!(step.progress, Some(progress("later", Some(1), Some(2))));
        let progress_at = parse_time(step.progress_at.as_deref());
        assert!(
            before <= progress_at && progress_at <= after,
            "the engine's time: {before} <= {progress_at} <= {after}"
        );
    }

    #[test]
    fn a_script_without_progress_has_no_progress_at() {
        let (cp, run_id, _sink, _, result, _dir) =
            run_watched("quiet", "echo a; sleep 0.3; echo b", |_| false);
        result.unwrap();

        assert!(progress_at_writes(&cp).is_empty());
        let step = &cp.get_steps(&run_id).unwrap()[0];
        assert_eq!(step.progress, None);
        assert_eq!(step.progress_at, None);
        assert!(step.last_output_at.is_some());
    }

    #[test]
    fn a_script_that_prints_only_whitespace_leaves_no_log_and_no_path() {
        let dir = tempfile::tempdir().unwrap();
        let (persistence, run_id, mut state) = state_with_log_dir(&dir);
        execute_script(&mut state, &make_node("blank", "echo; echo"), 0).unwrap();
        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].output_file, None);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn tail_buffer_keeps_the_newest_bytes_and_counts_the_rest() {
        let mut t = TailBuffer::new(4);
        t.push(b"ab");
        assert_eq!(Vec::from(t.buf.clone()), b"ab");
        assert_eq!(t.dropped, 0);
        t.push(b"cd");
        assert_eq!(Vec::from(t.buf.clone()), b"abcd");
        assert_eq!(t.dropped, 0);
        t.push(b"ef");
        assert_eq!(Vec::from(t.buf.clone()), b"cdef");
        assert_eq!(t.dropped, 2);
        t.push(b"0123456789");
        assert_eq!(Vec::from(t.buf.clone()), b"6789");
        assert_eq!(t.dropped, 2 + 4 + 6);
    }

    #[test]
    fn last_chars_and_tail_str_respect_char_boundaries() {
        assert_eq!(last_chars("héllo", 3), "llo");
        assert_eq!(last_chars("abc", 10), "abc");
        let (tail, cut) = tail_str("aéb", 2);
        assert_eq!((tail, cut), ("b", 3));
        assert_eq!(tail_str("abc", 5), ("abc", 0));
    }

    #[test]
    fn success_writes_log_and_records_path_on_the_row_only() {
        let dir = tempfile::tempdir().unwrap();
        let (persistence, run_id, mut state) = state_with_log_dir(&dir);
        let script = concat!(
            "echo 'warn: fallback' >&2; echo 'stray line'; ",
            "printf '<<<FLOW_OUTPUT>>>\\n{\"markers\":[\"m\"],\"context\":\"c\"}\\n<<<END_FLOW_OUTPUT>>>\\n'"
        );
        execute_script(&mut state, &make_node("logs", script), 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        let path = steps[0].output_file.clone().expect("log path recorded");
        let log = std::fs::read_to_string(&path).unwrap();
        assert_eq!(
            log,
            "--- stderr ---\nwarn: fallback\n--- stdout (outside FLOW_OUTPUT) ---\nstray line\n"
        );
        assert!(path.contains(&steps[0].id));
        assert_eq!(state.contexts.last().unwrap().output_file, None);
        assert!(!build_variable_map(&state).contains_key("prior_output_file"));
    }

    #[test]
    fn failure_writes_log_and_step_error_ends_with_the_tail_of_stderr() {
        let dir = tempfile::tempdir().unwrap();
        let (persistence, run_id, mut state) = state_with_log_dir(&dir);
        let script = "i=0; while [ $i -lt 500 ]; do printf 'xxxxxxxxx'; i=$((i+1)); done >&2; \
                      echo ' REASON_AT_END' >&2; exit 2";
        assert!(execute_script(&mut state, &make_node("bad", script), 0).is_err());

        let steps = persistence.get_steps(&run_id).unwrap();
        let err = steps[0].step_error.clone().unwrap();
        assert!(err.ends_with("REASON_AT_END"), "{err}");
        let header = "Script 'bad' exited with code 2\n";
        assert_eq!(err.chars().count(), header.chars().count() + 2000);
        let log = std::fs::read_to_string(steps[0].output_file.as_ref().unwrap()).unwrap();
        assert!(log.starts_with("--- stderr ---\n"));
        assert!(log.ends_with("REASON_AT_END\n"));
    }

    #[test]
    fn timeout_writes_log() {
        let dir = tempfile::tempdir().unwrap();
        let (persistence, run_id, mut state) = state_with_log_dir(&dir);
        let mut node = make_node("slow", "echo before >&2; sleep 5");
        node.timeout = Some(1);
        assert!(execute_script(&mut state, &node, 0).is_err());

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        let log = std::fs::read_to_string(steps[0].output_file.as_ref().unwrap()).unwrap();
        assert!(log.contains("before"), "{log}");
    }

    #[test]
    fn malformed_flow_output_writes_log_with_the_bad_block() {
        let dir = tempfile::tempdir().unwrap();
        let (persistence, run_id, mut state) = state_with_log_dir(&dir);
        let script =
            "echo 'why' >&2; printf '<<<FLOW_OUTPUT>>>\\n{not json\\n<<<END_FLOW_OUTPUT>>>\\n'";
        assert!(execute_script(&mut state, &make_node("bad", script), 0).is_err());

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        let log = std::fs::read_to_string(steps[0].output_file.as_ref().unwrap()).unwrap();
        assert!(log.contains("--- stderr ---\nwhy\n"), "{log}");
        assert!(log.contains("{not json"), "{log}");
    }

    #[test]
    fn large_stderr_is_capped_with_a_truncation_marker() {
        let dir = tempfile::tempdir().unwrap();
        let (persistence, run_id, mut state) = state_with_log_dir(&dir);
        let script = "i=0; while [ $i -lt 30000 ]; do echo 0123456789 >&2; i=$((i+1)); done; \
                      echo LAST_LINE >&2";
        execute_script(&mut state, &make_node("noisy", script), 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        let log = std::fs::read_to_string(steps[0].output_file.as_ref().unwrap()).unwrap();
        assert!(log.len() <= LOG_CAP + 100, "log is {} bytes", log.len());
        assert!(
            log.starts_with("--- stderr ---\n… [truncated "),
            "{}",
            &log[..60]
        );
        assert!(log.ends_with("LAST_LINE\n"));
    }

    #[test]
    fn default_provider_writes_no_file_and_records_no_path() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        execute_script(&mut state, &make_node("quiet", "echo hi >&2"), 0).unwrap();
        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].output_file, None);
    }

    #[test]
    fn silent_script_writes_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let (persistence, run_id, mut state) = state_with_log_dir(&dir);
        execute_script(&mut state, &make_node("silent", "true"), 0).unwrap();
        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].output_file, None);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn restored_script_row_does_not_feed_prior_output_file() {
        let dir = tempfile::tempdir().unwrap();
        let (persistence, run_id, mut state) = state_with_log_dir(&dir);
        execute_script(&mut state, &make_node("logs", "echo w >&2"), 0).unwrap();
        let steps = persistence.get_steps(&run_id).unwrap();
        assert!(steps[0].output_file.is_some());
        let restored = crate::types::StepSuccess::from_workflow_run_step(
            "logs".to_string(),
            &steps[0],
            vec![],
            String::new(),
            0,
        );
        assert_eq!(restored.output_file, None);
    }

    #[test]
    fn each_retry_attempt_records_its_own_log() {
        let dir = tempfile::tempdir().unwrap();
        let (persistence, run_id, mut state) = state_with_log_dir(&dir);
        let mut node = make_node("flaky", "echo nope >&2; exit 1");
        node.retries = 1;
        assert!(execute_script(&mut state, &node, 0).is_err());

        let steps = persistence.get_steps(&run_id).unwrap();
        let paths: Vec<_> = steps
            .iter()
            .filter(|s| s.role == "script")
            .map(|s| s.output_file.clone().expect("each attempt has a log"))
            .collect();
        assert_eq!(paths.len(), 2);
        assert_ne!(paths[0], paths[1]);
    }

    fn fallback_state(
        persistence: Arc<InMemoryWorkflowPersistence>,
        run_id: String,
        wd: &Path,
        base: &Path,
    ) -> ExecutionState {
        let mut state = crate::test_helpers::make_test_execution_state(persistence, run_id);
        state.run_ctx = Arc::new(
            NoopRunContext::default()
                .with_working_dir(wd)
                .with_fallback_roots(crate::lookup::FallbackRoots::new([base]).unwrap()),
        ) as Arc<dyn crate::traits::run_context::RunContext>;
        state
    }

    fn write_script(root: &Path, rel: &str, body: &str) {
        let p = root.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, body).unwrap();
    }

    fn run_ctx_out(rel: &str, wd: &Path, base: &Path) -> (WorkflowStepStatus, String) {
        let (persistence, run_id) = make_persistence();
        let mut state = fallback_state(Arc::clone(&persistence), run_id.clone(), wd, base);
        let node = make_node("layered", rel);
        let _ = execute_script(&mut state, &node, 0);
        let steps = persistence.get_steps(&run_id).unwrap();
        let step = &steps[0];
        (
            step.status.clone(),
            step.context_out.clone().unwrap_or_default(),
        )
    }

    #[cfg(unix)]
    #[test]
    fn bare_script_name_resolves_from_fallback_config_scripts_dir() {
        use std::os::unix::fs::PermissionsExt;
        let wd = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        write_script(
            base.path(),
            ".conductor/scripts/x.sh",
            "#!/bin/sh\necho bare-from-base\n",
        );
        let p = base.path().join(".conductor/scripts/x.sh");
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        let (status, out) = run_ctx_out("x.sh", wd.path(), base.path());
        assert_eq!(status, WorkflowStepStatus::Completed, "out: {out}");
        assert!(out.contains("bare-from-base"), "out: {out}");
    }

    #[cfg(unix)]
    #[test]
    fn script_symlinked_out_of_fallback_root_fails_the_step_with_cause() {
        let wd = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        write_script(outside.path(), "evil.sh", "#!/bin/sh\necho evil\n");
        std::fs::create_dir_all(base.path().join(".conductor/scripts")).unwrap();
        std::os::unix::fs::symlink(
            outside.path().join("evil.sh"),
            base.path().join(".conductor/scripts/x.sh"),
        )
        .unwrap();
        let (persistence, run_id) = make_persistence();
        let mut state = fallback_state(
            Arc::clone(&persistence),
            run_id.clone(),
            wd.path(),
            base.path(),
        );
        let node = make_node("layered", "x.sh");
        assert!(execute_script(&mut state, &node, 0).is_err());
        let steps = persistence.get_steps(&run_id).unwrap();
        let err = steps[0].result_text.clone().unwrap_or_default();
        assert!(err.contains("escapes the base directory"), "got: {err}");
    }

    #[cfg(unix)]
    #[test]
    fn script_only_in_fallback_root_runs_and_worktree_shadows() {
        use std::os::unix::fs::PermissionsExt;
        let wd = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        write_script(
            base.path(),
            ".conductor/scripts/x.sh",
            "#!/bin/sh\necho from-base\n",
        );
        let p = base.path().join(".conductor/scripts/x.sh");
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        let (status, out) = run_ctx_out(".conductor/scripts/x.sh", wd.path(), base.path());
        assert_eq!(status, WorkflowStepStatus::Completed, "out: {out}");
        assert!(out.contains("from-base"), "out: {out}");

        write_script(
            wd.path(),
            ".conductor/scripts/x.sh",
            "#!/bin/sh\necho from-worktree\n",
        );
        let p = wd.path().join(".conductor/scripts/x.sh");
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        let (status, out) = run_ctx_out(".conductor/scripts/x.sh", wd.path(), base.path());
        assert_eq!(status, WorkflowStepStatus::Completed, "out: {out}");
        assert!(out.contains("from-worktree"), "out: {out}");
    }

    #[cfg(unix)]
    #[test]
    fn script_escaping_fallback_root_is_not_run() {
        use std::os::unix::fs::PermissionsExt;
        let wd = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        write_script(outside.path(), "evil.sh", "#!/bin/sh\necho pwned\n");
        std::fs::set_permissions(
            outside.path().join("evil.sh"),
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        std::fs::create_dir_all(base.path().join("scripts")).unwrap();
        std::os::unix::fs::symlink(
            outside.path().join("evil.sh"),
            base.path().join("scripts/link.sh"),
        )
        .unwrap();
        for run in ["scripts/link.sh", "../evil.sh"] {
            let (status, out) = run_ctx_out(run, wd.path(), base.path());
            assert_ne!(status, WorkflowStepStatus::Completed, "{run}: {out}");
            assert!(!out.contains("pwned"), "{run}: {out}");
        }
    }

    fn exec_with_ctx(ctx: NoopRunContext, run: &str) -> (WorkflowStepStatus, String, Result<()>) {
        let (persistence, run_id) = make_persistence();
        let mut state =
            crate::test_helpers::make_test_execution_state(persistence.clone(), run_id.clone());
        state.run_ctx = Arc::new(ctx) as Arc<dyn crate::traits::run_context::RunContext>;
        let node = make_node("layered", run);
        let res = execute_script(&mut state, &node, 0);
        let steps = persistence.get_steps(&run_id).unwrap();
        let step = &steps[0];
        let out = step
            .context_out
            .clone()
            .or_else(|| step.result_text.clone())
            .unwrap_or_default();
        (step.status.clone(), out, res)
    }

    #[cfg(unix)]
    fn write_exec(root: &Path, rel: &str, body: &str) {
        use std::os::unix::fs::PermissionsExt;
        write_script(root, rel, body);
        let p = root.join(rel);
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn bare_script_found_only_in_repo_path_distinct_from_working_dir() {
        let wd = tempfile::tempdir().unwrap();
        let repo = tempfile::tempdir().unwrap();
        write_exec(
            repo.path(),
            ".conductor/scripts/x.sh",
            "#!/bin/sh\necho from-repo-path\n",
        );
        let ctx = NoopRunContext::default()
            .with_working_dir(wd.path())
            .with_repo_path(repo.path());
        let (status, out, _) = exec_with_ctx(ctx, "x.sh");
        assert_eq!(status, WorkflowStepStatus::Completed, "out: {out}");
        assert!(out.contains("from-repo-path"), "out: {out}");
    }

    #[cfg(unix)]
    #[test]
    fn custom_config_dir_is_used_for_script_lookup() {
        let wd = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        write_exec(
            base.path(),
            ".pipeline/scripts/x.sh",
            "#!/bin/sh\necho from-custom-config\n",
        );
        let ctx = NoopRunContext::default()
            .with_working_dir(wd.path())
            .with_config_dir(".pipeline")
            .with_fallback_roots(crate::lookup::FallbackRoots::new([base.path()]).unwrap());
        let (status, out, _) = exec_with_ctx(ctx, "x.sh");
        assert_eq!(status, WorkflowStepStatus::Completed, "out: {out}");
        assert!(out.contains("from-custom-config"), "out: {out}");

        // The default `.conductor` dir does not see it.
        let ctx = NoopRunContext::default()
            .with_working_dir(wd.path())
            .with_fallback_roots(crate::lookup::FallbackRoots::new([base.path()]).unwrap());
        let (status, _, _) = exec_with_ctx(ctx, "x.sh");
        assert_ne!(status, WorkflowStepStatus::Completed);
    }

    #[test]
    fn script_shaped_run_missing_from_every_layer_fails_naming_the_roots() {
        let wd = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        for run in ["nope.sh", "scripts/nope"] {
            let ctx = NoopRunContext::default()
                .with_working_dir(wd.path())
                .with_fallback_roots(crate::lookup::FallbackRoots::new([base.path()]).unwrap());
            let (status, out, res) = exec_with_ctx(ctx, run);
            assert!(res.is_err(), "{run}");
            assert_ne!(status, WorkflowStepStatus::Completed, "{run}");
            assert!(out.contains("not found"), "{run}: {out}");
            assert!(
                out.contains(&base.path().display().to_string()),
                "{run}: roots should be listed: {out}"
            );
        }
    }

    #[test]
    fn plain_shell_command_miss_still_runs_as_written() {
        let wd = tempfile::tempdir().unwrap();
        let ctx = NoopRunContext::default().with_working_dir(wd.path());
        let (status, out, _) = exec_with_ctx(ctx, "echo plain-command");
        assert_eq!(status, WorkflowStepStatus::Completed, "out: {out}");
        assert!(out.contains("plain-command"), "out: {out}");
    }

    /// Run `run` as a script step under `ctx` and return the step's rows.
    fn exec_rows(
        ctx: NoopRunContext,
        run: &str,
    ) -> (Result<()>, Vec<crate::types::WorkflowRunStep>) {
        let (persistence, run_id) = make_persistence();
        let mut state =
            crate::test_helpers::make_test_execution_state(persistence.clone(), run_id.clone());
        state.run_ctx = Arc::new(ctx) as Arc<dyn crate::traits::run_context::RunContext>;
        let node = make_node("layered", run);
        let res = execute_script(&mut state, &node, 0);
        (res, persistence.get_steps(&run_id).unwrap())
    }

    #[cfg(unix)]
    #[test]
    fn name_without_ending_runs_a_fallback_py_and_records_it() {
        let wd = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        write_exec(
            base.path(),
            ".conductor/scripts/x.py",
            "#!/bin/sh\necho from-fallback-py\n",
        );
        let ctx = NoopRunContext::default()
            .with_working_dir(wd.path())
            .with_fallback_roots(crate::lookup::FallbackRoots::new([base.path()]).unwrap());
        let (res, steps) = exec_rows(ctx, ".conductor/scripts/x");
        assert!(res.is_ok(), "{res:?}");
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
        assert!(
            step.context_out
                .as_deref()
                .unwrap_or_default()
                .contains("from-fallback-py"),
            "{step:?}"
        );
        let expected = base
            .path()
            .join(".conductor/scripts/x.py")
            .canonicalize()
            .unwrap();
        assert_eq!(
            step.script_file.as_deref(),
            Some(expected.to_string_lossy().as_ref())
        );
        assert_eq!(step.script_layer.as_deref(), Some("fallback:0"));
    }

    #[cfg(unix)]
    #[test]
    fn repo_py_wins_over_fallback_sh() {
        let wd = tempfile::tempdir().unwrap();
        let repo = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        write_exec(
            repo.path(),
            ".conductor/scripts/x.py",
            "#!/bin/sh\necho from-repo-py\n",
        );
        write_exec(
            base.path(),
            ".conductor/scripts/x.sh",
            "#!/bin/sh\necho from-fallback-sh\n",
        );
        let ctx = NoopRunContext::default()
            .with_working_dir(wd.path())
            .with_repo_path(repo.path())
            .with_fallback_roots(crate::lookup::FallbackRoots::new([base.path()]).unwrap());
        let (res, steps) = exec_rows(ctx, ".conductor/scripts/x");
        assert!(res.is_ok(), "{res:?}");
        let out = steps[0].context_out.clone().unwrap_or_default();
        assert!(out.contains("from-repo-py"), "{out}");
        assert!(!out.contains("from-fallback-sh"), "{out}");
        assert_eq!(steps[0].script_layer.as_deref(), Some("repo"));
    }

    #[cfg(unix)]
    #[test]
    fn two_matches_in_one_folder_fail_the_step_naming_both() {
        let wd = tempfile::tempdir().unwrap();
        write_exec(wd.path(), "scripts/x.sh", "#!/bin/sh\necho sh\n");
        write_exec(wd.path(), "scripts/x.py", "#!/bin/sh\necho py\n");
        let ctx = NoopRunContext::default().with_working_dir(wd.path());
        let (res, steps) = exec_rows(ctx, "scripts/x");
        assert!(res.is_err());
        let step = &steps[0];
        assert_ne!(step.status, WorkflowStepStatus::Completed);
        let err = step.result_text.clone().unwrap_or_default();
        assert!(err.contains("x.sh") && err.contains("x.py"), "{err}");
    }

    // ---- extra script endings and RUNKON_SCRIPT_EXTENSIONS (#412) ----

    #[cfg(unix)]
    fn kts_exts() -> crate::dsl::ScriptExtensions {
        crate::dsl::ScriptExtensions::with_extras(["kts"]).unwrap()
    }

    #[cfg(unix)]
    #[test]
    fn an_extra_ending_in_the_run_context_runs_the_file() {
        let wd = tempfile::tempdir().unwrap();
        // The shebang, not the ending, decides the interpreter.
        write_exec(wd.path(), "scripts/x.kts", "#!/bin/sh\necho from-kts\n");
        let ctx = NoopRunContext::default()
            .with_working_dir(wd.path())
            .with_script_extensions(kts_exts());
        let (res, steps) = exec_rows(ctx, "scripts/x");
        assert!(res.is_ok(), "{res:?}");
        let step = &steps[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
        let out = step.context_out.clone().unwrap_or_default();
        assert!(out.contains("from-kts"), "{out}");
        let expected = wd.path().join("scripts/x.kts").canonicalize().unwrap();
        assert_eq!(
            step.script_file.as_deref(),
            Some(expected.to_string_lossy().as_ref())
        );
        assert_eq!(step.script_layer.as_deref(), Some("worktree"));
    }

    #[cfg(unix)]
    #[test]
    fn without_the_extra_ending_the_file_is_not_found() {
        let wd = tempfile::tempdir().unwrap();
        write_exec(wd.path(), "scripts/x.kts", "#!/bin/sh\necho from-kts\n");
        let ctx = NoopRunContext::default().with_working_dir(wd.path());
        let (res, steps) = exec_rows(ctx, "scripts/x");
        assert!(res.is_err());
        let step = &steps[0];
        assert_ne!(step.status, WorkflowStepStatus::Completed);
        let err = step.result_text.clone().unwrap_or_default();
        assert!(err.contains("not found"), "{err}");
        let out = step.context_out.clone().unwrap_or_default();
        assert!(!out.contains("from-kts"), "{out}");
    }

    #[cfg(unix)]
    fn exec_node_with_ctx(
        ctx: NoopRunContext,
        node: &ScriptNode,
    ) -> (Result<()>, Vec<crate::types::WorkflowRunStep>) {
        let (persistence, run_id) = make_persistence();
        let mut state =
            crate::test_helpers::make_test_execution_state(persistence.clone(), run_id.clone());
        state.run_ctx = Arc::new(ctx) as Arc<dyn crate::traits::run_context::RunContext>;
        let res = execute_script(&mut state, node, 0);
        (res, persistence.get_steps(&run_id).unwrap())
    }

    #[cfg(unix)]
    const ECHO_EXTS: &str = "echo \"[$RUNKON_SCRIPT_EXTENSIONS]\"";

    #[cfg(unix)]
    #[test]
    fn every_script_step_sees_the_default_and_extra_endings() {
        let wd = tempfile::tempdir().unwrap();
        let ctx = NoopRunContext::default()
            .with_working_dir(wd.path())
            .with_script_extensions(kts_exts());
        let (res, steps) = exec_rows(ctx, ECHO_EXTS);
        assert!(res.is_ok(), "{res:?}");
        let out = steps[0].context_out.clone().unwrap_or_default();
        let want = format!("[{} kts]", crate::dsl::SCRIPT_ENDINGS.join(" "));
        assert!(out.contains(&want), "want {want} in {out}");
    }

    #[cfg(unix)]
    #[test]
    fn the_default_run_context_gives_the_default_endings() {
        let wd = tempfile::tempdir().unwrap();
        let ctx = NoopRunContext::default().with_working_dir(wd.path());
        let (res, steps) = exec_rows(ctx, ECHO_EXTS);
        assert!(res.is_ok(), "{res:?}");
        let out = steps[0].context_out.clone().unwrap_or_default();
        let want = format!("[{}]", crate::dsl::SCRIPT_ENDINGS.join(" "));
        assert!(out.contains(&want), "want {want} in {out}");
    }

    #[cfg(unix)]
    #[test]
    fn a_steps_env_overrides_the_script_extensions_variable() {
        let wd = tempfile::tempdir().unwrap();
        let ctx = NoopRunContext::default()
            .with_working_dir(wd.path())
            .with_script_extensions(kts_exts());
        let mut node = make_node("layered", ECHO_EXTS);
        node.env
            .insert("RUNKON_SCRIPT_EXTENSIONS".to_string(), "custom".to_string());
        let (res, steps) = exec_node_with_ctx(ctx, &node);
        assert!(res.is_ok(), "{res:?}");
        let out = steps[0].context_out.clone().unwrap_or_default();
        assert!(out.contains("[custom]"), "{out}");
        assert!(!out.contains("kts"), "{out}");
    }

    #[test]
    fn shell_command_records_no_script() {
        let wd = tempfile::tempdir().unwrap();
        let ctx = NoopRunContext::default().with_working_dir(wd.path());
        let (res, steps) = exec_rows(ctx, "echo plain-command");
        assert!(res.is_ok(), "{res:?}");
        assert_eq!(steps[0].script_file, None);
        assert_eq!(steps[0].script_layer, None);
    }

    #[cfg(unix)]
    #[test]
    fn worktree_name_with_ending_records_the_worktree_file() {
        let wd = tempfile::tempdir().unwrap();
        write_exec(wd.path(), "scripts/x.sh", "#!/bin/sh\necho from-worktree\n");
        let ctx = NoopRunContext::default().with_working_dir(wd.path());
        let (res, steps) = exec_rows(ctx, "scripts/x.sh");
        assert!(res.is_ok(), "{res:?}");
        let step = &steps[0];
        assert!(step
            .context_out
            .as_deref()
            .unwrap_or_default()
            .contains("from-worktree"));
        let expected = wd.path().join("scripts/x.sh");
        assert_eq!(
            step.script_file.as_deref(),
            Some(expected.to_string_lossy().as_ref())
        );
        assert_eq!(step.script_layer.as_deref(), Some("worktree"));
    }

    #[cfg(unix)]
    #[test]
    fn exact_extensionless_worktree_file_runs_and_is_recorded() {
        let wd = tempfile::tempdir().unwrap();
        write_exec(wd.path(), "scripts/x", "#!/bin/sh\necho from-exact\n");
        write_exec(wd.path(), "scripts/x.py", "#!/bin/sh\necho from-py\n");
        let ctx = NoopRunContext::default().with_working_dir(wd.path());
        let (res, steps) = exec_rows(ctx, "scripts/x");
        assert!(res.is_ok(), "{res:?}");
        let step = &steps[0];
        let out = step.context_out.clone().unwrap_or_default();
        assert!(out.contains("from-exact"), "{out}");
        assert!(!out.contains("from-py"), "{out}");
        let expected = wd.path().join("scripts/x");
        assert_eq!(
            step.script_file.as_deref(),
            Some(expected.to_string_lossy().as_ref())
        );
        assert_eq!(step.script_layer.as_deref(), Some("worktree"));
    }

    #[cfg(unix)]
    #[test]
    fn absolute_command_records_no_script() {
        let wd = tempfile::tempdir().unwrap();
        let ctx = NoopRunContext::default().with_working_dir(wd.path());
        let (res, steps) = exec_rows(ctx, "/bin/echo");
        assert!(res.is_ok(), "{res:?}");
        assert_eq!(steps[0].script_file, None);
        assert_eq!(steps[0].script_layer, None);
    }

    #[test]
    fn looks_like_script_path_classification() {
        use crate::dsl::looks_like_script_path;
        for yes in ["x.sh", "a/b", "tools/run.py", "./x"] {
            assert!(looks_like_script_path(yes), "{yes}");
        }
        for no in [
            "make",
            "python3.11",
            "echo hi",
            "/bin/sh",
            "../x.sh",
            "a|b",
            "",
            "$HOME/x.sh",
        ] {
            assert!(!looks_like_script_path(no), "{no}");
        }
    }

    #[test]
    fn parse_stop_marker_reads_the_last_non_empty_stderr_line() {
        assert_eq!(
            parse_stop_marker("working\nFLOW_STOP: PR not ready\n"),
            Some("PR not ready".to_string())
        );
        assert_eq!(
            parse_stop_marker("FLOW_STOP:   spaced out  \n\n  \n"),
            Some("spaced out".to_string())
        );
        assert_eq!(parse_stop_marker("FLOW_STOP:\n"), Some(String::new()));
        assert_eq!(parse_stop_marker("FLOW_STOP: early\nthen a crash\n"), None);
        assert_eq!(parse_stop_marker(""), None);
        assert_eq!(parse_stop_marker("plain error\n"), None);
    }

    #[test]
    fn script_with_stop_marker_stops_the_run() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let node = make_node("check", "echo 'FLOW_STOP: PR not ready' >&2; exit 1");

        let err = execute_script(&mut state, &node, 0).unwrap_err();
        match err {
            EngineError::Stopped(cause) => {
                assert_eq!(cause.reason, "PR not ready");
                assert_eq!(cause.step_name.as_deref(), Some("check"));
            }
            other => panic!("expected Stopped, got {other:?}"),
        }
        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].status, WorkflowStepStatus::Stopped);
        assert_eq!(steps[0].step_error.as_deref(), Some("PR not ready"));
        assert_eq!(
            state.step_results["check"].status,
            WorkflowStepStatus::Stopped
        );
        assert!(state.all_succeeded, "a stop is not a failure");
    }

    #[test]
    fn stop_marker_with_empty_reason_gets_a_default() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id);
        let node = make_node("check", "echo 'FLOW_STOP:' >&2; exit 2");
        match execute_script(&mut state, &node, 0).unwrap_err() {
            EngineError::Stopped(cause) => assert_eq!(cause.reason, "Script 'check' stopped"),
            other => panic!("expected Stopped, got {other:?}"),
        }
    }

    #[test]
    fn stop_is_not_retried() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let mut node = make_node("check", "echo 'FLOW_STOP: no' >&2; exit 1");
        node.retries = 2;
        assert!(matches!(
            execute_script(&mut state, &node, 0),
            Err(EngineError::Stopped(_))
        ));
        assert_eq!(attempts(&persistence, &run_id).len(), 1);
    }

    #[test]
    fn stop_ignores_on_fail_continue() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id);
        let mut node = make_node("check", "echo 'FLOW_STOP: no' >&2; exit 1");
        node.on_fail = Some(crate::dsl::OnFail::Continue);
        assert!(matches!(
            execute_script(&mut state, &node, 0),
            Err(EngineError::Stopped(_))
        ));
    }

    #[test]
    fn stop_marker_on_zero_exit_succeeds() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let node = make_node("check", "echo 'FLOW_STOP: ignored' >&2; exit 0");
        execute_script(&mut state, &node, 0).unwrap();
        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Completed);
    }

    #[test]
    fn non_zero_exit_without_marker_still_fails() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let node = make_node(
            "check",
            "echo 'FLOW_STOP: not last' >&2; echo boom >&2; exit 1",
        );
        let err = execute_script(&mut state, &node, 0).unwrap_err();
        assert!(matches!(err, EngineError::Workflow(_)), "got {err:?}");
        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
    }

    #[test]
    fn stop_marker_on_stdout_does_not_stop() {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let node = make_node("check", "echo 'FLOW_STOP: stdout'; exit 1");
        let err = execute_script(&mut state, &node, 0).unwrap_err();
        assert!(matches!(err, EngineError::Workflow(_)), "got {err:?}");
    }

    // ---- Values too large for one environment string ----

    /// A state whose working directory is its own, not the system temp directory that
    /// holds the step's private directory for large values.
    fn state_in(work: &Path) -> (Arc<InMemoryWorkflowPersistence>, String, ExecutionState) {
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        state.run_ctx = Arc::new(NoopRunContext::default().with_working_dir(work.to_path_buf()))
            as Arc<dyn crate::traits::run_context::RunContext>;
        (persistence, run_id, state)
    }

    /// `n` bytes of lines, ending in a newline when `n` is a multiple of 10.
    fn big_value(n: usize) -> String {
        let mut v = "abcdefghi\n".repeat(n / 10 + 1);
        v.truncate(n);
        v
    }

    /// A script that reports what it saw of `var` in `$OUT`: `path` holds `${var}_FILE`
    /// (written whole, so a reader never sees half of it), `copy` a copy of that file,
    /// `unset` exists when `var` is unset, and `val` holds `var` when it is set.
    fn report(var: &str) -> String {
        format!(
            r#"printf %s "${{{var}_FILE-}}" > "$OUT/path.tmp"; mv "$OUT/path.tmp" "$OUT/path"; if [ -n "${{{var}_FILE-}}" ]; then cp "${var}_FILE" "$OUT/copy"; fi; if [ -z "${{{var}+x}}" ]; then echo unset > "$OUT/unset"; else printf %s "${var}" > "$OUT/val"; fi"#
        )
    }

    fn node_with_env(name: &str, run: &str, env: &[(&str, &str)]) -> ScriptNode {
        let mut node = make_node(name, run);
        node.env = env
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        node
    }

    fn out_str(out: &Path) -> String {
        out.to_string_lossy().into_owned()
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_300k_env_value_goes_to_a_file() {
        let (work, out) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (_p, run_id, mut state) = state_in(work.path());
        let value = big_value(300_000);
        assert!(value.ends_with('\n'));
        let node = node_with_env(
            "big",
            &report("BIG"),
            &[("BIG", &value), ("OUT", &out_str(out.path()))],
        );
        execute_script(&mut state, &node, 0).unwrap();
        let steps = state.persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Completed);
        assert!(out.path().join("unset").exists(), "BIG must be unset");
        assert_eq!(
            std::fs::read(out.path().join("copy")).unwrap(),
            value.as_bytes()
        );
        let path = std::fs::read_to_string(out.path().join("path")).unwrap();
        assert!(Path::new(&path).is_absolute(), "{path}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_longest_value_that_fits_is_passed_and_one_more_byte_spills() {
        let limit = super::super::script_env::single_string_limit().unwrap();
        let fits = "a".repeat(limit - "BIG".len() - 2);

        let (work, out) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (_p, _run_id, mut state) = state_in(work.path());
        let node = node_with_env(
            "fits",
            &report("BIG"),
            &[("BIG", &fits), ("OUT", &out_str(out.path()))],
        );
        execute_script(&mut state, &node, 0).unwrap();
        assert_eq!(
            std::fs::read_to_string(out.path().join("val")).unwrap(),
            fits
        );
        assert_eq!(
            std::fs::read_to_string(out.path().join("path")).unwrap(),
            "",
            "BIG_FILE must be unset"
        );

        let over = format!("{fits}a");
        let (work, out) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (_p, _run_id, mut state) = state_in(work.path());
        let node = node_with_env(
            "over",
            &report("BIG"),
            &[("BIG", &over), ("OUT", &out_str(out.path()))],
        );
        execute_script(&mut state, &node, 0).unwrap();
        assert!(out.path().join("unset").exists(), "BIG must be unset");
        assert_eq!(
            std::fs::read_to_string(out.path().join("copy")).unwrap(),
            over
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_too_large_workflow_input_goes_to_flow_input_file() {
        let (work, out) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (_p, run_id, mut state) = state_in(work.path());
        let value = big_value(300_000);
        state.inputs.insert("big".to_string(), value.clone());
        let node = node_with_env(
            "input",
            &report("FLOW_BIG"),
            &[("OUT", &out_str(out.path()))],
        );
        execute_script(&mut state, &node, 0).unwrap();
        let steps = state.persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Completed);
        assert!(out.path().join("unset").exists(), "FLOW_BIG must be unset");
        assert_eq!(
            std::fs::read(out.path().join("copy")).unwrap(),
            value.as_bytes()
        );
    }

    /// Wait for the script to write the path of its file to `$OUT/path`.
    #[cfg(target_os = "linux")]
    fn wait_for_path(out: &Path) -> std::path::PathBuf {
        let file = out.join("path");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(p) = std::fs::read_to_string(&file) {
                if !p.is_empty() {
                    return std::path::PathBuf::from(p);
                }
            }
            assert!(Instant::now() < deadline, "the script never wrote its path");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[cfg(target_os = "linux")]
    fn mode_of(p: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(p).unwrap().permissions().mode() & 0o777
    }

    /// Run a step with a 300,000-byte `BIG` that ends as `outcome` (after `tail` runs),
    /// and check that the file was outside the working directory and that the file and
    /// its directory are gone once the step has ended. With `cancel`, the step is
    /// cancelled through the token once it has written its path, after the modes are
    /// checked while it runs. Returns the step's result.
    #[cfg(target_os = "linux")]
    fn spilled_file_is_removed_after(tail: &str, timeout: Option<u64>, cancel: bool) -> Result<()> {
        let (work, out) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (_p, _run_id, mut state) = state_in(work.path());
        let run = format!(
            r#"{}; stat -c '%a' "$BIG_FILE" "$(dirname "$BIG_FILE")" | tr '\n' ' ' > "$OUT/modes"; {tail}"#,
            report("BIG")
        );
        let value = big_value(300_000);
        let mut node = node_with_env(
            "cleanup",
            &run,
            &[("BIG", &value), ("OUT", &out_str(out.path()))],
        );
        node.timeout = timeout.or(Some(60));
        let checker = cancel.then(|| {
            let token = state.cancellation.clone();
            let out = out.path().to_path_buf();
            std::thread::spawn(move || {
                let file = wait_for_path(&out);
                assert_eq!(mode_of(file.parent().unwrap()), 0o700);
                assert_eq!(mode_of(&file), 0o600);
                token.cancel(crate::cancellation_reason::CancellationReason::Timeout);
            })
        });
        let result = execute_script(&mut state, &node, 0);
        if let Some(checker) = checker {
            checker.join().unwrap();
        }

        let file = wait_for_path(out.path());
        let dir = file.parent().unwrap().to_path_buf();
        let canonical_work = work.path().canonicalize().unwrap();
        assert!(!file.starts_with(work.path()), "{}", file.display());
        assert!(!file.starts_with(&canonical_work), "{}", file.display());
        assert!(!file.exists(), "the file is removed: {}", file.display());
        assert!(!dir.exists(), "its directory is removed: {}", dir.display());
        // A cancel may come before the script has written its modes; they were checked
        // from here while it ran.
        if !cancel {
            let modes = std::fs::read_to_string(out.path().join("modes")).unwrap();
            assert_eq!(modes.trim(), "600 700");
        }
        result
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_file_is_private_outside_the_working_dir_and_removed_when_the_step_passes() {
        spilled_file_is_removed_after("exit 0", None, false).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_file_is_removed_when_the_step_fails() {
        assert!(spilled_file_is_removed_after("exit 1", None, false).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_file_is_removed_when_the_step_times_out() {
        let started = Instant::now();
        assert!(spilled_file_is_removed_after("sleep 5", Some(1), false).is_err());
        assert!(started.elapsed() < Duration::from_secs(5), "it timed out");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_file_is_removed_when_the_step_is_cancelled() {
        let result = spilled_file_is_removed_after("sleep 600", None, true);
        assert!(
            matches!(result, Err(EngineError::Cancelled(_))),
            "expected a cancel, got {result:?}"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_retry_can_read_the_file_too() {
        let (work, out) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (persistence, run_id, mut state) = state_in(work.path());
        let value = big_value(300_000);
        std::fs::write(out.path().join("expected"), &value).unwrap();
        let run = r#"echo "$BIG_FILE" >> "$OUT/paths"; if [ -f "$OUT/once" ]; then cmp -s "$BIG_FILE" "$OUT/expected" || exit 3; echo ok; else touch "$OUT/once"; exit 1; fi"#;
        let mut node = node_with_env(
            "retry",
            run,
            &[("BIG", &value), ("OUT", &out_str(out.path()))],
        );
        node.retries = 1;
        execute_script(&mut state, &node, 0).unwrap();
        let steps = attempts(&persistence, &run_id);
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        assert_eq!(steps[1].status, WorkflowStepStatus::Completed);
        let paths = std::fs::read_to_string(out.path().join("paths")).unwrap();
        let paths: Vec<&str> = paths.lines().collect();
        assert_eq!(paths.len(), 2, "{paths:?}");
        assert_eq!(paths[0], paths[1], "both attempts see the same file");
        assert!(!Path::new(paths[0]).exists(), "removed after the step");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_step_that_sets_name_file_fails_before_it_starts() {
        let (work, out) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (persistence, run_id, mut state) = state_in(work.path());
        let value = big_value(300_000);
        let node = node_with_env(
            "collide",
            r#"touch "$OUT/marker""#,
            &[
                ("BIG", &value),
                ("BIG_FILE", "mine"),
                ("OUT", &out_str(out.path())),
            ],
        );
        assert!(execute_script(&mut state, &node, 0).is_err());
        let steps = attempts(&persistence, &run_id);
        assert_eq!(steps.len(), 1, "not retried");
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        let result = steps[0].result_text.as_deref().unwrap_or("");
        assert!(result.contains("variable BIG "), "{result}");
        assert!(result.contains("BIG_FILE"), "{result}");
        assert!(
            !result.contains("abcdefghi"),
            "no value in the error: {result}"
        );
        assert!(!out.path().join("marker").exists(), "the script never ran");
    }

    /// A provider that sets a `PATH` too large for one environment string.
    #[cfg(target_os = "linux")]
    struct HugePathProvider;

    #[cfg(target_os = "linux")]
    impl crate::traits::script_env_provider::ScriptEnvProvider for HugePathProvider {
        fn env(
            &self,
            _ctx: &dyn crate::traits::run_context::RunContext,
            _as_identity: Option<&str>,
        ) -> HashMap<String, String> {
            HashMap::from([(
                "PATH".to_string(),
                format!("/bin:/usr/bin:{}", "p".repeat(200_000)),
            )])
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_too_large_sensitive_var_fails_the_step() {
        let (work, out) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (persistence, run_id, mut state) = state_in(work.path());
        state.script_env_provider = Arc::new(HugePathProvider);
        let node = node_with_env(
            "sensitive",
            r#"touch "$OUT/marker""#,
            &[("OUT", &out_str(out.path()))],
        );
        assert!(execute_script(&mut state, &node, 0).is_err());
        let steps = attempts(&persistence, &run_id);
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        let result = steps[0].result_text.as_deref().unwrap_or("");
        assert!(result.contains("variable PATH "), "{result}");
        assert!(!result.contains("ppppp"), "no value in the error: {result}");
        assert!(!out.path().join("marker").exists(), "the script never ran");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_environment_over_the_total_limit_names_the_largest_variable() {
        let (work, _out) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (persistence, run_id, mut state) = state_in(work.path());
        let marker = |n: usize| {
            let mut v = "TOTALMARKER".repeat(n / 11 + 1);
            v.truncate(n);
            v
        };
        let mut node = make_node("total", "echo ran");
        // 80 × 120,000 bytes is over the kernel's total cap of at most 6 MB, while each
        // string is under the limit for one.
        for i in 0..80 {
            node.env.insert(format!("RK_TOTAL_{i:02}"), marker(120_000));
        }
        node.env.insert("BIGGEST".to_string(), marker(130_000));
        assert!(execute_script(&mut state, &node, 0).is_err());
        let steps = attempts(&persistence, &run_id);
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        let result = steps[0].result_text.as_deref().unwrap_or("");
        assert!(result.contains("Argument list too long"), "{result}");
        assert!(result.contains("BIGGEST (130000 bytes)"), "{result}");
        assert!(!result.contains("TOTALMARKER"), "no value in the error");
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    #[test]
    fn on_other_systems_a_large_value_is_passed_as_is() {
        let (work, out) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (_p, run_id, mut state) = state_in(work.path());
        let value = big_value(300_000);
        let node = node_with_env(
            "big",
            &report("BIG"),
            &[("BIG", &value), ("OUT", &out_str(out.path()))],
        );
        execute_script(&mut state, &node, 0).unwrap();
        let steps = state.persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Completed);
        assert_eq!(
            std::fs::read(out.path().join("val")).unwrap(),
            value.as_bytes()
        );
        assert_eq!(
            std::fs::read_to_string(out.path().join("path")).unwrap(),
            "",
            "BIG_FILE must be unset"
        );
    }

    // ---- The events channel (#482) ----

    /// The time `2026-12-31T18:02:<secs>Z`.
    fn ev_at(secs: u32) -> String {
        format!("2026-12-31T18:02:{secs:02}Z")
    }

    fn ev_time(secs: u32) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339(&ev_at(secs))
            .unwrap()
            .with_timezone(&chrono::Utc)
    }

    /// A shell command that appends the line `json` to the step's events file.
    fn emit(json: &str) -> String {
        format!(r#"printf '%s\n' '{json}' >> "$RUNKON_EVENTS_FILE""#)
    }

    fn ev_progress(doing: &str) -> String {
        format!(
            r#"{{"at":"{}","kind":"progress","doing":"{doing}","done":null,"total":null}}"#,
            ev_at(0)
        )
    }

    fn ev_person(message: &str, secs: u32) -> String {
        format!(
            r#"{{"at":"{}","kind":"wait_person","message":"{message}"}}"#,
            ev_at(secs)
        )
    }

    fn ev_quiet(message: &str, secs: u32, until: Option<u32>) -> String {
        let until = until.map_or("null".to_string(), |u| format!("\"{}\"", ev_at(u)));
        format!(
            r#"{{"at":"{}","kind":"wait_quiet","message":"{message}","until":{until}}}"#,
            ev_at(secs)
        )
    }

    fn ev_clear() -> String {
        format!(r#"{{"at":"{}","kind":"wait_clear"}}"#, ev_at(0))
    }

    fn person(message: &str, secs: u32) -> ScriptWait {
        ScriptWait::Person {
            message: message.to_string(),
            since_at: ev_time(secs),
        }
    }

    fn quiet(message: &str, secs: u32, until: Option<u32>) -> ScriptWait {
        ScriptWait::Quiet {
            message: message.to_string(),
            since_at: ev_time(secs),
            until: until.map(ev_time),
        }
    }

    /// The `StepWaitChanged` events of the sink, in order.
    fn wait_events(sink: &crate::test_helpers::VecSink) -> Vec<Option<ScriptWait>> {
        sink.collected()
            .into_iter()
            .filter_map(|e| match e.event {
                crate::events::EngineEvent::StepWaitChanged { wait, .. } => Some(wait),
                _ => None,
            })
            .collect()
    }

    /// The progress, wait and completion events of the sink, in order, as text.
    fn live_events(sink: &crate::test_helpers::VecSink) -> Vec<String> {
        use crate::events::EngineEvent as E;
        sink.collected()
            .into_iter()
            .filter_map(|e| match e.event {
                E::StepProgress { progress, .. } => Some(format!("progress {}", progress.doing)),
                E::StepWaitChanged { wait: None, .. } => Some("wait none".to_string()),
                E::StepWaitChanged { wait: Some(w), .. } => Some(format!("wait {}", w.message())),
                E::StepCompleted { .. } => Some("completed".to_string()),
                _ => None,
            })
            .collect()
    }

    /// Run `script` as step `name` with a 100 ms progress interval on a counting store
    /// with a log directory, calling `watch` on the step's rows every 20 ms while it runs.
    /// Returns the store, the run, the sink, whether `watch` ever returned true, and the
    /// step's result.
    fn run_watched(
        name: &str,
        script: &str,
        watch: impl Fn(&[crate::types::WorkflowRunStep]) -> bool + Send + 'static,
    ) -> (
        Arc<crate::test_helpers::CountingPersistence>,
        String,
        Arc<crate::test_helpers::VecSink>,
        bool,
        Result<()>,
        tempfile::TempDir,
    ) {
        TEST_PROGRESS_INTERVAL.with(|c| c.set(Some(Duration::from_millis(100))));
        let dir = tempfile::tempdir().unwrap();
        let (cp, run_id, mut state, sink) = counting_state(&dir);
        let poller = {
            let (cp, run_id) = (Arc::clone(&cp), run_id.clone());
            Poller::spawn(move || watch(&cp.get_steps(&run_id).unwrap()))
        };
        let mut node = make_node(name, script);
        node.timeout = Some(30);
        let result = execute_script(&mut state, &node, 0);
        let seen = poller.stop();
        TEST_PROGRESS_INTERVAL.with(|c| c.set(None));
        (cp, run_id, sink, seen, result, dir)
    }

    #[test]
    fn progress_and_waits_reach_the_host_in_order_while_the_step_runs() {
        let script = [
            emit(&ev_progress("a")),
            "sleep 0.4".to_string(),
            emit(&ev_person("look", 1)),
            "sleep 0.4".to_string(),
            emit(&ev_progress("b")),
            "sleep 0.4".to_string(),
            emit(&ev_clear()),
            "sleep 0.4".to_string(),
        ]
        .join("; ");
        let (cp, run_id, sink, seen, result, _dir) = run_watched("ordered", &script, |steps| {
            steps.iter().any(|s| {
                s.status == WorkflowStepStatus::Running && s.script_wait == Some(person("look", 1))
            })
        });
        result.unwrap();
        assert!(seen, "the wait was on the running row");
        assert_eq!(
            live_events(&sink),
            [
                "progress a",
                "wait look",
                "progress b",
                "wait none",
                "completed"
            ]
        );
        let step = &cp.get_steps(&run_id).unwrap()[0];
        assert_eq!(step.progress, Some(progress("b", None, None)));
        assert_eq!(step.script_wait, None);
    }

    #[test]
    fn a_person_wait_keeps_the_step_running() {
        let script = format!("{}; sleep 1", emit(&ev_person("look", 1)));
        let (cp, run_id, sink, seen, result, _dir) = run_watched("waits", &script, |steps| {
            steps.iter().any(|s| {
                s.status == WorkflowStepStatus::Running && s.script_wait == Some(person("look", 1))
            })
        });
        result.unwrap();
        assert!(seen, "the step stayed running with its wait");
        let step = &cp.get_steps(&run_id).unwrap()[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
        assert_eq!(wait_events(&sink), [Some(person("look", 1)), None]);
    }

    #[test]
    fn the_wait_is_gone_after_the_script_clears_it() {
        let script = format!(
            "{}; sleep 0.4; {}; sleep 0.6",
            emit(&ev_person("look", 1)),
            emit(&ev_clear())
        );
        let saw_wait = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw = Arc::clone(&saw_wait);
        let (_cp, _run_id, sink, seen, result, _dir) =
            run_watched("clears", &script, move |steps| {
                let running = steps
                    .iter()
                    .find(|s| s.status == WorkflowStepStatus::Running);
                match running {
                    Some(s) if s.script_wait.is_some() => {
                        saw.store(true, std::sync::atomic::Ordering::Relaxed);
                        false
                    }
                    // Cleared while the step still runs.
                    Some(_) => saw.load(std::sync::atomic::Ordering::Relaxed),
                    None => false,
                }
            });
        result.unwrap();
        assert!(
            seen,
            "the running row lost its wait once the script cleared it"
        );
        assert_eq!(wait_events(&sink), [Some(person("look", 1)), None]);
    }

    #[test]
    fn the_wait_is_gone_after_the_step_ends() {
        for (exit, status) in [
            ("exit 0", WorkflowStepStatus::Completed),
            ("exit 1", WorkflowStepStatus::Failed),
        ] {
            let script = format!("{}; sleep 0.4; {exit}", emit(&ev_person("look", 1)));
            let (cp, run_id, sink, _, _, _dir) = run_watched("ends", &script, |_| false);
            let step = &cp.get_steps(&run_id).unwrap()[0];
            assert_eq!(step.status, status);
            assert_eq!(step.script_wait, None);
            assert_eq!(wait_events(&sink), [Some(person("look", 1)), None]);
            let events = live_events(&sink);
            let none = events.iter().position(|e| e == "wait none").unwrap();
            let completed = events.iter().position(|e| e == "completed").unwrap();
            assert!(none < completed, "{events:?}");
            let last_write = cp.progress_writes().pop().unwrap();
            assert_eq!(last_write.script_wait, None, "the last write clears it");
        }
    }

    #[test]
    fn a_retry_starts_without_a_wait() {
        let marker = marker_path("wait");
        let _ = std::fs::remove_file(&marker);
        let script = format!(
            "if [ -f '{marker}' ]; then sleep 0.6; else touch '{marker}'; {}; sleep 0.4; exit 1; fi",
            emit(&ev_person("look", 1))
        );
        TEST_PROGRESS_INTERVAL.with(|c| c.set(Some(Duration::from_millis(100))));
        let (persistence, run_id) = make_persistence();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone());
        let poller = {
            let (p, run_id) = (Arc::clone(&persistence), run_id.clone());
            Poller::spawn(move || {
                p.get_steps(&run_id).unwrap().iter().any(|s| {
                    s.retry_count == 1
                        && s.status == WorkflowStepStatus::Running
                        && s.script_wait.is_some()
                })
            })
        };
        let mut node = make_node("again", &script);
        node.retries = 1;
        execute_script(&mut state, &node, 0).unwrap();
        let retry_had_a_wait = poller.stop();
        TEST_PROGRESS_INTERVAL.with(|c| c.set(None));
        let _ = std::fs::remove_file(&marker);

        assert!(!retry_had_a_wait, "the retry's row never had a wait");
        let steps = attempts(&persistence, &run_id);
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        assert_eq!(steps[1].status, WorkflowStepStatus::Completed);
        assert!(steps.iter().all(|s| s.script_wait.is_none()));
    }

    #[test]
    fn progress_after_a_wait_leaves_the_wait() {
        let script = format!(
            "{}; sleep 0.3; {}; sleep 0.8",
            emit(&ev_person("look", 1)),
            emit(&ev_progress("still running"))
        );
        let (cp, _run_id, sink, seen, result, _dir) = run_watched("busy", &script, |steps| {
            steps.iter().any(|s| {
                s.status == WorkflowStepStatus::Running
                    && s.progress == Some(progress("still running", None, None))
                    && s.script_wait == Some(person("look", 1))
            })
        });
        result.unwrap();
        assert!(seen, "the row had the new progress and the same wait");
        assert_eq!(wait_events(&sink), [Some(person("look", 1)), None]);
        let writes = cp.progress_writes();
        let with_progress = writes
            .iter()
            .find(|w| w.progress == Some(progress("still running", None, None)))
            .unwrap();
        assert_eq!(with_progress.script_wait, Some(person("look", 1)));
    }

    #[test]
    fn the_same_wait_ten_times_is_one_change() {
        let mut parts: Vec<String> = (0..10)
            .map(|i| format!("{}; sleep 0.05", emit(&ev_person("look", i))))
            .collect();
        parts.push("sleep 0.3".to_string());
        parts.push(emit(&ev_person("look again", 20)));
        parts.push("sleep 0.3".to_string());
        let (cp, run_id, sink, _, result, _dir) =
            run_watched("repeats", &parts.join("; "), |_| false);
        result.unwrap();
        assert_eq!(
            wait_events(&sink),
            [
                Some(person("look", 0)),
                Some(person("look again", 20)),
                None
            ],
            "since_at is the first event's time"
        );
        // Every write of the first wait kept its first `since_at`.
        assert!(cp
            .progress_writes()
            .iter()
            .filter_map(|w| w.script_wait.as_ref())
            .filter(|w| w.message() == "look")
            .all(|w| w.since_at() == ev_time(0)));
        assert_eq!(cp.get_steps(&run_id).unwrap()[0].script_wait, None);
    }

    #[test]
    fn a_quiet_wait_with_and_without_until() {
        let script = format!(
            "{}; sleep 0.4; {}; sleep 0.4",
            emit(&ev_quiet("CI checks", 1, Some(30))),
            emit(&ev_quiet("CI checks", 2, None))
        );
        let seen_with = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let with = Arc::clone(&seen_with);
        let (_cp, _run_id, sink, seen_without, result, _dir) =
            run_watched("quiet", &script, move |steps| {
                let wait = steps
                    .iter()
                    .find(|s| s.status == WorkflowStepStatus::Running)
                    .and_then(|s| s.script_wait.clone());
                if wait == Some(quiet("CI checks", 1, Some(30))) {
                    with.store(true, std::sync::atomic::Ordering::Relaxed);
                }
                wait == Some(quiet("CI checks", 2, None))
            });
        result.unwrap();
        assert!(seen_with.load(std::sync::atomic::Ordering::Relaxed));
        assert!(seen_without, "a new until is a new wait");
        assert_eq!(
            wait_events(&sink),
            [
                Some(quiet("CI checks", 1, Some(30))),
                Some(quiet("CI checks", 2, None)),
                None
            ]
        );
    }

    #[test]
    fn events_never_reach_the_log_and_stdout_events_are_log_text() {
        let on_stdout = ev_person("on stdout", 1);
        let on_stderr = ev_person("on stderr", 1);
        let script = format!(
            "printf '%s\\n' '{on_stdout}'; printf '%s\\n' '{on_stderr}' >&2; {}; {}; sleep 0.3",
            emit(&ev_progress("in the file")),
            emit(&ev_person("in the file", 1)),
        );
        let (cp, run_id, sink, _, result, dir) = run_watched("logged", &script, |_| false);
        result.unwrap();
        let log = logs_in(dir.path());
        assert!(log.contains(&on_stdout), "{log}");
        assert!(log.contains(&on_stderr), "{log}");
        assert!(!log.contains("in the file"), "{log}");
        assert_eq!(wait_events(&sink), [Some(person("in the file", 1)), None]);
        let step = &cp.get_steps(&run_id).unwrap()[0];
        assert_eq!(step.progress, Some(progress("in the file", None, None)));
        assert!(step.context_out.as_deref().unwrap().contains("on stdout"));
    }

    #[test]
    fn malformed_oversized_and_unfinished_events_never_fail_the_step() {
        let script = format!(
            r#"{}; {}; printf '{{"at":"{}","kind":"progress","doing":"%s"}}\n' "$(head -c 5000 /dev/zero | tr '\0' a)" >> "$RUNKON_EVENTS_FILE"; {}; printf '{{"at":"' >> "$RUNKON_EVENTS_FILE""#,
            emit("not an event"),
            emit(&ev_progress("valid")),
            ev_at(0),
            emit(&ev_progress("last valid")),
        );
        let (cp, run_id, _sink, _, result, _dir) = run_watched("odd", &script, |_| false);
        result.unwrap();
        let step = &cp.get_steps(&run_id).unwrap()[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
        assert_eq!(step.progress, Some(progress("last valid", None, None)));
        let log = std::fs::read_to_string(step.output_file.as_ref().unwrap()).unwrap();
        let notes: Vec<&str> = log.lines().filter(|l| l.contains("left out")).collect();
        assert_eq!(notes.len(), 1, "one line: {log}");
        // The malformed, the oversized and the unfinished event. Should the shell write the
        // oversized line in two parts and a read fall between them, its second part is left
        // out as well.
        let rest = notes[0]
            .strip_prefix("[runkon] left out ")
            .unwrap_or_else(|| panic!("{log}"));
        assert!(
            rest.starts_with("3 events ") || rest.starts_with("4 events "),
            "{log}"
        );
        assert!(
            rest.contains(
                " events from RUNKON_EVENTS_FILE; the first, at byte 0, was malformed: not JSON"
            ),
            "{log}"
        );
    }

    #[test]
    fn ten_thousand_progress_events_cause_few_writes() {
        // An hour: only the first change, the person wait and the end write.
        TEST_PROGRESS_INTERVAL.with(|c| c.set(Some(Duration::from_secs(3600))));
        let dir = tempfile::tempdir().unwrap();
        let (cp, run_id, mut state, sink) = counting_state(&dir);
        let script = r#"awk 'BEGIN { for (i = 1; i <= 10000; i++) { printf "{\"at\":\"2026-12-31T18:02:11Z\",\"kind\":\"progress\",\"doing\":\"step %d\",\"done\":%d,\"total\":10000}\n", i, i; if (i == 5000) printf "{\"at\":\"2026-12-31T18:02:11Z\",\"kind\":\"wait_person\",\"message\":\"look\"}\n" } }' >> "$RUNKON_EVENTS_FILE"; sleep 0.3"#;
        let started = Instant::now();
        execute_script(&mut state, &make_node("burst", script), 0).unwrap();
        TEST_PROGRESS_INTERVAL.with(|c| c.set(None));
        assert!(started.elapsed() < Duration::from_secs(10));

        let last = progress("step 10000", Some(10000), Some(10000));
        let writes: Vec<_> = cp
            .progress_writes()
            .into_iter()
            .filter(|w| w.progress.is_some())
            .collect();
        assert!(writes.len() <= 4, "{} progress writes", writes.len());
        let look = ScriptWait::Person {
            message: "look".to_string(),
            since_at: chrono::DateTime::parse_from_rfc3339("2026-12-31T18:02:11Z")
                .unwrap()
                .with_timezone(&chrono::Utc),
        };
        assert!(
            writes.iter().any(|w| w.script_wait.as_ref() == Some(&look)),
            "the wait among them was stored"
        );
        assert_eq!(writes.last().unwrap().progress.as_ref(), Some(&last));
        let step = &cp.get_steps(&run_id).unwrap()[0];
        assert_eq!(step.progress.as_ref(), Some(&last));
        assert_eq!(progress_events(&sink).last(), Some(&last));
        assert_eq!(wait_events(&sink), [Some(look), None]);
    }

    #[cfg(unix)]
    #[test]
    fn endless_events_keep_the_files_under_a_fixed_size() {
        const LIMIT: u64 = 1024 * 1024;
        super::super::script_events::tests::TEST_EVENTS_FILE_CAP.with(|c| c.set(Some(64 * 1024)));
        let dir = tempfile::tempdir().unwrap();
        let out = tempfile::tempdir().unwrap();
        let (cp, run_id, mut state, _sink) = counting_state(&dir);
        let largest = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let rotated = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let poller = {
            let (largest, rotated) = (Arc::clone(&largest), Arc::clone(&rotated));
            let dir_file = out.path().join("dir");
            Poller::spawn(move || {
                let Ok(events_dir) = std::fs::read_to_string(&dir_file) else {
                    return false;
                };
                let mut total = 0;
                for e in std::fs::read_dir(events_dir.trim())
                    .into_iter()
                    .flatten()
                    .flatten()
                {
                    if e.file_name().to_string_lossy().ends_with(".1") {
                        rotated.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                    total += e.metadata().map(|m| m.len()).unwrap_or(0);
                }
                largest.fetch_max(total, std::sync::atomic::Ordering::Relaxed);
                false
            })
        };
        // How much it writes mustn't depend on the machine. The pause after every 100 events
        // (about 7 KB) keeps a fast one from filling the files between two polls. `last` is
        // appended to and never truncated: ext4 writes a truncated file to the disk when it is
        // closed, which made the script too slow for a single rotation on a slow disk.
        let script = format!(
            r#"OUT='{out}'; dirname "$RUNKON_EVENTS_FILE" > "$OUT/dir.tmp"; mv "$OUT/dir.tmp" "$OUT/dir"; {}; i=0; while :; do i=$((i+1)); printf '{{"at":"2026-12-31T18:02:11Z","kind":"progress","doing":"n","done":%d}}\n' "$i" >> "$RUNKON_EVENTS_FILE"; echo "$i" >> "$OUT/last"; [ $((i%100)) -ne 0 ] || sleep 0.01; done"#,
            emit(&ev_person("look", 1)),
            out = out.path().display(),
        );
        let mut node = make_node("endless", &script);
        node.timeout = Some(3);
        node.on_fail = Some(crate::dsl::OnFail::Continue);
        let _ = execute_script(&mut state, &node, 0);
        poller.stop();
        super::super::script_events::tests::TEST_EVENTS_FILE_CAP.with(|c| c.set(None));

        let largest = largest.load(std::sync::atomic::Ordering::Relaxed);
        assert!(largest > 0, "the files were measured while the script ran");
        assert!(largest < LIMIT, "the events files reached {largest} bytes");
        assert!(
            rotated.load(std::sync::atomic::Ordering::Relaxed),
            "the file was rotated"
        );
        let events_dir = std::fs::read_to_string(out.path().join("dir")).unwrap();
        assert!(!Path::new(events_dir.trim()).exists(), "the files are gone");
        // The newest progress is stored: the event of the last count the script wrote
        // down, or of the one after, should the timeout have come between the two.
        let step = &cp.get_steps(&run_id).unwrap()[0];
        let done = step.progress.as_ref().and_then(|p| p.done).unwrap();
        let counts = std::fs::read_to_string(out.path().join("last")).unwrap();
        let last: u64 = counts.lines().last().unwrap().parse().unwrap();
        assert!(
            done == last || done == last + 1,
            "stored {done}, wrote {last}"
        );
        assert!(
            cp.progress_writes()
                .iter()
                .any(|w| w.script_wait == Some(person("look", 1))),
            "the wait was stored"
        );
    }

    /// Run a step that reports its events file's path and modes to `$OUT` and then runs
    /// `tail`, or is cancelled once it reported, and check that the file and its directory
    /// are gone once the step has ended. Returns the step's result.
    #[cfg(target_os = "linux")]
    fn events_file_is_removed_after(tail: &str, cancel: bool) -> Result<()> {
        let (work, out) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (_p, _run_id, mut state) = state_in(work.path());
        let run = format!(
            r#"stat -c '%a' "$RUNKON_EVENTS_FILE" "$(dirname "$RUNKON_EVENTS_FILE")" | tr '\n' ' ' > "$OUT/modes"; printf %s "$RUNKON_EVENTS_FILE" > "$OUT/path.tmp"; mv "$OUT/path.tmp" "$OUT/path"; {tail}"#
        );
        let mut node = node_with_env("private", &run, &[("OUT", &out_str(out.path()))]);
        node.timeout = Some(60);
        let checker = cancel.then(|| {
            let token = state.cancellation.clone();
            let out = out.path().to_path_buf();
            std::thread::spawn(move || {
                let file = wait_for_path(&out);
                assert_eq!(mode_of(file.parent().unwrap()), 0o700);
                assert_eq!(mode_of(&file), 0o600);
                token.cancel(crate::cancellation_reason::CancellationReason::Timeout);
            })
        });
        let result = execute_script(&mut state, &node, 0);
        if let Some(checker) = checker {
            checker.join().unwrap();
        }
        let file = wait_for_path(out.path());
        let dir = file.parent().unwrap().to_path_buf();
        assert!(!file.starts_with(work.path()), "{}", file.display());
        assert!(!file.exists(), "the file is removed: {}", file.display());
        assert!(!dir.exists(), "its directory is removed: {}", dir.display());
        let modes = std::fs::read_to_string(out.path().join("modes")).unwrap();
        assert_eq!(modes.trim(), "600 700");
        result
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_events_file_is_private_and_removed_when_the_attempt_ends() {
        events_file_is_removed_after("exit 0", false).unwrap();
        assert!(events_file_is_removed_after("exit 1", false).is_err());
        let result = events_file_is_removed_after("sleep 600", true);
        assert!(
            matches!(result, Err(EngineError::Cancelled(_))),
            "expected a cancel, got {result:?}"
        );
    }

    /// A test-only format, `kv-test-1`: the line `wait_person <message>` is a wait.
    struct KvReader;

    impl runkon_events::EventReader for KvReader {
        fn read(&self, bytes: &[u8]) -> runkon_events::ReadEvents {
            let mut out = runkon_events::ReadEvents::default();
            let mut pos = 0;
            while let Some(end) = bytes[pos..].iter().position(|&b| b == b'\n') {
                let line = String::from_utf8_lossy(&bytes[pos..pos + end]).into_owned();
                if let Some(message) = line.strip_prefix("wait_person ") {
                    out.events.push(runkon_events::StampedEvent::new(
                        ev_time(5),
                        runkon_events::ScriptEvent::WaitPerson {
                            message: message.to_string(),
                        },
                    ));
                }
                pos += end + 1;
            }
            out.consumed = pos;
            out
        }
    }

    fn kv_format() -> super::super::script_events::EventsFormat {
        super::super::script_events::EventsFormat {
            name: "kv-test-1".to_string(),
            reader: Box::new(KvReader),
        }
    }

    #[test]
    fn a_second_format_needs_no_engine_change() {
        super::super::script_events::tests::TEST_EVENTS_FORMAT
            .with(|c| c.set(Some(kv_format as fn() -> _)));
        let script = r#"[ "$RUNKON_EVENTS_FORMAT" = kv-test-1 ] || exit 3; echo 'wait_person in kv' >> "$RUNKON_EVENTS_FILE"; sleep 0.4"#;
        let (_cp, _run_id, sink, _, result, _dir) = run_watched("kv", script, |_| false);
        super::super::script_events::tests::TEST_EVENTS_FORMAT.with(|c| c.set(None));
        result.unwrap();
        assert_eq!(wait_events(&sink), [Some(person("in kv", 5)), None]);
    }

    #[test]
    fn a_step_env_cannot_redirect_the_events_file() {
        let out = tempfile::tempdir().unwrap();
        let elsewhere = out.path().join("elsewhere");
        let script = format!(
            r#"[ "$RUNKON_EVENTS_FILE" != '{}' ] || exit 3; [ "$RUNKON_EVENTS_FORMAT" = jsonl-1 ] || exit 4; {}; sleep 0.3"#,
            elsewhere.display(),
            emit(&ev_person("look", 1))
        );
        TEST_PROGRESS_INTERVAL.with(|c| c.set(Some(Duration::from_millis(100))));
        let dir = tempfile::tempdir().unwrap();
        let (cp, run_id, mut state, sink) = counting_state(&dir);
        let node = node_with_env(
            "redirect",
            &script,
            &[
                ("RUNKON_EVENTS_FILE", &elsewhere.to_string_lossy()),
                ("RUNKON_EVENTS_FORMAT", "jsonl-2"),
            ],
        );
        let result = execute_script(&mut state, &node, 0);
        TEST_PROGRESS_INTERVAL.with(|c| c.set(None));
        result.unwrap();
        assert_eq!(
            cp.get_steps(&run_id).unwrap()[0].status,
            WorkflowStepStatus::Completed
        );
        assert!(!elsewhere.exists(), "nothing was written elsewhere");
        assert_eq!(wait_events(&sink), [Some(person("look", 1)), None]);
        // The env check doesn't report the variables, which the step can't set.
        let node = env_node(&[("RUNKON_EVENTS_FILE", "{{missing}}")]);
        let decls = [decl("missing", true, None, InputType::String)];
        assert!(check_script_env(&node, &decls, &HashMap::new()).is_empty());
    }

    #[test]
    fn a_script_without_events_writes_no_wait_and_no_note() {
        let (cp, _run_id, sink, _, result, dir) = run_watched("plain", "echo hi", |_| false);
        result.unwrap();
        assert!(wait_events(&sink).is_empty());
        assert!(cp.progress_writes().iter().all(|w| w.script_wait.is_none()));
        let log = logs_in(dir.path());
        assert!(!log.contains("left out"), "{log}");
    }

    // ---- The event command (#483) ----

    /// The variable that tells the lib test binary it plays the event command: the file
    /// that holds the command's arguments. Unset in a normal test run.
    const EVENT_ARGS_VAR: &str = "RUNKON_FLOW_TEST_EVENT_ARGS";

    /// The host's event command, played by this test binary. Outside a child it returns
    /// at once.
    #[cfg(unix)]
    #[test]
    // The wrapper and this decoder mirror `command_child` and `Host::new` in
    // runkon-events/tests/command.rs (that crate takes no runkon dev-dependency): keep them alike.
    fn event_command_child() {
        use std::os::unix::ffi::OsStringExt;
        let Some(args_file) = std::env::var_os(EVENT_ARGS_VAR) else {
            return;
        };
        let bytes = std::fs::read(&args_file).expect("the wrapper saved the arguments");
        let _ = std::fs::remove_file(&args_file);
        // Each argument ends in a NUL, so the last piece of the split is the empty rest.
        let mut args: Vec<std::ffi::OsString> = bytes
            .split(|b| *b == 0)
            .map(|a| std::ffi::OsString::from_vec(a.to_vec()))
            .collect();
        args.pop();
        std::process::exit(runkon_events::command::run(args));
    }

    /// Writes a `runkon-event` wrapper into `dir` that runs [`event_command_child`] with
    /// its arguments, and gives its path. The child's stdout, where libtest writes, goes to
    /// /dev/null.
    #[cfg(unix)]
    fn event_command_in(dir: &Path) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let quoted = |p: &Path| {
            let s = p.to_str().expect("a UTF-8 path");
            assert!(!s.contains('\''), "a path without a single quote: {s}");
            format!("'{s}'")
        };
        let wrapper = format!(
            "#!/bin/sh\n\
             args=$(mktemp {dir}/args.XXXXXX) || exit 99\n\
             if [ $# -gt 0 ]; then printf '%s\\0' \"$@\" > \"$args\"; else : > \"$args\"; fi\n\
             exec env {EVENT_ARGS_VAR}=\"$args\" {exe} --exact \
             executors::script::tests::event_command_child --nocapture --test-threads=1 \
             >/dev/null\n",
            dir = quoted(dir),
            exe = quoted(&std::env::current_exe().unwrap()),
        );
        let command = dir.join("runkon-event");
        std::fs::write(&command, wrapper).unwrap();
        std::fs::set_permissions(&command, std::fs::Permissions::from_mode(0o755)).unwrap();
        command
    }

    /// A provider that sets the three event variables itself, as a host might by mistake.
    struct EventVarsProvider;

    impl crate::traits::script_env_provider::ScriptEnvProvider for EventVarsProvider {
        fn env(
            &self,
            _ctx: &dyn crate::traits::run_context::RunContext,
            _as_identity: Option<&str>,
        ) -> HashMap<String, String> {
            HashMap::from([
                ("RUNKON_EVENT".to_string(), "/from/provider".to_string()),
                (
                    "RUNKON_EVENTS_FILE".to_string(),
                    "/from/provider/events".to_string(),
                ),
                ("RUNKON_EVENTS_FORMAT".to_string(), "jsonl-2".to_string()),
            ])
        }
    }

    /// Prints the three event variables, as `event=… file=… format=…`.
    const PRINT_EVENT_VARS: &str = r#"echo "event=${RUNKON_EVENT-unset} file=${RUNKON_EVENTS_FILE-unset} format=${RUNKON_EVENTS_FORMAT-unset}""#;

    /// Runs `node` with `command` as the host's event command, and gives the step's
    /// context and the values it printed for the three event variables.
    fn event_vars_of(
        mut state: ExecutionState,
        run_id: &str,
        node: &ScriptNode,
        command: Option<&str>,
    ) -> (String, String, String) {
        let mut ctx = NoopRunContext::default().with_working_dir(std::env::temp_dir());
        if let Some(command) = command {
            ctx = ctx.with_event_command(command);
        }
        state.run_ctx = Arc::new(ctx) as Arc<dyn crate::traits::run_context::RunContext>;
        execute_script(&mut state, node, 0).unwrap();
        let steps = state.persistence.get_steps(run_id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Completed);
        let out = steps[0].context_out.clone().unwrap_or_default();
        let field = |name: &str| {
            out.split_whitespace()
                .find_map(|w| w.strip_prefix(&format!("{name}=")))
                .unwrap_or_else(|| panic!("{name} in {out:?}"))
                .to_string()
        };
        (field("event"), field("file"), field("format"))
    }

    #[test]
    fn runkon_event_is_the_hosts_command_and_unset_without_one() {
        for (command, expected) in [
            (Some("/host/bin/runkon-event"), "/host/bin/runkon-event"),
            (None, "unset"),
        ] {
            let (persistence, run_id) = make_persistence();
            let mut state = make_state(persistence, run_id.clone());
            // The provider sets all three; none of its values reaches the script.
            state.script_env_provider = Arc::new(EventVarsProvider);
            let node = make_node("event_var", PRINT_EVENT_VARS);
            let (event, file, format) = event_vars_of(state, &run_id, &node, command);
            assert_eq!(event, expected, "{command:?}");
            assert!(file.starts_with('/'), "{file}");
            assert_ne!(file, "/from/provider/events");
            assert_eq!(format, "jsonl-1");
        }
    }

    #[test]
    fn a_step_env_cannot_set_the_event_variables() {
        for (command, expected) in [
            (Some("/host/bin/runkon-event"), "/host/bin/runkon-event"),
            (None, "unset"),
        ] {
            let (persistence, run_id) = make_persistence();
            let state = make_state(persistence, run_id.clone());
            let node = node_with_env(
                "event_env",
                PRINT_EVENT_VARS,
                &[
                    ("RUNKON_EVENT", "/from/env"),
                    ("RUNKON_EVENTS_FILE", "/from/env/events"),
                    ("RUNKON_EVENTS_FORMAT", "jsonl-2"),
                ],
            );
            let (event, file, format) = event_vars_of(state, &run_id, &node, command);
            assert_eq!(event, expected, "{command:?}");
            assert!(file.starts_with('/'), "{file}");
            assert_ne!(file, "/from/env/events");
            assert_eq!(format, "jsonl-1");
        }
        // The env check doesn't report RUNKON_EVENT, which the step can't set.
        let node = env_node(&[("RUNKON_EVENT", "{{missing}}")]);
        let decls = [decl("missing", true, None, InputType::String)];
        assert!(check_script_env(&node, &decls, &HashMap::new()).is_empty());
    }

    #[test]
    fn inputs_cannot_set_the_event_variables() {
        for (command, expected) in [
            (Some("/host/bin/runkon-event"), "/host/bin/runkon-event"),
            (None, "unset"),
        ] {
            let (persistence, run_id) = make_persistence();
            let mut state = make_state(persistence, run_id.clone());
            // No prefix, so the input `runkon_event` would be `RUNKON_EVENT`.
            state.script_env_provider = Arc::new(PrefixProvider(""));
            for (k, v) in [
                ("runkon_event", "/from/input"),
                ("runkon_events_file", "/from/input/events"),
                ("runkon_events_format", "jsonl-2"),
            ] {
                state.inputs.insert(k.to_string(), v.to_string());
            }
            let node = make_node("event_input", PRINT_EVENT_VARS);
            let (event, file, format) = event_vars_of(state, &run_id, &node, command);
            assert_eq!(event, expected, "{command:?}");
            assert!(file.starts_with('/'), "{file}");
            assert_ne!(file, "/from/input/events");
            assert_eq!(format, "jsonl-1");
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_shell_script_sends_every_kind_of_event_through_the_command() {
        let host = tempfile::tempdir().unwrap();
        let command = event_command_in(host.path());
        let script = r#"event() { "${RUNKON_EVENT:-true}" "$@"; }
set -e
event progress "UI tests" 43 74
sleep 0.4
event wait person "Allow access in the dialog on this Mac"
sleep 0.4
event wait quiet "CI checks" --until 20m
sleep 0.4
event wait clear
sleep 0.4
"#;
        TEST_PROGRESS_INTERVAL.with(|c| c.set(Some(Duration::from_millis(100))));
        let dir = tempfile::tempdir().unwrap();
        let (cp, run_id, mut state, sink) = counting_state(&dir);
        state.run_ctx = Arc::new(
            NoopRunContext::default()
                .with_working_dir(std::env::temp_dir())
                .with_event_command(&command),
        ) as Arc<dyn crate::traits::run_context::RunContext>;
        let mut node = make_node("command", script);
        node.timeout = Some(60);
        let before = chrono::Utc::now();
        let result = execute_script(&mut state, &node, 0);
        let after = chrono::Utc::now();
        TEST_PROGRESS_INTERVAL.with(|c| c.set(None));
        result.unwrap();

        let step = &cp.get_steps(&run_id).unwrap()[0];
        assert_eq!(step.status, WorkflowStepStatus::Completed);
        assert_eq!(
            step.progress,
            Some(progress("UI tests", Some(43), Some(74)))
        );
        assert_eq!(
            live_events(&sink),
            [
                "progress UI tests",
                "wait Allow access in the dialog on this Mac",
                "wait CI checks",
                "wait none",
                "completed"
            ]
        );
        let waits = wait_events(&sink);
        let [Some(ScriptWait::Person { message, .. }), Some(ScriptWait::Quiet {
            message: quiet,
            until: Some(until),
            ..
        }), None] = waits.as_slice()
        else {
            panic!("a person wait, a quiet wait with an end, then none: {waits:?}");
        };
        assert_eq!(message, "Allow access in the dialog on this Mac");
        assert_eq!(quiet, "CI checks");
        let twenty = chrono::TimeDelta::minutes(20);
        let second = chrono::TimeDelta::seconds(1);
        assert!(
            *until >= before + twenty - second && *until <= after + twenty + second,
            "until {until} is 20 minutes after the call"
        );
    }
}
