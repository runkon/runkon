//! ClaudeRuntime — wraps the existing headless subprocess spawn/poll logic.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{atomic::AtomicBool, Arc, Mutex};
use std::time::Duration;

use runkon_runtimes::error::{Result, RuntimeError};
use runkon_runtimes::headless::{
    resolve_completed_run, DrainOutcome, LineEventParser, ParseSignal, TerminalEventCapture,
};
use runkon_runtimes::permission::PermissionMode;
use runkon_runtimes::process_utils;
use runkon_runtimes::run::RunHandle;
use runkon_runtimes::runtime::{
    fail_signalled, fail_turn_cap, AgentRuntime, PollError, RuntimeRequest,
};
use runkon_runtimes::tracker::{RunEventSink, RunTracker, RuntimeEvent};

/// Per-spawn data passed to the injected argv builder.
pub struct ClaudeArgvRequest<'a> {
    pub run_id: &'a str,
    pub working_dir: &'a str,
    pub prompt: &'a str,
    pub resume_session_id: Option<&'a str>,
    pub model: Option<&'a str>,
    pub extra_cli_args: &'a [(
        std::borrow::Cow<'static, str>,
        std::borrow::Cow<'static, str>,
    )],
    pub permission_mode: Option<&'a PermissionMode>,
    pub plugin_dirs: &'a [String],
}

/// Injectable argv builder for [`ClaudeRuntime`].
pub type ArgvBuilder = Arc<
    dyn for<'a> Fn(
            &'a ClaudeArgvRequest<'a>,
        ) -> std::result::Result<
            (
                Vec<std::borrow::Cow<'static, str>>,
                Option<std::path::PathBuf>,
            ),
            String,
        > + Send
        + Sync,
>;

/// Claude-specific configuration captured at construction time.
#[derive(Clone)]
pub struct ClaudeRuntimeOptions {
    pub permission_mode: PermissionMode,
    pub binary_path: PathBuf,
    /// Per-runtime environment variable overrides injected into the spawned
    /// subprocess via `Command::envs()` (overlay — parent env is preserved).
    /// Use this for endpoint/auth vars like `ANTHROPIC_BASE_URL`.
    pub env: std::collections::HashMap<String, String>,
    pub log_path_for_run: Arc<dyn Fn(&str) -> PathBuf + Send + Sync>,
    pub argv_builder: ArgvBuilder,
    /// If `Some(t)`, `drain_stream_json` returns `StalledOut` when no output
    /// is received for longer than `t`. `None` disables stall detection.
    pub stall_threshold: Option<Duration>,
    /// If `Some(n)`, the agent is given n whole turns, and `drain_stream_json` returns
    /// `TurnCapReached(n)` at the first line of turn n+1. A turn is one assistant message
    /// (one `message.id`), however many stream lines Claude Code writes for it; each
    /// message of a subagent counts as one too, and an `assistant` line without an ID
    /// counts as one. `None` disables the turn cap.
    ///
    /// At the limit `poll` returns `PollError::TurnCapReached { turns, limit }`, whose
    /// text is `turn_cap_reached: N turns`.
    pub max_turns: Option<u32>,
}

/// Runtime that spawns a headless agent subprocess via the injected argv builder.
pub struct ClaudeRuntime {
    options: ClaudeRuntimeOptions,
    #[cfg(unix)]
    handle: Arc<Mutex<Option<runkon_runtimes::headless::HeadlessHandle>>>,
    prompt_file: Arc<Mutex<Option<PathBuf>>>,
    tracker: Arc<Mutex<Option<Arc<dyn RunTracker>>>>,
    event_sink: Arc<Mutex<Option<Arc<dyn RunEventSink>>>>,
    runtime_name: Arc<Mutex<Option<String>>>,
}

impl ClaudeRuntime {
    pub fn new(options: ClaudeRuntimeOptions) -> Self {
        Self {
            options,
            #[cfg(unix)]
            handle: Arc::new(Mutex::new(None)),
            prompt_file: Arc::new(Mutex::new(None)),
            tracker: Arc::new(Mutex::new(None)),
            event_sink: Arc::new(Mutex::new(None)),
            runtime_name: Arc::new(Mutex::new(None)),
        }
    }
}

impl AgentRuntime for ClaudeRuntime {
    fn spawn_impl(
        &self,
        request: &RuntimeRequest,
        _seal: runkon_runtimes::runtime::private::Seal,
    ) -> Result<()> {
        #[cfg(unix)]
        {
            let wd = request.working_dir.to_str().unwrap_or(".");
            let argv_req = ClaudeArgvRequest {
                run_id: &request.run_id,
                working_dir: wd,
                prompt: &request.prompt,
                resume_session_id: request.resume_session_id.as_deref(),
                model: request.resolved_model(),
                extra_cli_args: &request.extra_cli_args,
                permission_mode: Some(&self.options.permission_mode),
                plugin_dirs: &request.plugin_dirs,
            };
            let (args, prompt_file) =
                (self.options.argv_builder)(&argv_req).map_err(RuntimeError::Workflow)?;
            let h = runkon_runtimes::headless::spawn_headless(
                &args,
                std::path::Path::new(wd),
                &self.options.binary_path.to_string_lossy(),
                &self.options.env,
            )
            .map_err(|e| {
                if let Some(ref pf) = prompt_file {
                    let _ = std::fs::remove_file(pf);
                }
                RuntimeError::Workflow(format!(
                    "spawn failed for run {} (working_dir={}): {e}",
                    request.run_id, wd
                ))
            })?;
            *self.handle.lock().unwrap_or_else(|e| e.into_inner()) = Some(h);
            *self.prompt_file.lock().unwrap_or_else(|e| e.into_inner()) = prompt_file;
            *self.tracker.lock().unwrap_or_else(|e| e.into_inner()) = Some(request.tracker.clone());
            *self.event_sink.lock().unwrap_or_else(|e| e.into_inner()) =
                Some(request.event_sink.clone());
            *self.runtime_name.lock().unwrap_or_else(|e| e.into_inner()) =
                Some(request.effective_runtime.clone());
            Ok(())
        }
        #[cfg(not(unix))]
        {
            let _ = request;
            Err(RuntimeError::Workflow(
                "ClaudeRuntime headless spawn is not supported on non-Unix platforms".into(),
            ))
        }
    }

    fn poll(
        &self,
        run_id: &str,
        shutdown: Option<&Arc<AtomicBool>>,
        step_timeout: Duration,
    ) -> std::result::Result<RunHandle, PollError> {
        #[cfg(unix)]
        {
            poll_unix(self, run_id, shutdown, step_timeout)
        }
        #[cfg(not(unix))]
        {
            let _ = (run_id, shutdown, step_timeout);
            Err(PollError::Failed(
                "ClaudeRuntime poll is not supported on non-Unix platforms".into(),
            ))
        }
    }

    fn is_alive(&self, run: &RunHandle) -> bool {
        #[cfg(unix)]
        if let Some(pid) = run.subprocess_pid {
            return process_utils::pid_is_alive(pid as u32);
        }
        let _ = run;
        false
    }

    fn cancel(&self, run: &RunHandle) -> Result<()> {
        #[cfg(unix)]
        {
            if let Some(h) = self.handle.lock().unwrap_or_else(|e| e.into_inner()).take() {
                h.abort();
            }
            if let Some(pid) = run.subprocess_pid {
                process_utils::cancel_subprocess(pid as u32);
            }
            mark_cancelled_via_tracker(&self.tracker, &run.id, "ClaudeRuntime");
        }
        let _ = run;
        Ok(())
    }
}

/// The names of Claude's tools that run a subagent. A call of one of them reports
/// `runs_agent: true`, so the agent counts as working while it is open.
pub const SUBAGENT_TOOL_NAMES: &[&str] = &["Task", "Agent"];

/// Classifies Claude CLI JSON stream events into vendor-neutral [`ParseSignal`]s.
///
/// It also reports the agent's tool calls ([`LineEventParser::extra_events`]): a `tool_use`
/// block in an `assistant` line is a [`RuntimeEvent::ToolCallStarted`], and a `tool_result`
/// block in a `user` line is a [`RuntimeEvent::ToolCallEnded`]. Lines from inside a subagent
/// (`parent_tool_use_id` set) report no tool calls: the subagent's own call is open and
/// counts as working.
///
/// **Turns.** Claude Code writes one `assistant` line for each content block of a message
/// (its text and each tool call), all with the same `message.id`. The parser counts a turn
/// only on the first line of each message ([`ParseSignal::TurnTick`] or
/// [`ParseSignal::TurnWithEvent`]), so a turn is one message. A subagent's messages carry
/// their own IDs and count once each. An `assistant` line without an ID counts as a turn
/// of its own.
///
/// **Tokens.** [`RuntimeEvent::Tokens`] is an increment. A message's first line sends the
/// message's usage; a later line sends only the amount by which the usage grew, field by
/// field, and nothing when it repeats. Adding the events up gives each message's usage
/// once.
///
/// The parser remembers the messages it has seen, so use a new one for each run.
#[derive(Debug, Default)]
pub struct ClaudeLineEventParser {
    /// The usage sent so far for each `message.id` seen, field by field.
    messages: HashMap<String, Usage>,
}

impl ClaudeLineEventParser {
    /// A parser for one run, which has seen no message yet.
    pub fn new() -> Self {
        Self::default()
    }
}

/// The token usage of an `assistant` line.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Usage {
    input: i64,
    output: i64,
    cache_read: i64,
    cache_create: i64,
}

impl Usage {
    fn from_json(u: &serde_json::Value) -> Self {
        let field = |name: &str| u.get(name).and_then(|v| v.as_i64()).unwrap_or(0);
        Self {
            input: field("input_tokens"),
            output: field("output_tokens"),
            cache_read: field("cache_read_input_tokens"),
            cache_create: field("cache_creation_input_tokens"),
        }
    }

    /// How much `self` grew over `sent`, field by field, never below zero.
    fn growth_over(self, sent: Usage) -> Usage {
        Usage {
            input: self.input.saturating_sub(sent.input).max(0),
            output: self.output.saturating_sub(sent.output).max(0),
            cache_read: self.cache_read.saturating_sub(sent.cache_read).max(0),
            cache_create: self.cache_create.saturating_sub(sent.cache_create).max(0),
        }
    }

    /// The larger of `self` and `other`, field by field.
    fn field_max(self, other: Usage) -> Usage {
        Usage {
            input: self.input.max(other.input),
            output: self.output.max(other.output),
            cache_read: self.cache_read.max(other.cache_read),
            cache_create: self.cache_create.max(other.cache_create),
        }
    }

    fn is_zero(self) -> bool {
        self == Usage::default()
    }

    fn into_event(self) -> RuntimeEvent {
        RuntimeEvent::Tokens {
            input: self.input,
            output: self.output,
            cache_read: self.cache_read,
            cache_create: self.cache_create,
        }
    }
}

/// The content blocks of a top-level line's `message`, or none for a line from inside a
/// subagent.
fn top_level_blocks(value: &serde_json::Value) -> &[serde_json::Value] {
    let nested = value
        .get("parent_tool_use_id")
        .is_some_and(|v| !v.is_null());
    if nested {
        return &[];
    }
    value
        .get("message")
        .and_then(|m| m.get("content"))
        .and_then(|c| c.as_array())
        .map(Vec::as_slice)
        .unwrap_or(&[])
}

/// The signal for a new turn: with its usage as an event when the line has one.
fn turn_signal(usage: Option<Usage>) -> ParseSignal {
    match usage {
        Some(u) => ParseSignal::TurnWithEvent(u.into_event()),
        None => ParseSignal::TurnTick,
    }
}

impl LineEventParser for ClaudeLineEventParser {
    fn classify(&mut self, value: &serde_json::Value) -> ParseSignal {
        match value.get("type").and_then(|v| v.as_str()).unwrap_or("") {
            "system" => {
                if value.get("subtype").and_then(|v| v.as_str()) == Some("init") {
                    ParseSignal::Emit(RuntimeEvent::Init {
                        model: value
                            .get("model")
                            .and_then(|v| v.as_str())
                            .map(String::from),
                        session_id: value
                            .get("session_id")
                            .and_then(|v| v.as_str())
                            .map(String::from),
                    })
                } else {
                    ParseSignal::Ignore
                }
            }
            "assistant" => {
                let usage = value
                    .get("message")
                    .and_then(|m| m.get("usage"))
                    .or_else(|| value.get("usage"))
                    .map(Usage::from_json);
                let message_id = value
                    .get("message")
                    .and_then(|m| m.get("id"))
                    .and_then(|v| v.as_str());
                let Some(id) = message_id else {
                    // No ID to tell the lines of a message apart: the line is a turn.
                    return turn_signal(usage);
                };
                match self.messages.get_mut(id) {
                    // A later line of a message already counted: send only the growth.
                    Some(sent) => {
                        let Some(u) = usage else {
                            return ParseSignal::Ignore;
                        };
                        let growth = u.growth_over(*sent);
                        *sent = sent.field_max(u);
                        if growth.is_zero() {
                            ParseSignal::Ignore
                        } else {
                            ParseSignal::Emit(growth.into_event())
                        }
                    }
                    // The first line of a new message: a new turn.
                    None => {
                        self.messages
                            .insert(id.to_string(), usage.unwrap_or_default());
                        turn_signal(usage)
                    }
                }
            }
            "result" => {
                if value
                    .get("is_error")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
                {
                    ParseSignal::Terminal {
                        final_event: RuntimeEvent::Failed {
                            error: value
                                .get("result")
                                .and_then(|v| v.as_str())
                                .unwrap_or("agent reported an error")
                                .to_string(),
                            session_id: value
                                .get("session_id")
                                .and_then(|v| v.as_str())
                                .map(String::from),
                        },
                    }
                } else {
                    let usage = value.get("usage");
                    ParseSignal::Terminal {
                        final_event: RuntimeEvent::Completed {
                            result_text: value
                                .get("result")
                                .and_then(|v| v.as_str())
                                .map(String::from),
                            session_id: value
                                .get("session_id")
                                .and_then(|v| v.as_str())
                                .map(String::from),
                            cost_usd: value.get("total_cost_usd").and_then(|v| v.as_f64()),
                            num_turns: value.get("num_turns").and_then(|v| v.as_i64()),
                            duration_ms: value.get("duration_ms").and_then(|v| v.as_i64()),
                            input_tokens: usage
                                .and_then(|u| u.get("input_tokens"))
                                .and_then(|v| v.as_i64()),
                            output_tokens: usage
                                .and_then(|u| u.get("output_tokens"))
                                .and_then(|v| v.as_i64()),
                            cache_read_input_tokens: usage
                                .and_then(|u| u.get("cache_read_input_tokens"))
                                .and_then(|v| v.as_i64()),
                            cache_creation_input_tokens: usage
                                .and_then(|u| u.get("cache_creation_input_tokens"))
                                .and_then(|v| v.as_i64()),
                        },
                    }
                }
            }
            _ => ParseSignal::Ignore,
        }
    }

    fn extra_events(&mut self, value: &serde_json::Value) -> Vec<RuntimeEvent> {
        fn block_type(b: &serde_json::Value) -> Option<&str> {
            b.get("type").and_then(|v| v.as_str())
        }
        match value.get("type").and_then(|v| v.as_str()).unwrap_or("") {
            "assistant" => top_level_blocks(value)
                .iter()
                .filter(|b| block_type(b) == Some("tool_use"))
                .filter_map(|b| {
                    let id = b.get("id").and_then(|v| v.as_str())?;
                    let name = b.get("name").and_then(|v| v.as_str()).unwrap_or("");
                    Some(RuntimeEvent::ToolCallStarted {
                        id: id.to_string(),
                        runs_agent: SUBAGENT_TOOL_NAMES.contains(&name),
                    })
                })
                .collect(),
            "user" => top_level_blocks(value)
                .iter()
                .filter(|b| block_type(b) == Some("tool_result"))
                .filter_map(|b| {
                    let id = b.get("tool_use_id").and_then(|v| v.as_str())?;
                    Some(RuntimeEvent::ToolCallEnded { id: id.to_string() })
                })
                .collect(),
            _ => Vec::new(),
        }
    }
}

#[cfg(unix)]
fn poll_unix(
    rt: &ClaudeRuntime,
    run_id: &str,
    shutdown: Option<&Arc<AtomicBool>>,
    step_timeout: Duration,
) -> std::result::Result<RunHandle, PollError> {
    let handle = rt
        .handle
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .ok_or_else(|| PollError::Failed("ClaudeRuntime::poll called before spawn".into()))?;

    let prompt_file = rt
        .prompt_file
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take();

    let tracker = rt
        .tracker
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .ok_or_else(|| {
            PollError::Failed("ClaudeRuntime::poll called before spawn (tracker missing)".into())
        })?;

    let event_sink = rt
        .event_sink
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .ok_or_else(|| {
            PollError::Failed("ClaudeRuntime::poll called before spawn (event_sink missing)".into())
        })?;

    let runtime_name = rt
        .runtime_name
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .ok_or_else(|| {
            PollError::Failed(
                "ClaudeRuntime::poll called before spawn (runtime_name missing)".into(),
            )
        })?;

    let pid = handle.pid();
    let log_path = (rt.options.log_path_for_run)(run_id);

    if let Err(e) = tracker.record_pid(run_id, pid) {
        tracing::warn!("ClaudeRuntime: failed to persist subprocess pid {pid}: {e}");
    }
    if let Err(e) = tracker.record_runtime(run_id, &runtime_name) {
        tracing::warn!("ClaudeRuntime: failed to persist resolved runtime '{runtime_name}': {e}");
    }

    let stall_threshold = rt.options.stall_threshold;
    let max_turns = rt.options.max_turns;
    let (stderr_pipe, stdout_pipe, mut exit) = handle.into_status_drain_parts();

    let run_id_owned = run_id.to_string();
    let capture = Arc::new(TerminalEventCapture::new(event_sink.clone()));
    let capture_for_drain = capture.clone();
    let log_path_for_resolve = log_path.clone();
    let (tx, rx) = std::sync::mpsc::channel::<(DrainOutcome, Option<i32>)>();

    let stderr_run_id = run_id.to_string();
    std::thread::spawn(move || {
        use std::io::{BufRead, BufReader};
        let reader = BufReader::new(stderr_pipe);
        for line in reader.lines() {
            match line {
                Ok(l) => tracing::trace!(target: "runkon::agent::stderr", "{l}"),
                Err(e) => {
                    tracing::warn!(
                        "ClaudeRuntime: stderr read failed for run {stderr_run_id}, ending stderr drain: {e}"
                    );
                    break;
                }
            }
        }
    });

    std::thread::spawn(move || {
        let outcome = runkon_runtimes::headless::drain_stream_json(
            stdout_pipe,
            &run_id_owned,
            &log_path,
            &*capture_for_drain,
            stall_threshold,
            max_turns,
            ClaudeLineEventParser::new(),
        );
        if let Some(pf) = prompt_file {
            let _ = std::fs::remove_file(pf);
        }
        // An end with no result: read how the agent exited before its group is killed,
        // or every end would look like the SIGTERM sent below.
        let signal = runkon_runtimes::headless::no_result_signal(outcome, &mut exit);
        // Unblock poll_unix immediately — don't let cleanup gate the result.
        let _ = tx.send((outcome, signal));
        // Kill the whole process group (pgid == pid because spawn_headless uses
        // .process_group(0)) and reap the direct child. Terminates claude + all
        // descendants.
        exit.finish();
    });

    // Helper: tear down the running agent (warn → mark cancelled → kill process
    // → drain remaining output up to 6s). Used by the shutdown and timeout
    // branches below to avoid duplicating the same 4-step sequence.
    let abort_poll = |reason: &str| {
        tracing::warn!("ClaudeRuntime: {reason} for run {run_id}, cancelling");
        mark_cancelled_with_reason(tracker.as_ref(), run_id, "ClaudeRuntime", reason);
        process_utils::cancel_subprocess(pid);
        let _ = rx.recv_timeout(Duration::from_secs(6));
    };

    let start = std::time::Instant::now();
    let (drain_outcome, signal) = loop {
        match rx.recv_timeout(Duration::from_secs(1)) {
            Ok(received) => break received,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                if let Some(flag) = shutdown {
                    if flag.load(std::sync::atomic::Ordering::Relaxed) {
                        abort_poll("shutdown requested");
                        return Err(PollError::Cancelled);
                    }
                }
                if start.elapsed() > step_timeout {
                    abort_poll("step timeout reached");
                    break (DrainOutcome::NoResult, None);
                }
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                tracing::warn!("ClaudeRuntime: drain thread disconnected for run {run_id}");
                break (DrainOutcome::NoResult, None);
            }
        }
    };

    // The agent's process died of a signal a shutdown sends, before any result.
    if let (DrainOutcome::NoResult, Some(signal)) = (drain_outcome, signal) {
        return Err(fail_signalled(
            tracker.as_ref(),
            run_id,
            "ClaudeRuntime",
            signal,
        ));
    }

    match drain_outcome {
        DrainOutcome::Completed => resolve_completed_run(
            tracker.as_ref(),
            run_id,
            capture.take_terminal(),
            pid,
            &runtime_name,
            &log_path_for_resolve,
            "ClaudeRuntime",
        ),
        DrainOutcome::NoResult => {
            if let Err(e) = tracker.mark_failed_if_running(run_id, "agent exited without result") {
                tracing::warn!(
                    "ClaudeRuntime: failed to mark run {run_id} failed after no-result: {e}"
                );
            }
            Err(PollError::NoResult)
        }
        DrainOutcome::StalledOut(elapsed) => {
            let msg = format!("stall_timeout: no events for {}s", elapsed.as_secs());
            tracing::warn!("ClaudeRuntime: {msg} for run {run_id}");
            if let Err(e) = tracker.mark_failed_if_running(run_id, &msg) {
                tracing::warn!("ClaudeRuntime: failed to persist stall failure for {run_id}: {e}");
            }
            Err(PollError::Failed(msg))
        }
        DrainOutcome::TurnCapReached(count) => Err(fail_turn_cap(
            tracker.as_ref(),
            run_id,
            "ClaudeRuntime",
            count,
            max_turns,
        )),
    }
}

fn mark_cancelled_via_tracker(
    tracker_mtx: &Mutex<Option<Arc<dyn RunTracker>>>,
    run_id: &str,
    context: &str,
) {
    if let Some(ref tracker) = tracker_mtx.lock().unwrap_or_else(|e| e.into_inner()).take() {
        if let Err(e) = tracker.mark_cancelled(run_id) {
            tracing::warn!("{context}: failed to mark run {run_id} cancelled: {e}");
        }
    }
}

fn mark_cancelled_with_reason(tracker: &dyn RunTracker, run_id: &str, context: &str, reason: &str) {
    if let Err(e) = tracker.mark_cancelled(run_id) {
        tracing::warn!("{context}: failed to mark run {run_id} cancelled on {reason}: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use runkon_runtimes::agent_def::{AgentDef, AgentRole};
    use runkon_runtimes::headless::drain_stream_json;
    use runkon_runtimes::run::{RunHandle, RunStatus};
    use runkon_runtimes::test_support::FixedRowTracker;
    use runkon_runtimes::tracker::{NoopEventSink, NoopTracker};

    fn make_test_run(runtime: &str, subprocess_pid: Option<i64>) -> RunHandle {
        RunHandle {
            id: "test-run".to_string(),
            status: RunStatus::Running,
            subprocess_pid,
            runtime: runtime.to_string(),
            session_id: None,
            result_text: None,
            started_at: "2024-01-01T00:00:00Z".to_string(),
            ended_at: None,
            log_file: None,
            model: None,
            cost_usd: None,
            num_turns: None,
            duration_ms: None,
            input_tokens: None,
            output_tokens: None,
            cache_read_input_tokens: None,
            cache_creation_input_tokens: None,
        }
    }

    // ── ClaudeLineEventParser event-shape tests (ported from headless.rs) ──

    use runkon_runtimes::test_support::{drain_with_cap, RecordingSink};

    fn run_drain(lines: &[&str]) -> (runkon_runtimes::headless::DrainOutcome, RecordingSink) {
        let input = lines.join("\n");
        let log_file =
            std::env::temp_dir().join(format!("test-drain-{:?}.log", std::thread::current().id()));
        let sink = RecordingSink::default();
        let outcome = drain_stream_json(
            std::io::Cursor::new(input.into_bytes()),
            "run-1",
            &log_file,
            &sink,
            None,
            None,
            ClaudeLineEventParser::new(),
        );
        let _ = std::fs::remove_file(&log_file);
        (outcome, sink)
    }

    #[test]
    fn result_event_returns_completed() {
        let (outcome, sink) = run_drain(&[r#"{"type":"result","result":"hello"}"#]);
        assert_eq!(outcome, runkon_runtimes::headless::DrainOutcome::Completed);
        let events = sink.events.lock().unwrap();
        assert!(matches!(events[0], RuntimeEvent::Completed { .. }));
    }

    #[test]
    fn error_result_returns_completed() {
        let (outcome, sink) = run_drain(&[r#"{"type":"result","is_error":true,"result":"oops"}"#]);
        assert_eq!(outcome, runkon_runtimes::headless::DrainOutcome::Completed);
        let events = sink.events.lock().unwrap();
        assert!(matches!(events[0], RuntimeEvent::Failed { .. }));
    }

    #[test]
    fn no_result_returns_no_result() {
        let (outcome, sink) = run_drain(&[r#"{"type":"system","subtype":"init"}"#]);
        assert_eq!(outcome, runkon_runtimes::headless::DrainOutcome::NoResult);
        let events = sink.events.lock().unwrap();
        // system/init lines emit an Init event even though there's no final result
        assert_eq!(events.len(), 1);
        assert!(matches!(events[0], RuntimeEvent::Init { .. }));
    }

    /// Reader that yields `prefix`, then returns an `io::Error` on the next read.
    struct ErrorAfterReader {
        prefix: std::io::Cursor<Vec<u8>>,
        errored: bool,
    }

    impl std::io::Read for ErrorAfterReader {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = self.prefix.read(buf)?;
            if n == 0 && !self.errored {
                self.errored = true;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "test broken pipe",
                ));
            }
            Ok(n)
        }
    }

    #[test]
    fn returns_no_result_on_stdout_read_error() {
        let prefix = b"{\"type\":\"system\",\"subtype\":\"init\"}\n".to_vec();
        let reader = ErrorAfterReader {
            prefix: std::io::Cursor::new(prefix),
            errored: false,
        };
        let log_file = std::env::temp_dir().join(format!(
            "test-drain-read-err-{:?}.log",
            std::thread::current().id()
        ));
        let sink = RecordingSink::default();
        let outcome = drain_stream_json(
            reader,
            "run-err",
            &log_file,
            &sink,
            None,
            None,
            ClaudeLineEventParser::new(),
        );
        let _ = std::fs::remove_file(&log_file);
        assert_eq!(outcome, runkon_runtimes::headless::DrainOutcome::NoResult);
        let events = sink.events.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert!(matches!(events[0], RuntimeEvent::Init { .. }));
    }

    #[test]
    fn token_update_emitted() {
        let (outcome, sink) = run_drain(&[
            r#"{"type":"assistant","usage":{"input_tokens":10,"output_tokens":20,"cache_read_input_tokens":5,"cache_creation_input_tokens":3}}"#,
            r#"{"type":"result","result":"done"}"#,
        ]);
        assert_eq!(outcome, runkon_runtimes::headless::DrainOutcome::Completed);
        let events = sink.events.lock().unwrap();
        assert!(matches!(
            events[0],
            RuntimeEvent::Tokens {
                input: 10,
                output: 20,
                cache_read: 5,
                cache_create: 3,
            }
        ));
    }

    // ── Turns are messages, not lines (#494) ──

    fn run_drain_with_cap(
        lines: &[String],
        max_turns: Option<u32>,
    ) -> (runkon_runtimes::headless::DrainOutcome, RecordingSink) {
        drain_with_cap(lines, max_turns, ClaudeLineEventParser::new())
    }

    /// The number of turns one parser counts over `lines`.
    fn count_turns(lines: &[String]) -> usize {
        let mut parser = ClaudeLineEventParser::new();
        lines
            .iter()
            .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
            .filter(|v| {
                matches!(
                    parser.classify(v),
                    ParseSignal::TurnTick | ParseSignal::TurnWithEvent(_)
                )
            })
            .count()
    }

    fn text_block() -> String {
        r#"{"type":"text","text":"working"}"#.to_string()
    }

    fn tool_block(id: &str, name: &str) -> String {
        format!(r#"{{"type":"tool_use","id":"{id}","name":"{name}","input":{{}}}}"#)
    }

    /// One `assistant` line of message `id`, as Claude Code writes it: one content block,
    /// and the message's usage `[input, output, cache_read, cache_create]`.
    fn msg_line(id: &str, parent: Option<&str>, block: &str, usage: [i64; 4]) -> String {
        let parent = parent.map_or("null".to_string(), |p| format!(r#""{p}""#));
        let [input, output, cache_read, cache_create] = usage;
        format!(
            r#"{{"type":"assistant","parent_tool_use_id":{parent},"message":{{"id":"{id}","content":[{block}],"usage":{{"input_tokens":{input},"output_tokens":{output},"cache_read_input_tokens":{cache_read},"cache_creation_input_tokens":{cache_create}}}}}}}"#
        )
    }

    /// An `assistant` line with no `message.id`.
    fn idless_line(usage: [i64; 4]) -> String {
        let [input, output, cache_read, cache_create] = usage;
        format!(
            r#"{{"type":"assistant","usage":{{"input_tokens":{input},"output_tokens":{output},"cache_read_input_tokens":{cache_read},"cache_creation_input_tokens":{cache_create}}}}}"#
        )
    }

    fn result_line() -> String {
        r#"{"type":"result","result":"done"}"#.to_string()
    }

    /// The `Tokens` events a sink recorded, as `[input, output, cache_read, cache_create]`.
    fn tokens_of(sink: &RecordingSink) -> Vec<[i64; 4]> {
        sink.events
            .lock()
            .unwrap()
            .iter()
            .filter_map(|e| match e {
                RuntimeEvent::Tokens {
                    input,
                    output,
                    cache_read,
                    cache_create,
                } => Some([*input, *output, *cache_read, *cache_create]),
                _ => None,
            })
            .collect()
    }

    fn started_tool_ids(sink: &RecordingSink) -> Vec<String> {
        sink.events
            .lock()
            .unwrap()
            .iter()
            .filter_map(|e| match e {
                RuntimeEvent::ToolCallStarted { id, .. } => Some(id.clone()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn several_lines_per_message_count_one_turn_each() {
        // Message A on 3 lines and message B on 2, their lines interleaved.
        let u = [10, 20, 0, 0];
        let lines = vec![
            msg_line("msg_A", None, &text_block(), u),
            msg_line("msg_B", None, &text_block(), u),
            msg_line("msg_A", None, &tool_block("toolu_a1", "Bash"), u),
            msg_line("msg_B", None, &tool_block("toolu_b1", "Read"), u),
            msg_line("msg_A", None, &tool_block("toolu_a2", "Bash"), u),
        ];
        assert_eq!(count_turns(&lines), 2, "two different messages");

        let mut with_result = lines.clone();
        with_result.push(result_line());
        let (outcome, _) = run_drain_with_cap(&with_result, Some(2));
        assert_eq!(outcome, runkon_runtimes::headless::DrainOutcome::Completed);

        // With a cap of 1, the drain stops at B's first line, the start of turn 2.
        let (outcome, sink) = run_drain_with_cap(&with_result, Some(1));
        assert_eq!(
            outcome,
            runkon_runtimes::headless::DrainOutcome::TurnCapReached(1)
        );
        assert_eq!(tokens_of(&sink), vec![u], "only message A's usage was sent");
    }

    #[test]
    fn n_messages_in_more_than_n_lines_complete() {
        // 3 messages in 7 lines, max_turns = 3.
        let u = [1, 1, 0, 0];
        let lines = vec![
            msg_line("msg_1", None, &text_block(), u),
            msg_line("msg_1", None, &tool_block("toolu_1", "Bash"), u),
            msg_line("msg_2", None, &text_block(), u),
            msg_line("msg_2", None, &tool_block("toolu_2a", "Read"), u),
            msg_line("msg_2", None, &tool_block("toolu_2b", "Read"), u),
            msg_line("msg_3", None, &text_block(), u),
            msg_line("msg_3", None, &tool_block("toolu_3", "Edit"), u),
            result_line(),
        ];
        let (outcome, sink) = run_drain_with_cap(&lines, Some(3));
        assert_eq!(outcome, runkon_runtimes::headless::DrainOutcome::Completed);
        assert!(sink
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, RuntimeEvent::Completed { .. })));
    }

    #[test]
    fn n_plus_one_messages_stop_with_n_whole() {
        // 4 messages of 2 lines each, max_turns = 3: messages 1 to 3 are whole, and the
        // drain stops at message 4's first line.
        let mut lines = Vec::new();
        for n in 1..=4 {
            let u = [n * 100, n, 0, 0];
            lines.push(msg_line(&format!("msg_{n}"), None, &text_block(), u));
            lines.push(msg_line(
                &format!("msg_{n}"),
                None,
                &tool_block(&format!("toolu_{n}"), "Bash"),
                u,
            ));
        }
        lines.push(result_line());
        let (outcome, sink) = run_drain_with_cap(&lines, Some(3));
        assert_eq!(
            outcome,
            runkon_runtimes::headless::DrainOutcome::TurnCapReached(3)
        );
        // Every line of message 3 was handled: its tool call is recorded.
        assert_eq!(
            started_tool_ids(&sink),
            vec!["toolu_1", "toolu_2", "toolu_3"]
        );
        // Each of messages 1 to 3 sent its usage once, and message 4 none.
        assert_eq!(
            tokens_of(&sink),
            vec![[100, 1, 0, 0], [200, 2, 0, 0], [300, 3, 0, 0]]
        );
    }

    #[test]
    fn helper_messages_count_once_each() {
        // A top-level message T on 2 lines starts a helper, whose messages H1 (2 lines)
        // and H2 (1 line) come with `parent_tool_use_id` set.
        let u = [5, 5, 0, 0];
        let lines = vec![
            msg_line("msg_T", None, &text_block(), u),
            msg_line("msg_T", None, &tool_block("toolu_T", "Agent"), u),
            msg_line("msg_H1", Some("toolu_T"), &text_block(), u),
            msg_line(
                "msg_H1",
                Some("toolu_T"),
                &tool_block("toolu_h1", "Read"),
                u,
            ),
            msg_line("msg_H2", Some("toolu_T"), &text_block(), u),
            result_line(),
        ];
        assert_eq!(count_turns(&lines), 3, "T, H1 and H2 once each");

        let (outcome, sink) = run_drain_with_cap(&lines, Some(3));
        assert_eq!(outcome, runkon_runtimes::headless::DrainOutcome::Completed);
        assert_eq!(tokens_of(&sink), vec![u, u, u], "each message's usage once");

        let (outcome, _) = run_drain_with_cap(&lines, Some(2));
        assert_eq!(
            outcome,
            runkon_runtimes::headless::DrainOutcome::TurnCapReached(2)
        );
    }

    #[test]
    fn lines_without_an_id_count_one_each() {
        let u = [1, 1, 0, 0];
        let lines = vec![
            idless_line(u),
            idless_line(u),
            idless_line(u),
            result_line(),
        ];
        assert_eq!(count_turns(&lines), 3);

        let (outcome, _) = run_drain_with_cap(&lines, Some(2));
        assert_eq!(
            outcome,
            runkon_runtimes::headless::DrainOutcome::TurnCapReached(2)
        );

        let (outcome, sink) = run_drain_with_cap(&lines, Some(3));
        assert_eq!(outcome, runkon_runtimes::headless::DrainOutcome::Completed);
        assert_eq!(tokens_of(&sink), vec![u, u, u]);
    }

    #[test]
    fn tokens_sum_to_each_message_once() {
        // A: 3 lines repeating the same usage. B: 2 lines whose output grows from 5 to 9.
        // Then one line without an ID.
        let a = [10, 20, 5, 3];
        let b1 = [7, 5, 0, 0];
        let b2 = [7, 9, 0, 0];
        let idless = [1, 2, 0, 0];
        let lines = vec![
            msg_line("msg_A", None, &text_block(), a),
            msg_line("msg_A", None, &tool_block("toolu_a1", "Bash"), a),
            msg_line("msg_A", None, &tool_block("toolu_a2", "Bash"), a),
            msg_line("msg_B", None, &text_block(), b1),
            msg_line("msg_B", None, &tool_block("toolu_b1", "Read"), b2),
            idless_line(idless),
            result_line(),
        ];
        let (outcome, sink) = run_drain_with_cap(&lines, None);
        assert_eq!(outcome, runkon_runtimes::headless::DrainOutcome::Completed);

        let tokens = tokens_of(&sink);
        // A sends one event; B its first usage, then the growth; the ID-less line one.
        assert_eq!(tokens, vec![a, b1, [0, 4, 0, 0], idless]);

        let sum = tokens.iter().fold([0i64; 4], |acc, t| {
            [acc[0] + t[0], acc[1] + t[1], acc[2] + t[2], acc[3] + t[3]]
        });
        let expected = [
            a[0] + b2[0] + idless[0],
            a[1] + b2[1] + idless[1],
            a[2] + b2[2] + idless[2],
            a[3] + b2[3] + idless[3],
        ];
        assert_eq!(sum, expected, "each message's usage, once");
    }

    #[test]
    fn cost_turns_duration_parsed() {
        let (outcome, sink) = run_drain(&[
            r#"{"type":"result","result":"ok","total_cost_usd":0.42,"num_turns":7,"duration_ms":12345,"usage":{"input_tokens":100,"output_tokens":50}}"#,
        ]);
        assert_eq!(outcome, runkon_runtimes::headless::DrainOutcome::Completed);
        let events = sink.events.lock().unwrap();
        match &events[0] {
            RuntimeEvent::Completed {
                cost_usd,
                num_turns,
                duration_ms,
                input_tokens,
                output_tokens,
                ..
            } => {
                assert_eq!(*cost_usd, Some(0.42));
                assert_eq!(*num_turns, Some(7));
                assert_eq!(*duration_ms, Some(12345));
                assert_eq!(*input_tokens, Some(100));
                assert_eq!(*output_tokens, Some(50));
            }
            other => panic!("expected Completed event, got: {other:?}"),
        }
    }

    // ── ClaudeRuntime unit tests ──

    fn make_test_runtime(
        stall_threshold: Option<Duration>,
        max_turns: Option<u32>,
    ) -> ClaudeRuntime {
        ClaudeRuntime::new(ClaudeRuntimeOptions {
            permission_mode: PermissionMode::default(),
            binary_path: std::path::PathBuf::from("/nonexistent/agent-bin"),
            env: std::collections::HashMap::new(),
            log_path_for_run: Arc::new(|run_id| std::env::temp_dir().join(format!("{run_id}.log"))),
            argv_builder: Arc::new(|_| Err("test stub: no argv_builder configured".to_string())),
            stall_threshold,
            max_turns,
        })
    }

    fn make_request(run_id: &str) -> RuntimeRequest {
        RuntimeRequest {
            run_id: run_id.to_string(),
            agent_def: AgentDef {
                name: "test".to_string(),
                role: AgentRole::Reviewer,
                can_commit: false,
                model: None,
                runtime: "claude".to_string(),
                prompt: String::new(),
            },
            effective_runtime: "claude".to_string(),
            prompt: "p".to_string(),
            working_dir: std::path::PathBuf::from("/tmp"),
            model: None,
            extra_cli_args: vec![],
            plugin_dirs: vec![],
            resume_session_id: None,
            tracker: Arc::new(NoopTracker),
            event_sink: Arc::new(NoopEventSink),
        }
    }

    #[test]
    fn claude_runtime_options_env_field_round_trips() {
        let mut env = std::collections::HashMap::new();
        env.insert(
            "ANTHROPIC_BASE_URL".to_string(),
            "https://proxy.example.com".to_string(),
        );
        env.insert("ANTHROPIC_AUTH_TOKEN".to_string(), "test-token".to_string());

        let options = ClaudeRuntimeOptions {
            permission_mode: PermissionMode::default(),
            binary_path: std::path::PathBuf::from("/usr/local/bin/claude"),
            env: env.clone(),
            log_path_for_run: Arc::new(|run_id| std::env::temp_dir().join(format!("{run_id}.log"))),
            argv_builder: Arc::new(|_| Err("stub".to_string())),
            stall_threshold: None,
            max_turns: None,
        };

        assert_eq!(
            options.env.get("ANTHROPIC_BASE_URL").map(String::as_str),
            Some("https://proxy.example.com")
        );
        assert_eq!(
            options.env.get("ANTHROPIC_AUTH_TOKEN").map(String::as_str),
            Some("test-token")
        );
        assert_eq!(options.env.len(), 2);
    }

    #[test]
    fn spawn_rejects_path_traversal_run_id() {
        let runtime = make_test_runtime(None, None);
        let request = make_request("../../etc/cron.d/payload");
        let err = runtime
            .spawn_validated(&request)
            .expect_err("expected Err for path-traversal run_id");
        assert!(
            matches!(err, RuntimeError::InvalidInput(_)),
            "expected InvalidInput, got: {err:?}"
        );
    }

    #[test]
    fn spawn_rejects_slash_in_run_id() {
        let runtime = make_test_runtime(None, None);
        let request = make_request("run/id");
        assert!(runtime.spawn_validated(&request).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn poll_before_spawn_returns_failed() {
        let runtime = make_test_runtime(None, None);
        let result = runtime.poll("some-run-id", None, Duration::from_millis(10));
        assert!(
            matches!(result, Err(PollError::Failed(_))),
            "expected Failed, got: {result:?}"
        );
    }

    #[cfg(not(unix))]
    #[test]
    fn poll_fails_on_non_unix() {
        let runtime = make_test_runtime(None, None);
        let result = runtime.poll("some-run-id", None, Duration::from_millis(10));
        assert!(
            matches!(result, Err(PollError::Failed(_))),
            "expected Failed on non-Unix, got: {result:?}"
        );
    }

    #[test]
    fn is_alive_returns_false_when_no_pid() {
        let runtime = make_test_runtime(None, None);
        let run = make_test_run("claude", None);
        assert!(!runtime.is_alive(&run));
    }

    #[cfg(unix)]
    #[test]
    fn is_alive_returns_true_for_self() {
        let runtime = make_test_runtime(None, None);
        let run = make_test_run("claude", Some(std::process::id() as i64));
        assert!(runtime.is_alive(&run));
    }

    #[cfg(unix)]
    #[test]
    fn is_alive_returns_false_for_dead_pid() {
        let mut child = std::process::Command::new("true").spawn().unwrap();
        child.wait().unwrap();
        let dead_pid = child.id() as i64;
        let runtime = make_test_runtime(None, None);
        let run = make_test_run("claude", Some(dead_pid));
        assert!(!runtime.is_alive(&run));
    }

    #[test]
    fn cancel_with_no_handle_and_no_pid() {
        let runtime = make_test_runtime(None, None);
        let run = make_test_run("claude", None);
        assert!(runtime.cancel(&run).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn cancel_with_dead_pid_returns_ok() {
        let mut child = std::process::Command::new("true").spawn().unwrap();
        child.wait().unwrap();
        let dead_pid = child.id() as i64;
        let runtime = make_test_runtime(None, None);
        let run = make_test_run("claude", Some(dead_pid));
        assert!(runtime.cancel(&run).is_ok());
    }

    /// Inject a script child that forks a long-running grandchild, emits a result
    /// event, then blocks in `wait` — simulating claude waiting for cargo nextest.
    #[cfg(unix)]
    fn inject_script_child(runtime: &ClaudeRuntime) -> (u32, tempfile::NamedTempFile) {
        inject_script_child_with_tracker(runtime, Arc::new(NoopTracker))
    }

    #[cfg(unix)]
    fn inject_script_child_with_tracker(
        runtime: &ClaudeRuntime,
        tracker: Arc<dyn RunTracker>,
    ) -> (u32, tempfile::NamedTempFile) {
        use std::io::Write as _;
        use std::os::unix::process::CommandExt;
        use std::process::Stdio;

        let mut script = tempfile::NamedTempFile::new().expect("tempfile");
        writeln!(script, "sleep 300 &").unwrap();
        writeln!(script, r#"echo '{{"type":"result","result":"done"}}'"#).unwrap();
        writeln!(script, "wait").unwrap();

        let child = std::process::Command::new("sh")
            .arg(script.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .spawn()
            .expect("sh must be available");
        let handle = runkon_runtimes::headless::HeadlessHandle::from_child(child)
            .expect("HeadlessHandle from_child failed");
        let pid = handle.pid();
        *runtime.handle.lock().unwrap() = Some(handle);
        *runtime.tracker.lock().unwrap() = Some(tracker);
        *runtime.event_sink.lock().unwrap() = Some(Arc::new(NoopEventSink));
        *runtime.runtime_name.lock().unwrap() = Some("claude".to_string());
        (pid, script)
    }

    #[cfg(unix)]
    #[test]
    fn poll_returns_drained_result_when_host_row_still_running() {
        let runtime = make_test_runtime(None, None);
        let tracker = Arc::new(FixedRowTracker::new(make_test_run("claude", None)));
        let (_pgid, _script) = inject_script_child_with_tracker(&runtime, tracker);

        let handle = runtime
            .poll("drained-running", None, Duration::from_secs(30))
            .expect("poll should use the drained result");
        assert_eq!(handle.status, RunStatus::Completed);
        assert_eq!(handle.result_text.as_deref(), Some("done"));
    }

    #[cfg(unix)]
    #[test]
    fn poll_prefers_terminal_host_row() {
        let runtime = make_test_runtime(None, None);
        let mut row = make_test_run("claude", None);
        row.status = RunStatus::Completed;
        row.result_text = Some("from host".to_string());
        let (_pgid, _script) =
            inject_script_child_with_tracker(&runtime, Arc::new(FixedRowTracker::new(row)));

        let handle = runtime
            .poll("host-terminal", None, Duration::from_secs(30))
            .expect("poll should return the host row");
        assert_eq!(handle.result_text.as_deref(), Some("from host"));
    }

    /// After poll returns, the drain thread must kill the whole process group.
    #[cfg(unix)]
    #[test]
    fn poll_kills_leaked_grandchildren_after_result() {
        let runtime = make_test_runtime(None, None);
        let (pgid, _script) = inject_script_child(&runtime);

        // poll returns Ok built from the drained result event because
        // NoopTracker.get_run returns None; we are testing process-group cleanup, not DB.
        let _ = runtime.poll("pgkill-test", None, Duration::from_secs(30));

        // Assert the process group is dead within 10 s.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if !runkon_runtimes::process_utils::pid_is_alive(pgid) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "process group {pgid} still alive 10 s after poll returned"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Inject a long-running child so we can test poll without needing the real conductor binary.
    #[cfg(unix)]
    fn inject_sleep_child(runtime: &ClaudeRuntime, secs: u64) -> u32 {
        use std::os::unix::process::CommandExt;
        use std::process::Stdio;
        let child = std::process::Command::new("sleep")
            .arg(secs.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .spawn()
            .expect("sleep must be available");
        let handle = runkon_runtimes::headless::HeadlessHandle::from_child(child)
            .expect("HeadlessHandle from_child failed");
        let pid = handle.pid();
        *runtime.handle.lock().unwrap() = Some(handle);
        *runtime.tracker.lock().unwrap() = Some(Arc::new(NoopTracker));
        *runtime.event_sink.lock().unwrap() = Some(Arc::new(NoopEventSink));
        *runtime.runtime_name.lock().unwrap() = Some("claude".to_string());
        pid
    }

    #[cfg(unix)]
    #[test]
    fn poll_timeout_returns_no_result() {
        let runtime = make_test_runtime(None, None);
        let _pid = inject_sleep_child(&runtime, 60);
        let result = runtime.poll("timeout-run", None, Duration::from_millis(100));
        assert!(
            matches!(result, Err(PollError::NoResult)),
            "expected NoResult after timeout, got: {result:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn poll_shutdown_flag_returns_cancelled() {
        let runtime = make_test_runtime(None, None);
        let _pid = inject_sleep_child(&runtime, 60);
        let flag = Arc::new(AtomicBool::new(true));
        let result = runtime.poll("shutdown-run", Some(&flag), Duration::from_secs(300));
        assert!(
            matches!(result, Err(PollError::Cancelled)),
            "expected Cancelled when shutdown flag is set, got: {result:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn poll_returns_failed_on_stall() {
        let runtime = make_test_runtime(Some(Duration::from_millis(200)), None);
        let _pid = inject_sleep_child(&runtime, 60);
        let result = runtime.poll("stall-run", None, Duration::from_secs(30));
        assert!(
            matches!(result, Err(PollError::Failed(ref msg)) if msg.contains("stall_timeout")),
            "expected Failed(stall_timeout), got: {result:?}"
        );
    }

    /// Inject a child that emits 4 assistant JSONL events then exits (no result event).
    #[cfg(unix)]
    fn inject_turn_cap_child(runtime: &ClaudeRuntime) -> (u32, tempfile::NamedTempFile) {
        use std::io::Write as _;
        use std::os::unix::process::CommandExt;
        use std::process::Stdio;

        let assistant_line = r#"{"type":"assistant","usage":{"input_tokens":1,"output_tokens":1,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}}"#;
        let mut script = tempfile::NamedTempFile::new().expect("tempfile");
        for _ in 0..4 {
            writeln!(script, "echo '{assistant_line}'").unwrap();
        }

        let child = std::process::Command::new("sh")
            .arg(script.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .spawn()
            .expect("sh must be available");
        let handle = runkon_runtimes::headless::HeadlessHandle::from_child(child)
            .expect("HeadlessHandle from_child failed");
        let pid = handle.pid();
        *runtime.handle.lock().unwrap() = Some(handle);
        *runtime.tracker.lock().unwrap() = Some(Arc::new(NoopTracker));
        *runtime.event_sink.lock().unwrap() = Some(Arc::new(NoopEventSink));
        *runtime.runtime_name.lock().unwrap() = Some("claude".to_string());
        (pid, script)
    }

    #[cfg(unix)]
    #[test]
    fn poll_returns_failed_on_turn_cap() {
        let runtime = make_test_runtime(None, Some(3));
        let (_pid, _script) = inject_turn_cap_child(&runtime);
        let result = runtime.poll("turn-cap-run", None, Duration::from_secs(30));
        let err = result.expect_err("a stop at the turn limit is an error");
        assert!(
            matches!(err, PollError::TurnCapReached { turns: 3, limit: 3 }),
            "expected TurnCapReached {{ turns: 3, limit: 3 }}, got: {err:?}"
        );
        assert_eq!(err.to_string(), "turn_cap_reached: 3 turns");
    }

    /// Inject a child that runs `body` with `sh`, as `claude` would run.
    #[cfg(unix)]
    fn inject_sh_child(runtime: &ClaudeRuntime, body: &str) -> tempfile::NamedTempFile {
        use std::io::Write as _;
        use std::os::unix::process::CommandExt;
        use std::process::Stdio;

        let mut script = tempfile::NamedTempFile::new().expect("tempfile");
        writeln!(script, "{body}").unwrap();
        let child = std::process::Command::new("sh")
            .arg(script.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .spawn()
            .expect("sh must be available");
        let handle = runkon_runtimes::headless::HeadlessHandle::from_child(child)
            .expect("HeadlessHandle from_child failed");
        *runtime.handle.lock().unwrap() = Some(handle);
        *runtime.tracker.lock().unwrap() = Some(Arc::new(NoopTracker));
        *runtime.event_sink.lock().unwrap() = Some(Arc::new(NoopEventSink));
        *runtime.runtime_name.lock().unwrap() = Some("claude".to_string());
        script
    }

    /// An agent whose process dies of SIGTERM before a result is reported as ended by
    /// the signal, not as an ordinary end without a result.
    #[cfg(unix)]
    #[test]
    fn poll_returns_signalled_when_sigterm_ends_the_agent() {
        let runtime = make_test_runtime(None, None);
        let _script = inject_sh_child(&runtime, r#"echo '{"type":"system"}'; kill -TERM $$"#);
        let result = runtime.poll("sigterm-run", None, Duration::from_secs(30));
        let err = result.expect_err("a signal end is an error");
        assert!(
            // 15 is SIGTERM on Linux and macOS.
            matches!(err, PollError::Signalled { signal: 15 }),
            "expected Signalled(SIGTERM), got: {err:?}"
        );
        assert!(err.to_string().contains("SIGTERM"), "{err}");
    }

    /// An agent that exits with a code and no result is still `NoResult`.
    #[cfg(unix)]
    #[test]
    fn poll_returns_no_result_when_the_agent_exits_without_result() {
        let runtime = make_test_runtime(None, None);
        let _script = inject_sh_child(&runtime, r#"echo '{"type":"system"}'; exit 1"#);
        let result = runtime.poll("exit-run", None, Duration::from_secs(30));
        assert!(
            matches!(result, Err(PollError::NoResult)),
            "expected NoResult, got: {result:?}"
        );
    }
    // ── ClaudeLineEventParser tool-call tests ──

    fn tool_events(line: &str) -> Vec<RuntimeEvent> {
        let value: serde_json::Value = serde_json::from_str(line).unwrap();
        ClaudeLineEventParser::new().extra_events(&value)
    }

    #[test]
    fn tool_use_blocks_report_started_calls() {
        let events = tool_events(
            r#"{"type":"assistant","parent_tool_use_id":null,"message":{"content":[
                {"type":"text","text":"running tests"},
                {"type":"tool_use","id":"toolu_1","name":"Bash","input":{}},
                {"type":"tool_use","id":"toolu_2","name":"Read","input":{}}
            ]}}"#,
        );
        assert_eq!(events.len(), 2, "got: {events:?}");
        assert!(matches!(
            &events[0],
            RuntimeEvent::ToolCallStarted { id, runs_agent: false } if id == "toolu_1"
        ));
        assert!(matches!(
            &events[1],
            RuntimeEvent::ToolCallStarted { id, runs_agent: false } if id == "toolu_2"
        ));
    }

    #[test]
    fn subagent_tools_report_runs_agent() {
        for name in SUBAGENT_TOOL_NAMES {
            let line = format!(
                r#"{{"type":"assistant","message":{{"content":[{{"type":"tool_use","id":"toolu_9","name":"{name}","input":{{}}}}]}}}}"#
            );
            let events = tool_events(&line);
            assert!(
                matches!(
                    events.as_slice(),
                    [RuntimeEvent::ToolCallStarted { id, runs_agent: true }] if id == "toolu_9"
                ),
                "{name}: got {events:?}"
            );
        }
    }

    #[test]
    fn tool_result_blocks_report_ended_calls() {
        let events = tool_events(
            r#"{"type":"user","message":{"content":[
                {"type":"tool_result","tool_use_id":"toolu_1","content":"ok"},
                {"type":"tool_result","tool_use_id":"toolu_2","content":"ok"}
            ]}}"#,
        );
        assert_eq!(events.len(), 2, "got: {events:?}");
        assert!(matches!(&events[0], RuntimeEvent::ToolCallEnded { id } if id == "toolu_1"));
        assert!(matches!(&events[1], RuntimeEvent::ToolCallEnded { id } if id == "toolu_2"));
    }

    #[test]
    fn lines_from_inside_a_subagent_report_no_tool_calls() {
        assert!(tool_events(
            r#"{"type":"assistant","parent_tool_use_id":"toolu_9","message":{"content":[
                {"type":"tool_use","id":"toolu_10","name":"Bash","input":{}}
            ]}}"#,
        )
        .is_empty());
        assert!(tool_events(
            r#"{"type":"user","parent_tool_use_id":"toolu_9","message":{"content":[
                {"type":"tool_result","tool_use_id":"toolu_10","content":"ok"}
            ]}}"#,
        )
        .is_empty());
    }

    #[test]
    fn blocks_without_an_id_and_other_lines_report_nothing() {
        assert!(tool_events(
            r#"{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Bash"}]}}"#,
        )
        .is_empty());
        assert!(tool_events(
            r#"{"type":"user","message":{"content":[{"type":"tool_result","content":"ok"}]}}"#,
        )
        .is_empty());
        assert!(tool_events(r#"{"type":"user","message":{"content":"plain text"}}"#).is_empty());
        assert!(tool_events(r#"{"type":"system","subtype":"init"}"#).is_empty());
        assert!(tool_events(r#"{"type":"result","result":"done"}"#).is_empty());
    }

    #[test]
    fn drain_sends_tool_calls_to_the_sink() {
        let (outcome, sink) = run_drain(&[
            r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}],"usage":{"input_tokens":1,"output_tokens":1}}}"#,
            r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok"}]}}"#,
            r#"{"type":"result","result":"done"}"#,
        ]);
        assert_eq!(outcome, runkon_runtimes::headless::DrainOutcome::Completed);
        let events = sink.events.lock().unwrap();
        assert!(matches!(
            &events[0],
            RuntimeEvent::ToolCallStarted { id, runs_agent: false } if id == "toolu_1"
        ));
        assert!(matches!(&events[1], RuntimeEvent::Tokens { .. }));
        assert!(matches!(&events[2], RuntimeEvent::ToolCallEnded { id } if id == "toolu_1"));
        assert!(matches!(&events[3], RuntimeEvent::Completed { .. }));
    }

    // ── Output correction over a resumed session (#503) ──

    /// The `result` events of one Claude session resumed twice, as the ticket's
    /// evidence reports them: `total_cost_usd`, `duration_api_ms` and `modelUsage`
    /// cover the session so far; `num_turns`, `duration_ms` and `usage` this attempt.
    const RESUMED_SESSION_RESULTS: &str = include_str!("testdata/resumed_session_results.jsonl");

    /// The handle a host would build from a `result` line, parsed by the real parser.
    fn handle_from_result_line(line: &str) -> RunHandle {
        let (outcome, sink) = run_drain(&[line]);
        assert_eq!(outcome, runkon_runtimes::headless::DrainOutcome::Completed);
        let events = sink.events.lock().unwrap();
        let Some(RuntimeEvent::Completed {
            result_text,
            session_id,
            cost_usd,
            num_turns,
            duration_ms,
            input_tokens,
            output_tokens,
            cache_read_input_tokens,
            cache_creation_input_tokens,
        }) = events.last().cloned()
        else {
            panic!("expected a Completed event, got: {events:?}");
        };
        RunHandle {
            session_id,
            result_text,
            cost_usd,
            num_turns,
            duration_ms,
            input_tokens,
            output_tokens,
            cache_read_input_tokens,
            cache_creation_input_tokens,
            ..runkon_flow_executors::test_support::scripted_handle("")
        }
    }

    #[test]
    fn output_correction_records_a_resumed_sessions_cost_once() {
        use runkon_flow::output_schema::{FieldDef, FieldType, OutputSchema};
        use runkon_flow_executors::correction::run_agent_with_output_correction;
        use runkon_flow_executors::test_support::ScriptedRuntime;

        let handles: Vec<RunHandle> = RESUMED_SESSION_RESULTS
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(handle_from_result_line)
            .collect();
        assert_eq!(handles.len(), 3);
        let resumes = Arc::new(Mutex::new(Vec::new()));
        let runtime = ScriptedRuntime {
            results: Mutex::new(handles),
            resumes: resumes.clone(),
        };
        let schema = OutputSchema {
            name: "summary".to_string(),
            fields: vec![FieldDef {
                name: "summary".to_string(),
                required: true,
                field_type: FieldType::String,
                desc: None,
                examples: None,
            }],
            markers: None,
        };
        let request = RuntimeRequest {
            run_id: "run-1".to_string(),
            prompt: "work".to_string(),
            ..Default::default()
        };

        let out = run_agent_with_output_correction(
            &runtime,
            request,
            None,
            Duration::from_secs(1),
            Some(&schema),
        )
        .expect("the third attempt's output passes");

        assert_eq!(out.correction_attempts, 2);
        let session = Some("7b1d2c9e-3f4a-4b5c-8d6e-0f1a2b3c4d5e".to_string());
        assert_eq!(
            *resumes.lock().unwrap(),
            vec![None, session.clone(), session]
        );
        let cost = out.run.cost_usd.expect("a cost is recorded");
        assert!((cost - 0.000848).abs() < 1e-12, "cost: {cost}");
        assert_eq!(out.run.num_turns, Some(3));
        assert_eq!(out.run.duration_ms, Some(2700));
        assert_eq!(out.run.output_tokens, Some(137));
    }
}
