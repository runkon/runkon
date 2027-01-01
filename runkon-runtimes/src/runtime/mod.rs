//! AgentRuntime trait and dispatch infrastructure (RFC 007).

pub mod cli;
pub mod script;

use std::borrow::Cow;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{atomic::AtomicBool, Arc};

use crate::agent_def::AgentDef;
use crate::config::RuntimeConfig;
use crate::error::{Result, RuntimeError};
use crate::headless::DrainOutcome;
use crate::permission::PermissionMode;
use crate::run::RunHandle;
use crate::tracker::{RunEventSink, RunTracker, RuntimeEvent};

/// Trait for resolving a runtime name to a boxed [`AgentRuntime`].
///
/// Abstracts over [`resolve_runtime`] so consumers (e.g. `ClaudeAgentExecutor`)
/// do not need to depend on the host crate's `Config` type directly.
pub trait RuntimeResolver: Send + Sync {
    fn resolve(&self, name: &str) -> Result<Box<dyn AgentRuntime>>;
}

/// Sealed capability token for `AgentRuntime::spawn_impl`.
pub mod private {
    pub struct Seal(());
    impl Seal {
        pub(super) fn new() -> Self {
            Self(())
        }
    }
}

/// Trait implemented by every agent runtime.
pub trait AgentRuntime {
    /// Launch the agent for `request`.
    fn spawn_impl(&self, request: &RuntimeRequest, _seal: private::Seal) -> Result<()>;

    /// Validates `request.run_id` then delegates to `spawn_impl`.
    fn spawn_validated(&self, request: &RuntimeRequest) -> Result<()> {
        crate::text_util::validate_run_id(&request.run_id)?;
        self.spawn_impl(request, private::Seal::new())
    }

    /// Block until the agent completes or is cancelled.
    fn poll(
        &self,
        run_id: &str,
        shutdown: Option<&Arc<AtomicBool>>,
        step_timeout: std::time::Duration,
    ) -> std::result::Result<RunHandle, PollError>;

    /// Returns true if the agent process / session represented by `run` is still live.
    fn is_alive(&self, run: &RunHandle) -> bool;

    /// Forcibly cancel the agent represented by `run`.
    fn cancel(&self, run: &RunHandle) -> Result<()>;
}

/// Per-invocation parameters passed to `AgentRuntime::spawn`.
///
/// The `model` field is a workflow-level *override*; the agent definition
/// also carries a `model` from its frontmatter. Runtimes should call
/// [`RuntimeRequest::resolved_model`] rather than reading `self.model`
/// directly so the override-then-frontmatter precedence is honored.
pub struct RuntimeRequest {
    pub run_id: String,
    pub agent_def: AgentDef,
    /// The post-`runtime_override` effective runtime name, set by the executor
    /// before constructing the request. All runtimes use this to record the
    /// runtime name via `record_pid_and_runtime` / `tracker.record_runtime`.
    pub effective_runtime: String,
    pub prompt: String,
    pub working_dir: PathBuf,
    /// Workflow-level model override. Cross-runtime — same convention as
    /// `ActionParams::model` in `runkon-flow`. `None` defers to agent frontmatter;
    /// call `resolved_model()` rather than reading this field directly.
    pub model: Option<String>,
    pub extra_cli_args: Vec<(Cow<'static, str>, Cow<'static, str>)>,
    pub plugin_dirs: Vec<String>,
    pub resume_session_id: Option<String>,
    pub tracker: Arc<dyn RunTracker>,
    pub event_sink: Arc<dyn RunEventSink>,
}

impl RuntimeRequest {
    /// Final model to launch the agent with: workflow-level override
    /// (`self.model`) wins; otherwise fall back to the agent file's
    /// frontmatter `model:` field. `None` means no model flag is set,
    /// and the spawned subprocess inherits the host's default.
    pub fn resolved_model(&self) -> Option<&str> {
        self.model.as_deref().or(self.agent_def.model.as_deref())
    }
}

impl Default for RuntimeRequest {
    fn default() -> Self {
        Self {
            run_id: String::new(),
            agent_def: crate::agent_def::AgentDef::default(),
            effective_runtime: String::new(),
            prompt: String::new(),
            working_dir: PathBuf::new(),
            model: None,
            extra_cli_args: vec![],
            plugin_dirs: vec![],
            resume_session_id: None,
            tracker: Arc::new(crate::tracker::NoopTracker),
            event_sink: Arc::new(crate::tracker::NoopEventSink),
        }
    }
}

/// Error returned by `AgentRuntime::poll`.
///
/// New variants may be added, so match with a wildcard arm.
#[derive(Debug)]
#[non_exhaustive]
pub enum PollError {
    /// Agent subprocess exited without emitting a `result` event.
    NoResult,
    /// Workflow shutdown was requested while the agent was running.
    Cancelled,
    /// Poll failed with an explanatory message.
    Failed(String),
    /// The agent was stopped at its turn limit (`RuntimeOptions::max_turns`).
    ///
    /// `turns` is the whole turns the runtime counted before it stopped the agent, and
    /// `limit` is the `max_turns` in effect. With the JSONL drain they are currently
    /// equal; they are kept apart so the shape holds if a runtime counts differently.
    /// The `Display` text is `turn_cap_reached: {turns} turns`, the text a turn-limit
    /// stop has always had.
    TurnCapReached {
        /// Whole turns counted before the stop.
        turns: u32,
        /// The turn limit in effect.
        limit: u32,
    },
    /// The agent's process was ended by SIGTERM, SIGINT or SIGHUP without a result, as
    /// far as the runtime can tell: maybe by a shutdown that stops the host too. `signal`
    /// is the signal's number (15 for SIGTERM). The runtime itself stopping the agent, at a
    /// shutdown flag, a timeout or a turn limit, is not this.
    Signalled {
        /// The signal number.
        signal: i32,
    },
}

impl PollError {
    /// A stop at the turn limit: `turns` whole turns were counted, and `max_turns` is the
    /// limit in effect (`turns` stands in when none was set, which a cap can't be without).
    pub fn turn_cap(turns: u32, max_turns: Option<u32>) -> Self {
        Self::TurnCapReached {
            turns,
            limit: max_turns.unwrap_or(turns),
        }
    }
}

/// What a runtime does when its drain loop stops the agent at the turn limit: log the stop
/// under `label`, mark the run failed with the error's text if it is still running, and
/// return the [`PollError::TurnCapReached`] for `poll` to give back.
pub fn fail_turn_cap(
    tracker: &dyn RunTracker,
    run_id: &str,
    label: &str,
    turns: u32,
    max_turns: Option<u32>,
) -> PollError {
    let err = PollError::turn_cap(turns, max_turns);
    let msg = err.to_string();
    tracing::warn!("{label}: {msg} for run {run_id}");
    if let Err(e) = tracker.mark_failed_if_running(run_id, &msg) {
        tracing::warn!("{label}: failed to persist turn-cap failure for {run_id}: {e}");
    }
    err
}

/// What a runtime does when its agent's process was ended by a shutdown signal without a
/// result: log the end under `label`, mark the run failed with the error's text if it is
/// still running, send a [`RuntimeEvent::Failed`] to `event_sink`, and return the
/// [`PollError::Signalled`] for `poll` to give back.
pub fn fail_signalled(
    tracker: &dyn RunTracker,
    event_sink: &dyn RunEventSink,
    run_id: &str,
    label: &str,
    signal: i32,
) -> PollError {
    let err = PollError::Signalled { signal };
    let msg = err.to_string();
    tracing::warn!("{label}: {msg} for run {run_id}");
    if let Err(e) = tracker.mark_failed_if_running(run_id, &msg) {
        tracing::warn!("{label}: failed to persist signal end for {run_id}: {e}");
    }
    event_sink.on_event(
        run_id,
        RuntimeEvent::Failed {
            error: msg,
            session_id: None,
        },
    );
    err
}

/// The decision a headless runtime makes once its drain ended: an end with no result
/// ([`DrainOutcome::NoResult`]) after `signal` (from [`no_result_signal`](crate::headless::no_result_signal))
/// is [`fail_signalled`]'s [`PollError::Signalled`]; any other outcome is `None`, for the
/// runtime's own handling.
pub fn signalled_no_result(
    outcome: DrainOutcome,
    signal: Option<i32>,
    tracker: &dyn RunTracker,
    event_sink: &dyn RunEventSink,
    run_id: &str,
    label: &str,
) -> Option<PollError> {
    match (outcome, signal) {
        (DrainOutcome::NoResult, Some(signal)) => {
            Some(fail_signalled(tracker, event_sink, run_id, label, signal))
        }
        _ => None,
    }
}

impl std::fmt::Display for PollError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoResult => write!(f, "agent exited without result"),
            Self::Cancelled => write!(f, "executor shutdown requested"),
            Self::Failed(msg) => write!(f, "{msg}"),
            Self::TurnCapReached { turns, .. } => write!(f, "turn_cap_reached: {turns} turns"),
            Self::Signalled { signal } => write!(
                f,
                "agent was ended by signal {signal} ({}) without result",
                crate::process_utils::signal_name(*signal)
            ),
        }
    }
}

/// Options injected at runtime construction time.
pub struct RuntimeOptions {
    /// Binary to spawn for headless re-invocation.
    pub binary_path: PathBuf,
    /// Per-runtime environment variable overrides injected into the spawned
    /// subprocess via `Command::envs()` (overlay — parent env is preserved).
    /// Use this for endpoint/auth vars like `ANTHROPIC_BASE_URL`.
    pub env: HashMap<String, String>,
    /// Where to write the per-run JSONL log of the agent's stdout stream.
    pub log_path_for_run: Arc<dyn Fn(&str) -> PathBuf + Send + Sync>,
    /// Where `CliRuntime` writes `<run_id>/output.json`.
    pub workspace_root: PathBuf,
    /// If `Some(t)`, the JSONL drain loop returns `StalledOut` when no output
    /// is received for longer than `t`. `None` disables stall detection.
    pub stall_threshold: Option<std::time::Duration>,
    /// If `Some(n)`, the agent is given n whole turns: the JSONL drain loop returns
    /// `TurnCapReached(n)` at the first line of turn n+1. What a turn is, the runtime's
    /// parser decides: for Claude one model message (one `message.id`, however many
    /// stream lines it takes), for Gemini one tool call. `None` disables the turn cap.
    ///
    /// A runtime that stops the agent at the limit returns
    /// [`PollError::TurnCapReached`] from `poll`, with the turns counted and this limit,
    /// so the caller can tell the stop from any other failure.
    pub max_turns: Option<u32>,
}

/// Resolve a runtime name to a boxed `AgentRuntime` implementation.
///
/// Built-in types are `cli` and `script`. The `claude` built-in has been
/// extracted to `runkon-anthropic`; wire `ClaudeRuntime` via your
/// `RuntimeResolver` implementation instead.
pub fn resolve_runtime(
    name: &str,
    _permission_mode: PermissionMode,
    runtimes: &HashMap<String, RuntimeConfig>,
    options: &RuntimeOptions,
) -> Result<Box<dyn AgentRuntime>> {
    let rt_config = runtimes.get(name).ok_or_else(|| {
        RuntimeError::Config(format!(
            "unknown runtime '{name}' — add a `[runtimes.{name}]` section to your host config"
        ))
    })?;
    match rt_config.runtime_type.as_deref().unwrap_or("cli") {
        "cli" => Ok(Box::new(cli::CliRuntime::new(
            rt_config.clone(),
            options.workspace_root.clone(),
        ))),
        "script" => Ok(Box::new(script::ScriptRuntime::new(rt_config.clone()))),
        t => Err(RuntimeError::Config(format!(
            "unsupported runtime type '{t}' for '{name}'"
        ))),
    }
}

/// Reject `RuntimeConfig.env` entries the OS cannot pass to a subprocess as written:
/// an empty key, or a key or value containing `=` (key only) or NUL.
pub(crate) fn validate_config_env(env: &HashMap<String, String>, runtime: &str) -> Result<()> {
    for (key, value) in env {
        if key.is_empty() || key.contains('=') || key.contains('\0') {
            return Err(RuntimeError::Config(format!(
                "{runtime}: invalid `env` key {key:?}: it must be non-empty and must not \
                 contain '=' or NUL"
            )));
        }
        if value.contains('\0') {
            return Err(RuntimeError::Config(format!(
                "{runtime}: `env` value for {key:?} must not contain NUL"
            )));
        }
    }
    Ok(())
}

/// Extract a value from a serde_json::Value using a dot-separated path.
pub fn extract_json_path<'a>(
    value: &'a serde_json::Value,
    path: &str,
) -> Option<Cow<'a, serde_json::Value>> {
    let parts: Vec<&str> = path.split('.').collect();
    extract_path_recursive(value, &parts)
}

fn extract_path_recursive<'a>(
    value: &'a serde_json::Value,
    parts: &[&str],
) -> Option<Cow<'a, serde_json::Value>> {
    if parts.is_empty() {
        return Some(Cow::Borrowed(value));
    }
    let head = parts[0];
    let tail = &parts[1..];
    if head == "*" {
        match value {
            serde_json::Value::Object(m) => {
                if tail.is_empty() {
                    return Some(Cow::Owned(serde_json::Value::Array(
                        m.values().cloned().collect(),
                    )));
                }
                let sum: f64 = m
                    .values()
                    .filter_map(|child| extract_path_recursive(child, tail))
                    .filter_map(|v| v.as_f64())
                    .sum();
                return Some(Cow::Owned(serde_json::json!(sum)));
            }
            serde_json::Value::Array(a) => {
                if tail.is_empty() {
                    return Some(Cow::Borrowed(value));
                }
                let sum: f64 = a
                    .iter()
                    .filter_map(|child| extract_path_recursive(child, tail))
                    .filter_map(|v| v.as_f64())
                    .sum();
                return Some(Cow::Owned(serde_json::json!(sum)));
            }
            _ => return None,
        }
    }
    match value {
        serde_json::Value::Object(m) => {
            let child = m.get(head)?;
            extract_path_recursive(child, tail)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_def::{AgentDef, AgentRole};
    use crate::tracker::NoopEventSink;
    use serde_json::json;
    use test_util::NoopTracker;

    #[test]
    fn fail_signalled_sends_a_failed_event_and_returns_the_signal() {
        let sink = crate::test_support::RecordingSink::default();
        let err = fail_signalled(&NoopTracker, &sink, "r", "TestRuntime", 15);
        assert!(matches!(err, PollError::Signalled { signal: 15 }));
        let events = sink.events.lock().unwrap();
        assert!(
            matches!(&events[..], [RuntimeEvent::Failed { error, .. }] if *error == err.to_string()),
            "{events:?}"
        );
    }

    #[test]
    fn signalled_no_result_only_for_no_result_with_a_signal() {
        let sink = crate::test_support::RecordingSink::default();
        let call = |outcome, signal| {
            signalled_no_result(outcome, signal, &NoopTracker, &sink, "r", "TestRuntime")
        };
        assert!(matches!(
            call(DrainOutcome::NoResult, Some(15)),
            Some(PollError::Signalled { signal: 15 })
        ));
        assert!(call(DrainOutcome::NoResult, None).is_none());
        assert!(call(DrainOutcome::Completed, Some(15)).is_none());
        assert_eq!(sink.events.lock().unwrap().len(), 1);
    }

    #[test]
    fn validate_config_env_accepts_valid_entries() {
        let env = HashMap::from([("K".to_string(), "a b=c".to_string())]);
        assert!(validate_config_env(&env, "rt").is_ok());
    }

    #[test]
    fn validate_config_env_rejects_nul_in_value() {
        let env = HashMap::from([("K".to_string(), "a\0b".to_string())]);
        let err = validate_config_env(&env, "rt").unwrap_err();
        assert!(matches!(&err, RuntimeError::Config(m) if m.contains("must not contain NUL")));
    }

    fn make_request(req_model: Option<&str>, def_model: Option<&str>) -> RuntimeRequest {
        RuntimeRequest {
            run_id: "r".to_string(),
            agent_def: AgentDef {
                name: "test".to_string(),
                role: AgentRole::Reviewer,
                can_commit: false,
                model: def_model.map(String::from),
                runtime: "claude".to_string(),
                prompt: String::new(),
            },
            effective_runtime: "claude".to_string(),
            prompt: "p".to_string(),
            working_dir: PathBuf::from("/tmp"),
            model: req_model.map(String::from),
            extra_cli_args: vec![],
            plugin_dirs: vec![],
            resume_session_id: None,
            tracker: Arc::new(NoopTracker),
            event_sink: Arc::new(NoopEventSink),
        }
    }

    #[test]
    fn resolved_model_prefers_request_override_over_agent_def() {
        let req = make_request(Some("sonnet"), Some("haiku"));
        assert_eq!(req.resolved_model(), Some("sonnet"));
    }

    #[test]
    fn resolved_model_falls_back_to_agent_def() {
        let req = make_request(None, Some("claude-sonnet-4-6"));
        assert_eq!(req.resolved_model(), Some("claude-sonnet-4-6"));
    }

    #[test]
    fn resolved_model_returns_none_when_neither_set() {
        let req = make_request(None, None);
        assert_eq!(req.resolved_model(), None);
    }

    #[test]
    fn test_extract_simple_field() {
        let v = json!({"response": "hello", "status": "ok"});
        assert_eq!(
            extract_json_path(&v, "response").as_deref(),
            Some(&json!("hello"))
        );
    }

    #[test]
    fn test_extract_nested_field() {
        let v = json!({"stats": {"total": 42}});
        assert_eq!(
            extract_json_path(&v, "stats.total").as_deref(),
            Some(&json!(42))
        );
    }

    #[test]
    fn test_extract_wildcard_sum() {
        let v = json!({
            "models": {
                "a": {"tokens": {"total": 100}},
                "b": {"tokens": {"total": 200}}
            }
        });
        let result = extract_json_path(&v, "models.*.tokens.total");
        assert!(result.is_some());
        let n = result.unwrap().as_f64().unwrap();
        assert!((n - 300.0).abs() < 0.01);
    }

    #[test]
    fn test_extract_missing_returns_none() {
        let v = json!({"a": 1});
        assert!(extract_json_path(&v, "b").is_none());
    }

    #[test]
    fn turn_cap_takes_the_limit_or_the_count_when_there_is_none() {
        assert!(matches!(
            PollError::turn_cap(7, Some(5)),
            PollError::TurnCapReached { turns: 7, limit: 5 }
        ));
        assert!(matches!(
            PollError::turn_cap(7, None),
            PollError::TurnCapReached { turns: 7, limit: 7 }
        ));
    }

    #[test]
    fn fail_turn_cap_marks_the_run_failed_with_the_turn_cap_text() {
        use std::sync::Mutex;

        #[derive(Default)]
        struct FailedRuns(Mutex<Vec<(String, String)>>);
        impl RunTracker for FailedRuns {
            fn record_pid(&self, _: &str, _: u32) -> Result<()> {
                Ok(())
            }
            fn record_runtime(&self, _: &str, _: &str) -> Result<()> {
                Ok(())
            }
            fn mark_cancelled(&self, _: &str) -> Result<()> {
                Ok(())
            }
            fn mark_failed_if_running(&self, run_id: &str, reason: &str) -> Result<()> {
                self.0
                    .lock()
                    .unwrap()
                    .push((run_id.to_string(), reason.to_string()));
                Ok(())
            }
            fn get_run(&self, _: &str) -> Result<Option<RunHandle>> {
                Ok(None)
            }
        }

        let tracker = FailedRuns::default();
        let err = fail_turn_cap(&tracker, "run-1", "TestRuntime", 5, Some(4));
        assert!(matches!(
            err,
            PollError::TurnCapReached { turns: 5, limit: 4 }
        ));
        assert_eq!(
            *tracker.0.lock().unwrap(),
            vec![("run-1".to_string(), "turn_cap_reached: 5 turns".to_string())]
        );
    }

    #[test]
    fn turn_cap_reached_keeps_the_turn_cap_text() {
        let err = PollError::TurnCapReached {
            turns: 40,
            limit: 40,
        };
        assert_eq!(err.to_string(), "turn_cap_reached: 40 turns");
    }

    // ── resolve_runtime tests ────────────────────────────────────────────────

    fn make_test_options(env: HashMap<String, String>) -> RuntimeOptions {
        RuntimeOptions {
            binary_path: PathBuf::from("/bin/sh"),
            env,
            log_path_for_run: Arc::new(|run_id: &str| PathBuf::from(format!("/tmp/{run_id}.log"))),
            workspace_root: PathBuf::from("/tmp"),
            stall_threshold: None,
            max_turns: None,
        }
    }

    #[test]
    fn resolve_runtime_named_cli_type_regression() {
        let mut runtimes = HashMap::new();
        let rt = crate::config::RuntimeConfig {
            runtime_type: Some("cli".to_string()),
            binary: Some("echo".to_string()),
            ..crate::config::RuntimeConfig::default()
        };
        runtimes.insert("my-cli".to_string(), rt);
        let options = make_test_options(HashMap::new());
        let result = resolve_runtime(
            "my-cli",
            crate::permission::PermissionMode::Default,
            &runtimes,
            &options,
        );
        assert!(result.is_ok(), "named 'cli' type runtime must resolve");
    }

    #[test]
    fn resolve_runtime_unknown_name_is_error() {
        let runtimes = HashMap::new();
        let options = make_test_options(HashMap::new());
        let result = resolve_runtime(
            "nonexistent",
            crate::permission::PermissionMode::Default,
            &runtimes,
            &options,
        );
        assert!(result.is_err(), "unknown runtime name must return Err");
        let msg = match result {
            Err(e) => e.to_string(),
            Ok(_) => panic!("expected error, got ok"),
        };
        assert!(
            msg.contains("nonexistent"),
            "error must mention runtime name"
        );
    }
}

/// Helper to mark a run as cancelled via a tracker stored in a `Mutex<Option<Arc<dyn RunTracker>>>`.
pub(crate) fn mark_cancelled_via_tracker(
    tracker_mtx: &std::sync::Mutex<Option<std::sync::Arc<dyn RunTracker>>>,
    run_id: &str,
    context: &str,
) {
    if let Some(ref tracker) = tracker_mtx.lock().unwrap_or_else(|e| e.into_inner()).take() {
        if let Err(e) = tracker.mark_cancelled(run_id) {
            tracing::warn!("{context}: failed to mark run {run_id} cancelled: {e}");
        }
    }
}

/// Best-effort: mark a run as cancelled and log a uniform warning if the DB
/// write fails. Used by every runtime's poll loop in shutdown/timeout
/// branches; the runtime-specific subprocess kill is left to the caller
/// because it differs by runtime (PID-based vs `Child::kill`).
pub(crate) fn mark_cancelled_with_reason(
    tracker: &dyn RunTracker,
    run_id: &str,
    context: &str,
    reason: &str,
) {
    if let Err(e) = tracker.mark_cancelled(run_id) {
        tracing::warn!("{context}: failed to mark run {run_id} cancelled on {reason}: {e}");
    }
}

/// Best-effort: record the subprocess pid and runtime name on the tracker,
/// logging warnings on failure rather than aborting spawn.
pub(crate) fn record_pid_and_runtime(
    tracker: &dyn RunTracker,
    run_id: &str,
    pid: u32,
    runtime: &str,
    context: &str,
) {
    if let Err(e) = tracker.record_pid(run_id, pid) {
        tracing::warn!("{context}: failed to persist subprocess pid {pid} for run {run_id}: {e}");
    }
    if let Err(e) = tracker.record_runtime(run_id, runtime) {
        tracing::warn!("{context}: failed to persist runtime '{runtime}' for run {run_id}: {e}");
    }
}

#[cfg(test)]
pub mod test_util {
    use crate::error::Result;
    use crate::run::{RunHandle, RunStatus};
    use crate::tracker::RunTracker;

    pub struct NoopTracker;

    impl RunTracker for NoopTracker {
        fn record_pid(&self, _run_id: &str, _pid: u32) -> Result<()> {
            Ok(())
        }
        fn record_runtime(&self, _run_id: &str, _name: &str) -> Result<()> {
            Ok(())
        }
        fn mark_cancelled(&self, _run_id: &str) -> Result<()> {
            Ok(())
        }
        fn mark_failed_if_running(&self, _run_id: &str, _reason: &str) -> Result<()> {
            Ok(())
        }
        fn get_run(&self, _run_id: &str) -> Result<Option<RunHandle>> {
            Ok(None)
        }
    }

    pub fn make_test_run(runtime: &str, subprocess_pid: Option<i64>) -> RunHandle {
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
}
