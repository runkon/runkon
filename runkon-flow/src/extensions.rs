use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;

/// Type-erased extension map for passing executor-specific data through `ActionParams`
/// without polluting the generic API surface.
///
/// Values are stored as `Arc<dyn Any + Send + Sync>` so cloning is cheap (Arc ref-count bump)
/// and the map can cross thread boundaries (required by `parallel.rs`'s per-thread copies).
#[derive(Default, Clone)]
pub struct Extensions {
    map: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

impl std::fmt::Debug for Extensions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Extensions")
            .field("len", &self.map.len())
            .finish()
    }
}

impl Extensions {
    /// Insert a value of type `T`, replacing any previously inserted value of the same type.
    pub fn insert<T: Any + Send + Sync + 'static>(&mut self, value: T) {
        self.map.insert(TypeId::of::<T>(), Arc::new(value));
    }

    /// Retrieve a cloned `Arc<T>` for a value of type `T`, if one was inserted.
    pub fn get<T: Any + Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.map
            .get(&TypeId::of::<T>())
            .and_then(|arc| arc.clone().downcast::<T>().ok())
    }
}

/// Claude-specific per-step parameters, passed through `ActionParams.extensions`.
/// Same convention as `OutputSchema`: executor-specific types live in extensions,
/// not on the shared `ActionParams` surface.
pub struct ClaudeActionParams {
    /// The host-enforced turn cap. A turn is one agent message as the runtime counts it
    /// (one `message.id`, however many stream lines it takes), not a stream line. With
    /// `Some(n)` the agent is given n whole turns.
    ///
    /// An executor that stops the agent at the limit should fail the attempt with
    /// [`EngineError::StepFailed`](crate::engine_error::EngineError::StepFailed) and
    /// [`StepFailureCause::TurnLimit`](crate::types::StepFailureCause::TurnLimit), so the
    /// engine retries such a stop once in a row at most (see `CallNode::retries`).
    pub max_turns: Option<u32>,
}

/// LLM-runtime rollup metrics, stored in the `Extensions` map on both
/// `WorkflowRun` and `WorkflowResult`. Only present when at least one
/// LLM-backed step ran and reported metrics via `metadata_keys`.
///
/// `model` is included here rather than on the harness-neutral `WorkflowRun`
/// because every LLM has a model identifier while non-LLM executors do not.
/// (Issue #2987 may revisit if a non-LLM "model" concept emerges.)
pub struct LlmRunMetrics {
    pub total_input_tokens: Option<i64>,
    pub total_output_tokens: Option<i64>,
    pub total_cache_read_input_tokens: Option<i64>,
    pub total_cache_creation_input_tokens: Option<i64>,
    pub total_turns: Option<i64>,
    pub total_cost_usd: Option<f64>,
    pub model: Option<String>,
}

/// Why a workflow run failed, inserted into `WorkflowResult.extensions` by the engine
/// when a run finishes failed (not cancelled).
///
/// `step_name` is `None` when the failure was a run-level error with no failed step row
/// (for example a body `EngineError`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunFailureCause {
    pub step_name: Option<String>,
    pub error: String,
    /// The structured cause of the failed step, when it has one, such as an agent stopped
    /// at its turn limit. Copied from the failed step row's
    /// [`failure_cause`](crate::types::WorkflowRunStep::failure_cause), so a cause read back
    /// from the store after an engine restart has it too. `None` for a run-level error and
    /// a failure with no cause of its own.
    pub cause: Option<crate::types::StepFailureCause>,
}

/// Why a workflow run was cancelled, inserted into `WorkflowResult.extensions` by the
/// engine when a run finishes cancelled. A parent's `call workflow` / `foreach` reads it
/// to tell a user cancel or an engine shutdown (which cancel the parent) from a failure.
#[derive(Debug, Clone, PartialEq)]
pub struct RunCancellationCause {
    pub reason: crate::cancellation_reason::CancellationReason,
}

/// Why a workflow run stopped, inserted into `WorkflowResult.extensions` by the engine
/// when a run finishes [`WorkflowRunStatus::Stopped`]. A parent's `call workflow` reads
/// it to stop the parent with the child's reason.
///
/// `step_name` is the step that stopped the run, or `None` for a DSL `stop` statement,
/// which records no step row. The reason is also stored in the run's `error`.
///
/// [`WorkflowRunStatus::Stopped`]: crate::status::WorkflowRunStatus::Stopped
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunStopCause {
    pub step_name: Option<String>,
    pub reason: String,
}

/// The failed earlier attempt of a step occurrence, inserted into
/// `ActionParams.extensions` on attempt 0 of a resumed occurrence whose latest recorded
/// row failed and has a `child_run_id`.
///
/// An executor can use `child_run_id` to look up that attempt's agent run and reuse its
/// output or session instead of starting over. DSL retries (`attempt > 0`) and fresh runs
/// never carry it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PriorStepAttempt {
    pub child_run_id: String,
    pub step_error: Option<String>,
}

/// Hears an agent's tool calls, for [`ToolCallReporter`]. Implemented by the engine; also
/// public so executors and tests can make a reporter of their own.
pub trait ToolCallListener: Send + Sync {
    /// The agent started the tool call `id`. `runs_agent`: the call runs another agent (a
    /// subagent), so the agent counts as working while it is open.
    fn started(&self, id: &str, runs_agent: bool);
    /// The tool call `id` ended.
    fn ended(&self, id: &str);
}

/// Where an agent executor reports its agent's tool calls.
///
/// The engine inserts one into `ActionParams.extensions` for an agent `call` step whose
/// pool place may be given back while its agent waits for long tool calls (see
/// [`LongToolCalls`](crate::pools::LongToolCalls)); there is none otherwise. An executor
/// that can tell its agent's tool calls apart reports each one's start and end with the
/// call's id; one that can't reports nothing, and the step keeps its place.
///
/// Cheap to clone; safe to call from any thread. A report after the step has ended is
/// ignored.
#[derive(Clone)]
pub struct ToolCallReporter(Arc<dyn ToolCallListener>);

impl ToolCallReporter {
    pub fn new(listener: Arc<dyn ToolCallListener>) -> Self {
        Self(listener)
    }

    /// Report that the agent started the tool call `id`.
    pub fn started(&self, id: &str, runs_agent: bool) {
        self.0.started(id, runs_agent);
    }

    /// Report that the tool call `id` ended.
    pub fn ended(&self, id: &str) {
        self.0.ended(id);
    }
}

impl std::fmt::Debug for ToolCallReporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolCallReporter").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_and_get_returns_value() {
        let mut ext = Extensions::default();
        ext.insert(42u32);
        let v = ext.get::<u32>().expect("should find u32");
        assert_eq!(*v, 42u32);
    }

    #[test]
    fn get_missing_type_returns_none() {
        let ext = Extensions::default();
        assert!(ext.get::<u32>().is_none());
    }

    #[test]
    fn insert_replaces_previous_value() {
        let mut ext = Extensions::default();
        ext.insert(1u32);
        ext.insert(2u32);
        let v = ext.get::<u32>().expect("should find u32");
        assert_eq!(*v, 2u32);
    }

    #[test]
    fn different_types_are_stored_independently() {
        let mut ext = Extensions::default();
        ext.insert(10u32);
        ext.insert("hello");
        assert_eq!(*ext.get::<u32>().unwrap(), 10u32);
        assert_eq!(*ext.get::<&str>().unwrap(), "hello");
    }

    #[test]
    fn clone_shares_arc_not_data() {
        let mut ext = Extensions::default();
        ext.insert(String::from("shared"));
        let cloned = ext.clone();
        let a = ext.get::<String>().unwrap();
        let b = cloned.get::<String>().unwrap();
        assert!(Arc::ptr_eq(&a, &b));
    }

    #[test]
    fn claude_action_params_round_trips() {
        let mut ext = Extensions::default();
        ext.insert(ClaudeActionParams {
            max_turns: Some(50),
        });
        let v = ext
            .get::<ClaudeActionParams>()
            .expect("should find ClaudeActionParams");
        assert_eq!(v.max_turns, Some(50));
    }

    #[test]
    fn llm_run_metrics_round_trips() {
        let mut ext = Extensions::default();
        ext.insert(LlmRunMetrics {
            total_input_tokens: Some(100),
            total_output_tokens: Some(200),
            total_cache_read_input_tokens: Some(50),
            total_cache_creation_input_tokens: Some(25),
            total_turns: Some(3),
            total_cost_usd: Some(0.05),
            model: Some("claude-opus-4".to_string()),
        });
        let v = ext
            .get::<LlmRunMetrics>()
            .expect("should find LlmRunMetrics");
        assert_eq!(v.total_input_tokens, Some(100));
        assert_eq!(v.total_output_tokens, Some(200));
        assert_eq!(v.total_cache_read_input_tokens, Some(50));
        assert_eq!(v.total_cache_creation_input_tokens, Some(25));
        assert_eq!(v.total_turns, Some(3));
        assert_eq!(v.total_cost_usd, Some(0.05));
        assert_eq!(v.model.as_deref(), Some("claude-opus-4"));
    }

    #[test]
    fn run_failure_cause_round_trips() {
        let mut ext = Extensions::default();
        ext.insert(RunFailureCause {
            step_name: Some("submit-review".into()),
            error: "exited 1".into(),
            cause: None,
        });
        let v = ext.get::<RunFailureCause>().expect("should find cause");
        assert_eq!(v.step_name.as_deref(), Some("submit-review"));
        assert_eq!(v.error, "exited 1");
    }
}
