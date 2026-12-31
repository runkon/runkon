use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::cancellation_reason::CancellationReason;
use crate::status::WorkflowStepStatus;

/// A single workflow engine event with timestamp and run identity.
#[derive(Debug, Clone)]
pub struct EngineEventData {
    /// Unix timestamp (seconds) when the event was emitted.
    pub timestamp: u64,
    /// The workflow run ID this event belongs to.
    pub run_id: String,
    /// The event payload.
    pub event: EngineEvent,
}

impl EngineEventData {
    pub fn new(run_id: String, event: EngineEvent) -> Self {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        Self {
            timestamp,
            run_id,
            event,
        }
    }
}

/// Workflow engine event variants emitted after each DB-write state transition.
///
/// Marked `#[non_exhaustive]` so downstream crates must handle an `_` arm —
/// future variants can be added without breaking existing sinks.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub enum EngineEvent {
    // Run lifecycle
    RunStarted {
        workflow_name: String,
    },
    RunCompleted {
        succeeded: bool,
    },
    RunResumed {
        workflow_name: String,
    },
    RunCancelled {
        reason: CancellationReason,
    },
    /// The run ended [`WorkflowRunStatus::Stopped`](crate::status::WorkflowRunStatus::Stopped):
    /// a step stopped it on purpose. Emitted instead of `RunCompleted`.
    RunStopped {
        reason: String,
    },
    /// The run suspended: the pool place its next step needs was not free, so it went
    /// `waiting` with `WaitingOn::Resource` and released its lease and places. Not an
    /// ending; `FlowEngine::resume` continues it once the place is granted. `run_id` is
    /// the run that waits (a descendant when the suspension came up from a child run).
    RunSuspended {
        run_id: String,
        pool: crate::types::PoolKey,
        step: String,
    },
    /// The run paused: a person asked for a pause of its tree
    /// ([`PauseRequest`](crate::types::PauseRequest)), so it started nothing more, went
    /// `waiting` with `WaitingOn::Paused` and released its lease and places. Not an ending;
    /// `FlowEngine::resume` continues it from `step`. `run_id` is the run where the pause
    /// took effect (a descendant when it came up from a child run).
    RunPaused {
        run_id: String,
        by: String,
        reason: Option<String>,
        step: String,
    },
    /// A paused run was resumed: emitted after `RunResumed`. `by` is who had asked for the
    /// pause that ended.
    RunUnpaused {
        by: String,
    },
    // Step lifecycle
    /// A step attempt started: emitted once per attempt by every step kind (`call`,
    /// `script`, gates, `call workflow`, `parallel`, `foreach`), after its step row is
    /// written. A retry emits `StepRetrying` and then a new `StepStarted`. A human gate
    /// emits it when it starts waiting; a gate resumed on its waiting row does not emit
    /// it again. A `parallel` block emits it under the name `parallel(<label>, …)`, before
    /// its calls. A step skipped by its condition, or already completed on resume, emits
    /// nothing.
    StepStarted {
        step_name: String,
    },
    /// A step attempt reached a terminal status, after the status is written: one per
    /// `StepStarted`. `succeeded` is `status == Completed`. A waiting gate step that is
    /// settled because its run was cancelled emits no `StepCompleted` (the backend
    /// settles it inside the run-status write), nor does a gate answered while no engine
    /// was running it (resume finds it already completed).
    StepCompleted {
        step_name: String,
        succeeded: bool,
        status: WorkflowStepStatus,
    },
    StepRetrying {
        step_name: String,
        attempt: u32,
    },
    /// A running script step reported new progress with a
    /// [`PROGRESS_MARKER`](crate::constants::PROGRESS_MARKER) line. Emitted after the value
    /// is written to the step's row, at most once per
    /// [`PROGRESS_INTERVAL`](crate::constants::PROGRESS_INTERVAL) per step, and the last
    /// progress always before the step's `StepCompleted`. For display only.
    StepProgress {
        step_name: String,
        progress: crate::types::StepProgress,
    },
    /// What a running script step says it waits for changed: it started waiting, its wait
    /// changed, or the wait ended (`None`). Emitted after the value is written to the
    /// step's row, at most once per change of the wait. The same wait sent again emits
    /// nothing. Waits that came and went between two writes aren't emitted, but the last
    /// wait of a burst always arrives, and `None` comes before the step's `StepCompleted`
    /// when a wait was open. For display and notification only.
    StepWaitChanged {
        step_name: String,
        wait: Option<crate::types::ScriptWait>,
    },
    // Gate
    GateWaiting {
        gate_name: String,
    },
    GateResolved {
        gate_name: String,
        approved: bool,
    },
    // Fan-out
    FanOutItemsCollected {
        count: usize,
    },
    FanOutItemStarted {
        item_id: String,
    },
    FanOutItemCompleted {
        item_id: String,
        succeeded: bool,
    },
    // Metrics
    MetricsUpdated {
        total_cost: f64,
        total_turns: i64,
        total_duration_ms: i64,
    },
    // Panic capture
    Panicked {
        message: String,
        backtrace: String,
    },
}

/// Observability sink that receives engine events after each DB-write state transition.
///
/// # Contract
///
/// - **DB writes happen before emit**: subscribers never observe pre-persistence state.
/// - **Slow sinks block the engine**: sinks that need async offload must implement it
///   internally (e.g. send over a channel, not await a future).
/// - **Panics are caught**: the engine wraps each `emit` call in `catch_unwind` and
///   logs panics; they do not abort the run.
pub trait EventSink: Send + Sync + 'static {
    fn emit(&self, event: &EngineEventData);
}

/// Emit an event to all sinks, catching and logging any panics.
///
/// Panics are caught per-sink so one bad sink cannot abort the run or silence
/// subsequent sinks. The `run_id` is included in the warning for debuggability.
pub fn emit_to_sinks(run_id: &str, event: EngineEvent, sinks: &[Arc<dyn EventSink>]) {
    if sinks.is_empty() {
        return;
    }
    let data = EngineEventData::new(run_id.to_string(), event);
    for sink in sinks.iter() {
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            sink.emit(&data);
        }))
        .is_err()
        {
            tracing::warn!(
                run_id = %run_id,
                "EventSink::emit panicked — continuing with remaining sinks"
            );
        }
    }
}
