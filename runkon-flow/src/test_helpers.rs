use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::dsl::{AgentRef, CallNode, WorkflowDef, WorkflowNode, WorkflowTrigger};
use crate::events::{EngineEventData, EventSink};
use crate::traits::action_executor::{ActionParams, StepInfo};
use crate::traits::persistence::prelude::*;
use crate::traits::persistence::NewRun;
use crate::traits::run_context::{NoopRunContext, RunContext};
use crate::types::StepProgress;

pub fn make_run_ctx() -> Arc<dyn RunContext> {
    Arc::new(
        NoopRunContext::default()
            .with_run_id("r1")
            .with_workflow_name("wf"),
    )
}

/// Create a manually triggered run of workflow `wf` and return its id.
pub fn create_test_run(persistence: &dyn WorkflowPersistence) -> String {
    persistence
        .create_run(
            NewRun {
                workflow_name: "wf".to_string(),
                parent_run_id: String::new(),
                dry_run: false,
                trigger: "manual".to_string(),
                definition_snapshot: None,
                parent_workflow_run_id: None,
            },
            chrono::Utc::now(),
        )
        .unwrap()
        .id
}

pub fn step_progress(doing: &str, done: Option<u64>, total: Option<u64>) -> StepProgress {
    StepProgress {
        doing: doing.to_string(),
        done,
        total,
    }
}

pub fn make_step_info() -> StepInfo {
    StepInfo {
        step_id: "step-1".to_string(),
        step_timeout: Duration::from_secs(60),
    }
}

pub fn make_params(name: &str) -> ActionParams {
    ActionParams {
        name: name.to_string(),
        inputs: Arc::new(HashMap::new()),
        retries_remaining: 0,
        retry_error: None,
        snippets: vec![],
        dry_run: false,
        gate_feedback: None,
        extensions: crate::extensions::Extensions::default(),
        model: None,
        as_identity: None,
        plugin_dirs: vec![],
    }
}

/// Collects all emitted events for post-run inspection.
pub struct VecSink {
    pub events: Mutex<Vec<EngineEventData>>,
}

impl VecSink {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(Vec::new()),
        })
    }

    pub fn collected(&self) -> Vec<EngineEventData> {
        self.events.lock().unwrap().clone()
    }
}

impl EventSink for VecSink {
    fn emit(&self, event: &EngineEventData) {
        self.events.lock().unwrap().push(event.clone());
    }
}

/// Forwards events to a `VecSink` — used so tests keep an `Arc<VecSink>` to read
/// collected events after `run()` completes while `FlowEngineBuilder` owns the sink.
pub struct ForwardSink(pub Arc<VecSink>);

impl EventSink for ForwardSink {
    fn emit(&self, event: &EngineEventData) {
        self.0.emit(event);
    }
}

pub fn make_def(name: &str, body: Vec<WorkflowNode>) -> WorkflowDef {
    WorkflowDef {
        name: name.to_string(),
        title: None,
        description: String::new(),
        trigger: WorkflowTrigger::Manual,
        schedule: None,
        targets: vec![],
        group: None,
        inputs: vec![],
        body,
        always: vec![],
        source_path: "test.wf".to_string(),
    }
}

pub fn call_node(agent: &str) -> WorkflowNode {
    WorkflowNode::Call(CallNode {
        optional: false,
        agent: AgentRef::Name(agent.to_string()),
        retries: 0,
        on_fail: None,
        output: None,
        with: vec![],
        as_identity: None,
        plugin_dirs: vec![],
        timeout: None,
        max_turns: None,
        require_output: None,
        resource: None,
    })
}

/// **Test-only.** Constructs an `ExecutionState` with `lease_generation: Some(0)` to
/// satisfy [`CountingPersistence`] invariants in unit tests. Do not use this from
/// production code — use [`crate::flow_engine::FlowEngine::run_workflow`] or
/// [`crate::flow_engine::FlowEngine::run_child`] instead. Production callers that
/// reach for this helper inherit a fake-acquired lease and bypass the
/// lease-acquisition codepath.
///
/// Caller passes the persistence and a `workflow_run_id` (the two fields nearly every
/// test customizes); other fields can be overridden after construction since
/// `ExecutionState`'s fields are `pub`.
pub fn make_test_execution_state(
    persistence: Arc<dyn crate::traits::persistence::WorkflowPersistence>,
    workflow_run_id: String,
) -> crate::engine::ExecutionState {
    use crate::cancellation::CancellationToken;
    use crate::engine::ExecutionState;
    use crate::traits::action_executor::ActionRegistry;
    use crate::traits::item_provider::ItemProviderRegistry;
    use crate::traits::run_context::NoopRunContext;
    use crate::traits::script_env_provider::NoOpScriptEnvProvider;
    use crate::types::WorkflowExecConfig;

    ExecutionState {
        persistence,
        action_registry: Arc::new(ActionRegistry::new(HashMap::new(), None)),
        script_env_provider: Arc::new(NoOpScriptEnvProvider),
        workflow_run_id,
        workflow_name: "wf".into(),
        run_ctx: Arc::new(NoopRunContext::default())
            as Arc<dyn crate::traits::run_context::RunContext>,
        extra_plugin_dirs: vec![],
        model: None,
        exec_config: WorkflowExecConfig::default(),
        inputs: HashMap::new(),
        parent_run_id: String::new(),
        depth: 0,
        target_label: None,
        step_results: HashMap::new(),
        contexts: vec![],
        position: 0,
        all_succeeded: true,
        total_cost: 0.0,
        total_turns: 0,
        total_duration_ms: 0,
        total_input_tokens: 0,
        total_output_tokens: 0,
        total_cache_read_input_tokens: 0,
        total_cache_creation_input_tokens: 0,
        has_llm_metrics: false,
        last_gate_feedback: None,
        gate_feedback_by_gate: HashMap::new(),
        block_output: None,
        block_with: vec![],
        resume_ctx: None,
        default_as_identity: None,
        gate_resolvers: Default::default(),
        triggered_by_hook: false,
        schema_resolver: None,
        child_runner: None,
        last_heartbeat_at: ExecutionState::new_heartbeat(),
        registry: Arc::new(ItemProviderRegistry::new()),
        event_sinks: Arc::from(vec![]),
        cancellation: CancellationToken::new(),
        current_execution_id: Arc::new(Mutex::new(None)),
        owner_token: None,
        // Runs created via CountingPersistence start at generation=0; match that
        // so update_step's generation check passes in executor-level tests.
        lease_generation: Some(0),
        pools: Default::default(),
    }
}

/// Make the engine wait `wait` instead of 10 seconds after a step of the run `run_id` was
/// ended by a signal (SIGTERM, SIGINT or SIGHUP, or a script's exit 143, 130 or 129), so a
/// test needn't wait 10 real seconds. Only for that run; [`clear_signal_end_wait`] undoes it.
pub fn set_signal_end_wait(run_id: &str, wait: Duration) {
    crate::executors::SIGNAL_END_WAIT_OVERRIDES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get_or_insert_with(HashMap::new)
        .insert(run_id.to_string(), wait);
}

/// Undo [`set_signal_end_wait`] for the run `run_id`.
pub fn clear_signal_end_wait(run_id: &str) {
    if let Some(m) = crate::executors::SIGNAL_END_WAIT_OVERRIDES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_mut()
    {
        m.remove(run_id);
    }
}

/// `WorkflowPersistence` decorator that delegates to `InMemoryWorkflowPersistence`
/// and lets tests force `is_run_cancelled` to return true at will, make the next gate
/// approve/reject writes fail, or make gate-approval reads fail.
/// How an injected `set_run_waiting` fails.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum WaitWriteFault {
    /// The write returns an error.
    Error,
    /// The write changes no row because a cancel landed first.
    Cancelled,
    /// The write changes no row because the lease is no longer the writer's.
    Refused,
}

pub struct CountingPersistence {
    inner: crate::persistence_memory::InMemoryWorkflowPersistence,
    cancelled: std::sync::atomic::AtomicBool,
    failing_gate_writes: std::sync::atomic::AtomicUsize,
    failing_gate_reads: std::sync::atomic::AtomicBool,
    next_failing_gate_reads: std::sync::atomic::AtomicUsize,
    failing_step_reads: std::sync::atomic::AtomicBool,
    failing_cancel_reads: std::sync::atomic::AtomicBool,
    wait_write_fault: std::sync::Mutex<Option<WaitWriteFault>>,
    progress_writes: std::sync::Mutex<Vec<crate::traits::persistence::StepProgressUpdate>>,
    fail_usage_writes: std::sync::atomic::AtomicBool,
    get_steps_calls: std::sync::atomic::AtomicUsize,
    get_steps_many_calls: std::sync::atomic::AtomicUsize,
    cancel_read_hook: CancelReadHook,
}

/// A hook [`CountingPersistence::set_cancel_read_hook`] sets.
type CancelReadHook = std::sync::Mutex<Option<Arc<dyn Fn(&str) + Send + Sync>>>;

impl Default for CountingPersistence {
    fn default() -> Self {
        Self::new()
    }
}

impl CountingPersistence {
    pub fn new() -> Self {
        Self {
            inner: crate::persistence_memory::InMemoryWorkflowPersistence::new(),
            cancelled: std::sync::atomic::AtomicBool::new(false),
            failing_gate_writes: std::sync::atomic::AtomicUsize::new(0),
            failing_gate_reads: std::sync::atomic::AtomicBool::new(false),
            next_failing_gate_reads: Default::default(),
            failing_step_reads: std::sync::atomic::AtomicBool::new(false),
            failing_cancel_reads: std::sync::atomic::AtomicBool::new(false),
            wait_write_fault: Default::default(),
            progress_writes: Default::default(),
            fail_usage_writes: std::sync::atomic::AtomicBool::new(false),
            get_steps_calls: std::sync::atomic::AtomicUsize::new(0),
            get_steps_many_calls: std::sync::atomic::AtomicUsize::new(0),
            cancel_read_hook: Default::default(),
        }
    }
    /// Call `hook` with the run id at the start of every `is_run_cancelled`, before the
    /// injected failure and `set_cancelled` checks and before the inner store is read, so a
    /// test can change the store from inside the read. The hook runs with no lock held, so
    /// it may call back into this store or into `FlowEngine::cancel_run`. Replaces any
    /// earlier hook.
    pub fn set_cancel_read_hook(&self, hook: impl Fn(&str) + Send + Sync + 'static) {
        *self
            .cancel_read_hook
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::new(hook));
    }
    /// How many `get_steps` calls were made so far, failed ones included.
    pub fn get_steps_calls(&self) -> usize {
        self.get_steps_calls
            .load(std::sync::atomic::Ordering::Relaxed)
    }
    /// How many `get_steps_many` calls were made so far, failed ones included.
    pub fn get_steps_many_calls(&self) -> usize {
        self.get_steps_many_calls
            .load(std::sync::atomic::Ordering::Relaxed)
    }
    /// While `v` is true, `record_step_usage` returns an error.
    pub fn set_usage_writes_failing(&self, v: bool) {
        self.fail_usage_writes
            .store(v, std::sync::atomic::Ordering::Relaxed);
    }
    /// Every `set_step_progress` call made so far, in order, whether or not it changed a row.
    pub fn progress_writes(&self) -> Vec<crate::traits::persistence::StepProgressUpdate> {
        self.progress_writes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
    /// Make the next `n` `approve_gate` / `reject_gate` calls return an error.
    pub fn fail_next_gate_writes(&self, n: usize) {
        self.failing_gate_writes
            .store(n, std::sync::atomic::Ordering::Relaxed);
    }
    /// Make the next `n` `get_gate_approval` calls return an error.
    pub fn fail_next_gate_reads(&self, n: usize) {
        self.next_failing_gate_reads
            .store(n, std::sync::atomic::Ordering::Relaxed);
    }
    /// While `v` is true, `get_gate_approval` returns an error.
    pub fn set_gate_reads_failing(&self, v: bool) {
        self.failing_gate_reads
            .store(v, std::sync::atomic::Ordering::Relaxed);
    }
    fn take_gate_write_failure(&self) -> bool {
        self.failing_gate_writes
            .try_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |n| n.checked_sub(1),
            )
            .is_ok()
    }
    /// While `v` is true, `is_run_cancelled` returns an error.
    pub fn set_cancel_reads_failing(&self, v: bool) {
        self.failing_cancel_reads
            .store(v, std::sync::atomic::Ordering::Relaxed);
    }
    /// While `v` is true, `get_steps` and `get_steps_many` return an error.
    pub fn set_step_reads_failing(&self, v: bool) {
        self.failing_step_reads
            .store(v, std::sync::atomic::Ordering::Relaxed);
    }
    /// Make every later `set_run_waiting` call fail as `fault` says.
    pub fn set_wait_write_fault(&self, fault: WaitWriteFault) {
        *self.wait_write_fault.lock().unwrap() = Some(fault);
    }
    pub fn set_cancelled(&self, v: bool) {
        self.cancelled
            .store(v, std::sync::atomic::Ordering::Relaxed);
    }
}

impl GateDecisionStore for CountingPersistence {
    fn get_gate_approval(
        &self,
        step_id: &str,
    ) -> Result<
        crate::traits::gate_approval_store::GateApprovalState,
        crate::engine_error::EngineError,
    > {
        let fail_once = self
            .next_failing_gate_reads
            .try_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |n| n.checked_sub(1),
            )
            .is_ok();
        if fail_once
            || self
                .failing_gate_reads
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(crate::engine_error::EngineError::Workflow(
                "injected gate read failure".to_string(),
            ));
        }
        self.inner.get_gate_approval(step_id)
    }
    fn approve_gate(
        &self,
        run_id: &str,
        step_id: &str,
        approved_by: &str,
        feedback: Option<&str>,
        selections: Option<&[String]>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<crate::traits::gate_approval_store::GateAnswer, crate::engine_error::EngineError>
    {
        if self.take_gate_write_failure() {
            return Err(crate::engine_error::EngineError::Workflow(
                "injected gate write failure".to_string(),
            ));
        }
        self.inner
            .approve_gate(run_id, step_id, approved_by, feedback, selections, now)
    }
    fn reject_gate(
        &self,
        run_id: &str,
        step_id: &str,
        rejected_by: &str,
        feedback: Option<&str>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<crate::traits::gate_approval_store::GateAnswer, crate::engine_error::EngineError>
    {
        if self.take_gate_write_failure() {
            return Err(crate::engine_error::EngineError::Workflow(
                "injected gate write failure".to_string(),
            ));
        }
        self.inner
            .reject_gate(run_id, step_id, rejected_by, feedback, now)
    }
}

impl RunStore for CountingPersistence {
    fn create_run(
        &self,
        r: crate::traits::persistence::NewRun,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<crate::types::WorkflowRun, crate::engine_error::EngineError> {
        self.inner.create_run(r, now)
    }

    fn get_run(
        &self,
        id: &str,
    ) -> Result<Option<crate::types::WorkflowRun>, crate::engine_error::EngineError> {
        self.inner.get_run(id)
    }

    fn list_active_runs(
        &self,
        s: &[crate::status::WorkflowRunStatus],
    ) -> Result<Vec<crate::types::WorkflowRun>, crate::engine_error::EngineError> {
        self.inner.list_active_runs(s)
    }

    fn list_runs(
        &self,
        filter: &crate::traits::persistence::RunFilter,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<crate::types::RunSummary>, crate::engine_error::EngineError> {
        self.inner.list_runs(filter, after, limit)
    }

    fn update_run_status(
        &self,
        id: &str,
        s: crate::status::WorkflowRunStatus,
        result_summary: Option<&str>,
        err: Option<&str>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<crate::traits::persistence::RunStatusWrite, crate::engine_error::EngineError> {
        self.inner
            .update_run_status(id, s, result_summary, err, now)
    }

    fn update_run_status_fenced(
        &self,
        id: &str,
        token: &str,
        generation: i64,
        s: crate::status::WorkflowRunStatus,
        result_summary: Option<&str>,
        err: Option<&str>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<crate::traits::persistence::RunStatusWrite, crate::engine_error::EngineError> {
        self.inner
            .update_run_status_fenced(id, token, generation, s, result_summary, err, now)
    }

    fn reopen_ended_run(
        &self,
        id: &str,
        token: &str,
        generation: i64,
    ) -> Result<bool, crate::engine_error::EngineError> {
        self.inner.reopen_ended_run(id, token, generation)
    }

    fn cancel_ended_run(
        &self,
        id: &str,
        error: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, crate::engine_error::EngineError> {
        self.inner.cancel_ended_run(id, error, now)
    }

    fn set_run_waiting(
        &self,
        id: &str,
        token: &str,
        generation: i64,
        b: &crate::types::WaitingOn,
    ) -> Result<bool, crate::engine_error::EngineError> {
        match *self.wait_write_fault.lock().unwrap() {
            Some(WaitWriteFault::Error) => {
                return Err(crate::engine_error::EngineError::Persistence(
                    "injected wait write failure".to_string(),
                ))
            }
            Some(WaitWriteFault::Cancelled) => {
                let _ = self.inner.update_run_status(
                    id,
                    crate::status::WorkflowRunStatus::Cancelling,
                    None,
                    None,
                    chrono::Utc::now(),
                )?;
            }
            Some(WaitWriteFault::Refused) => return Ok(false),
            None => {}
        }
        self.inner.set_run_waiting(id, token, generation, b)
    }

    fn request_pause(
        &self,
        id: &str,
        request: &crate::types::PauseRequest,
    ) -> Result<crate::traits::persistence::PauseWrite, crate::engine_error::EngineError> {
        self.inner.request_pause(id, request)
    }

    fn clear_pause_request(
        &self,
        id: &str,
    ) -> Result<Option<crate::types::PauseRequest>, crate::engine_error::EngineError> {
        self.inner.clear_pause_request(id)
    }

    fn pause_request(
        &self,
        id: &str,
    ) -> Result<Option<crate::types::PauseRequest>, crate::engine_error::EngineError> {
        self.inner.pause_request(id)
    }

    fn clear_run_waiting(
        &self,
        id: &str,
        token: &str,
        generation: i64,
    ) -> Result<bool, crate::engine_error::EngineError> {
        self.inner.clear_run_waiting(id, token, generation)
    }
    fn records_waits(&self) -> bool {
        self.inner.records_waits()
    }
    fn open_run_wait(
        &self,
        wait: crate::types::NewRunWait,
    ) -> Result<Option<String>, crate::engine_error::EngineError> {
        self.inner.open_run_wait(wait)
    }
    fn close_run_wait(
        &self,
        wait_id: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, crate::engine_error::EngineError> {
        self.inner.close_run_wait(wait_id, now)
    }
    fn run_waits(
        &self,
        run_ids: &[String],
    ) -> Result<Vec<crate::types::RunWaitRow>, crate::engine_error::EngineError> {
        self.inner.run_waits(run_ids)
    }
    fn reopen_ended_run_at(
        &self,
        id: &str,
        token: &str,
        generation: i64,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, crate::engine_error::EngineError> {
        self.inner.reopen_ended_run_at(id, token, generation, now)
    }
}

impl StepStore for CountingPersistence {
    fn insert_step(
        &self,
        s: crate::traits::persistence::NewStep,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<String, crate::engine_error::EngineError> {
        self.inner.insert_step(s, now)
    }

    fn update_step(
        &self,
        id: &str,
        u: crate::traits::persistence::StepUpdate,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), crate::engine_error::EngineError> {
        self.inner.update_step(id, u, now)
    }

    fn get_steps(
        &self,
        run_id: &str,
    ) -> Result<Vec<crate::types::WorkflowRunStep>, crate::engine_error::EngineError> {
        self.get_steps_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self
            .failing_step_reads
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(crate::engine_error::EngineError::Persistence(
                "injected step read failure".to_string(),
            ));
        }
        self.inner.get_steps(run_id)
    }

    fn get_steps_many(
        &self,
        run_ids: &[String],
    ) -> Result<
        std::collections::HashMap<String, Vec<crate::types::WorkflowRunStep>>,
        crate::engine_error::EngineError,
    > {
        self.get_steps_many_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self
            .failing_step_reads
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(crate::engine_error::EngineError::Persistence(
                "injected step read failure".to_string(),
            ));
        }
        self.inner.get_steps_many(run_ids)
    }

    fn set_step_progress(
        &self,
        step_id: &str,
        update: crate::traits::persistence::StepProgressUpdate,
    ) -> Result<(), crate::engine_error::EngineError> {
        self.progress_writes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(update.clone());
        self.inner.set_step_progress(step_id, update)
    }

    fn record_step_usage(
        &self,
        run_id: &str,
        step_id: &str,
        attempt: u32,
        usage: &crate::types::StepUsage,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), crate::engine_error::EngineError> {
        if self
            .fail_usage_writes
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(crate::engine_error::EngineError::Persistence(
                "injected usage write failure".to_string(),
            ));
        }
        self.inner
            .record_step_usage(run_id, step_id, attempt, usage, now)
    }

    fn step_usage(
        &self,
        run_id: &str,
    ) -> Result<Vec<crate::types::StepUsageRow>, crate::engine_error::EngineError> {
        self.inner.step_usage(run_id)
    }

    fn run_usage(
        &self,
        run_id: &str,
        include_children: bool,
    ) -> Result<Option<crate::types::UsageTotals>, crate::engine_error::EngineError> {
        self.inner.run_usage(run_id, include_children)
    }
}

impl FanOutStore for CountingPersistence {
    fn insert_fan_out_item(
        &self,
        step_run_id: &str,
        item_type: &str,
        item_id: &str,
        item_ref: &str,
        context: &std::collections::HashMap<String, String>,
    ) -> Result<String, crate::engine_error::EngineError> {
        self.inner
            .insert_fan_out_item(step_run_id, item_type, item_id, item_ref, context)
    }

    fn update_fan_out_item(
        &self,
        id: &str,
        u: crate::traits::persistence::FanOutItemUpdate,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), crate::engine_error::EngineError> {
        self.inner.update_fan_out_item(id, u, now)
    }

    fn batch_update_fan_out_items(
        &self,
        updates: &[(String, crate::traits::persistence::FanOutItemUpdate)],
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), crate::engine_error::EngineError> {
        self.inner.batch_update_fan_out_items(updates, now)
    }

    fn get_fan_out_items(
        &self,
        step_run_id: &str,
        f: Option<crate::traits::persistence::FanOutItemStatus>,
    ) -> Result<Vec<crate::types::FanOutItemRow>, crate::engine_error::EngineError> {
        self.inner.get_fan_out_items(step_run_id, f)
    }
}

impl LeaseStore for CountingPersistence {
    fn acquire_lease(
        &self,
        run_id: &str,
        token: &str,
        ttl_seconds: i64,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<i64>, crate::engine_error::EngineError> {
        self.inner.acquire_lease(run_id, token, ttl_seconds, now)
    }

    fn release_lease(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
    ) -> Result<bool, crate::engine_error::EngineError> {
        self.inner.release_lease(run_id, token, generation)
    }

    fn is_run_cancelled(&self, run_id: &str) -> Result<bool, crate::engine_error::EngineError> {
        // Clone the hook out and drop the lock before calling it: it may read this again.
        let hook = self
            .cancel_read_hook
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(hook) = hook {
            hook(run_id);
        }
        if self
            .failing_cancel_reads
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(crate::engine_error::EngineError::Persistence(
                "injected cancel read failure".to_string(),
            ));
        }
        if self.cancelled.load(std::sync::atomic::Ordering::Relaxed) {
            return Ok(true);
        }
        self.inner.is_run_cancelled(run_id)
    }
}

/// Insert a step row on `run` at `iteration` (retry 0) and apply `update` to it.
pub fn seed_step_with(
    p: &crate::persistence_memory::InMemoryWorkflowPersistence,
    run: &str,
    name: &str,
    position: i64,
    iteration: i64,
    update: crate::traits::persistence::StepUpdate,
) {
    use crate::traits::persistence::NewStep;
    let id = p
        .insert_step(
            NewStep {
                generation: update.generation,
                workflow_run_id: run.to_string(),
                step_name: name.to_string(),
                role: "actor".to_string(),
                can_commit: false,
                position,
                iteration,
                retry_count: Some(0),
                gate: None,
                script: None,
            },
            chrono::Utc::now(),
        )
        .unwrap();
    p.update_step(&id, update, chrono::Utc::now()).unwrap();
}

/// A `StepUpdate` with an arbitrary status and optional error/result fields, for
/// states the `completed`/`failed` constructors cannot express (a `TimedOut` step,
/// a failure with only `result_text`, or with neither field).
pub fn bare_step_update(
    status: crate::status::WorkflowStepStatus,
    step_error: Option<&str>,
    result_text: Option<&str>,
) -> crate::traits::persistence::StepUpdate {
    crate::traits::persistence::StepUpdate {
        result_text: result_text.map(str::to_string),
        retry_count: Some(0),
        step_error: step_error.map(str::to_string),
        ..crate::traits::persistence::StepUpdate::new(0, status)
    }
}

/// Generate one `#[test]` per [`run_status_contract`] check. `$fresh` builds a fresh
/// store; `$release` (`fn(&Store, &str)`) clears a run's lease owner so another token can
/// take the run over at once.
#[cfg(test)]
macro_rules! run_status_contract_tests {
    ($fresh:expr, $release:expr) => {
        mod run_status_contract_tests {
            #[allow(unused_imports)]
            use super::*;
            use crate::test_helpers::run_status_contract as c;

            #[test]
            fn terminal_statuses_are_kept() {
                c::terminal_statuses_are_kept(&$fresh);
            }
            #[test]
            fn fenced_terminal_statuses_are_kept() {
                c::fenced_terminal_statuses_are_kept(&$fresh);
            }
            #[test]
            fn cancelling_finishes_only_as_cancelled() {
                c::cancelling_finishes_only_as_cancelled(&$fresh);
            }
            #[test]
            fn missing_run_is_an_error() {
                c::missing_run_is_an_error(&$fresh);
            }
            #[test]
            fn waiting_status_is_refused() {
                c::waiting_status_is_refused(&$fresh);
            }
            #[test]
            fn stale_fenced_write_is_lease_lost() {
                let p = $fresh;
                c::stale_fenced_write_is_lease_lost(&p, &|id: &str| ($release)(&p, id));
            }
            #[test]
            fn cancelled_settles_waiting_steps() {
                c::cancelled_settles_waiting_steps(&$fresh);
            }
            #[test]
            fn a_failed_run_keeps_its_waiting_steps() {
                c::a_failed_run_keeps_its_waiting_steps(&$fresh);
            }
            #[test]
            fn answering_a_gate_that_is_not_waiting_changes_nothing() {
                c::answering_a_gate_that_is_not_waiting_changes_nothing(&$fresh);
            }
            #[test]
            fn a_gate_answer_must_name_a_waiting_gate_of_its_run() {
                c::a_gate_answer_must_name_a_waiting_gate_of_its_run(&$fresh);
            }
            #[test]
            fn run_waiting_writes_are_fenced() {
                c::run_waiting_writes_are_fenced(&$fresh);
            }
            #[test]
            fn run_waiting_writes_leave_cancelling_and_terminal_runs() {
                c::run_waiting_writes_leave_cancelling_and_terminal_runs(&$fresh);
            }
            #[test]
            fn status_write_clears_waiting_on() {
                c::status_write_clears_waiting_on(&$fresh);
            }
            #[test]
            fn resource_wait_sets_and_clears() {
                c::resource_wait_sets_and_clears(&$fresh);
            }
            #[test]
            fn child_wait_marks_every_ancestor() {
                c::child_wait_marks_every_ancestor(&$fresh);
            }
            #[test]
            fn person_wait_wins_and_oldest_among_equals() {
                c::person_wait_wins_and_oldest_among_equals(&$fresh);
            }
            #[test]
            fn ancestor_propagation_leaves_cancelling_and_terminal_runs() {
                c::ancestor_propagation_leaves_cancelling_and_terminal_runs(&$fresh);
            }
            #[test]
            fn child_ending_recomputes_ancestors() {
                c::child_ending_recomputes_ancestors(&$fresh);
            }
            #[test]
            fn an_ancestors_own_gate_returns_when_a_child_wait_clears() {
                c::an_ancestors_own_gate_returns_when_a_child_wait_clears(&$fresh);
            }
            #[test]
            fn released_lease_is_taken_over_at_the_next_generation() {
                c::released_lease_is_taken_over_at_the_next_generation(&$fresh);
            }
            #[test]
            fn release_by_another_token_changes_nothing() {
                c::release_by_another_token_changes_nothing(&$fresh);
            }
            #[test]
            fn release_at_a_stale_generation_changes_nothing() {
                c::release_at_a_stale_generation_changes_nothing(&$fresh);
            }
            #[test]
            fn release_of_a_missing_run_is_false() {
                c::release_of_a_missing_run_is_false(&$fresh);
            }
            #[test]
            fn released_fence_is_lease_lost() {
                c::released_fence_is_lease_lost(&$fresh);
            }
        }
    };
}
#[cfg(test)]
pub(crate) use run_status_contract_tests;

/// Contract tests for run-status writes and gate answers (#270), shared by the
/// in-memory and SQLite backends so both behave the same. Each backend's test module
/// calls every function here with a fresh store.
#[cfg(test)]
pub(crate) mod run_status_contract {
    use crate::cancellation_reason::CancellationReason;
    use crate::dsl::GateKind;
    use crate::engine_error::EngineError;
    use crate::status::{WorkflowRunStatus, WorkflowStepStatus};
    use crate::traits::gate_approval_store::GateAnswer;
    use crate::traits::persistence::{
        GateStepInfo, NewRun, NewStep, RunStatusWrite, StepUpdate, WorkflowPersistence,
    };
    use crate::types::{GateWait, PoolKey, WaitingOn, WorkflowRun, WorkflowRunStep};

    use WorkflowRunStatus::*;

    const TERMINAL: [WorkflowRunStatus; 4] = [Completed, Failed, Cancelled, Stopped];

    fn new_run(p: &dyn WorkflowPersistence) -> String {
        new_run_under(p, None)
    }

    fn new_run_under(p: &dyn WorkflowPersistence, parent: Option<&str>) -> String {
        p.create_run(
            NewRun {
                workflow_name: "wf".to_string(),
                parent_run_id: String::new(),
                dry_run: false,
                trigger: "test".to_string(),
                definition_snapshot: None,
                parent_workflow_run_id: parent.map(String::from),
            },
            chrono::Utc::now(),
        )
        .unwrap()
        .id
    }

    /// A new `running` run under `parent`, leased by `tok`; returns (run id, generation).
    fn running_run_under(p: &dyn WorkflowPersistence, parent: Option<&str>) -> (String, i64) {
        let id = new_run_under(p, parent);
        let gen = p
            .acquire_lease(&id, "tok", 3600, chrono::Utc::now())
            .unwrap()
            .unwrap();
        host_write(p, &id, Running);
        (id, gen)
    }

    /// A new run leased by `tok`; returns (run id, generation).
    fn leased_run(p: &dyn WorkflowPersistence, tok: &str) -> (String, i64) {
        let id = new_run(p);
        let gen = p
            .acquire_lease(&id, tok, 3600, chrono::Utc::now())
            .unwrap()
            .unwrap();
        (id, gen)
    }

    fn run(p: &dyn WorkflowPersistence, id: &str) -> WorkflowRun {
        p.get_run(id).unwrap().unwrap()
    }

    fn step(p: &dyn WorkflowPersistence, run_id: &str, step_id: &str) -> WorkflowRunStep {
        p.get_steps(run_id)
            .unwrap()
            .into_iter()
            .find(|s| s.id == step_id)
            .unwrap()
    }

    const T1: &str = "2026-01-01T00:00:00+00:00";
    const T2: &str = "2026-01-02T00:00:00+00:00";
    const T3: &str = "2026-01-03T00:00:00+00:00";

    fn gate_wait(run_id: &str, kind: GateKind, since: &str) -> GateWait {
        GateWait {
            run_id: run_id.to_string(),
            step_id: None,
            gate_name: "approve".to_string(),
            kind,
            prompt: None,
            options: vec![],
            approvals_needed: None,
            since: since.to_string(),
        }
    }

    fn person_wait_at(run_id: &str, since: &str) -> WaitingOn {
        WaitingOn::Person(gate_wait(run_id, GateKind::HumanApproval, since))
    }

    fn automatic_wait_at(run_id: &str, since: &str) -> WaitingOn {
        WaitingOn::Automatic(gate_wait(run_id, GateKind::PrChecks, since))
    }

    fn person_wait(run_id: &str) -> WaitingOn {
        person_wait_at(run_id, T1)
    }

    /// Assert the run's status and wait.
    fn assert_wait(
        p: &dyn WorkflowPersistence,
        id: &str,
        status: WorkflowRunStatus,
        wait: Option<&WaitingOn>,
    ) {
        let got = run(p, id);
        assert_eq!(got.status, status, "run {id}");
        assert_eq!(got.waiting_on.as_ref(), wait, "run {id}");
    }

    pub(crate) fn status_only(generation: i64, status: WorkflowStepStatus) -> StepUpdate {
        StepUpdate::new(generation, status)
    }

    /// Insert a gate step row at `generation` and move it to `waiting`.
    pub(crate) fn waiting_gate(
        p: &dyn WorkflowPersistence,
        run_id: &str,
        generation: i64,
    ) -> String {
        let id = p
            .insert_step(
                NewStep {
                    generation,
                    workflow_run_id: run_id.to_string(),
                    step_name: "approve".to_string(),
                    role: "gate".to_string(),
                    can_commit: false,
                    position: 0,
                    iteration: 0,
                    retry_count: None,
                    gate: Some(GateStepInfo {
                        gate_type: GateKind::HumanApproval,
                        prompt: None,
                        timeout_secs: Some(60),
                        options: vec![],
                    }),
                    script: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        p.update_step(
            &id,
            status_only(generation, WorkflowStepStatus::Waiting),
            chrono::Utc::now(),
        )
        .unwrap();
        id
    }

    /// An unfenced (host) status write that must apply.
    fn host_write(p: &dyn WorkflowPersistence, id: &str, status: WorkflowRunStatus) {
        assert_eq!(
            p.update_run_status(id, status, None, None, chrono::Utc::now())
                .unwrap(),
            RunStatusWrite::Applied
        );
    }

    fn is_lease_lost<T: std::fmt::Debug>(r: &Result<T, EngineError>) -> bool {
        matches!(
            r,
            Err(EngineError::Cancelled(CancellationReason::LeaseLost))
        )
    }

    pub(crate) fn terminal_statuses_are_kept(p: &dyn WorkflowPersistence) {
        for terminal in TERMINAL {
            let id = new_run(p);
            assert_eq!(
                p.update_run_status(
                    &id,
                    terminal.clone(),
                    Some("sum"),
                    Some("err"),
                    chrono::Utc::now()
                )
                .unwrap(),
                RunStatusWrite::Applied
            );
            let before = run(p, &id);
            assert!(before.ended_at.is_some(), "{terminal} must set ended_at");
            for next in [
                Pending, Running, Completed, Failed, Cancelled, Stopped, Cancelling,
            ] {
                assert_eq!(
                    p.update_run_status(&id, next.clone(), None, None, chrono::Utc::now())
                        .unwrap(),
                    RunStatusWrite::Kept {
                        status: terminal.clone()
                    },
                    "{terminal} -> {next}"
                );
            }
            let after = run(p, &id);
            assert_eq!(after.status, terminal);
            assert_eq!(after.ended_at, before.ended_at);
            assert_eq!(after.error.as_deref(), Some("err"));
            assert_eq!(after.result_summary.as_deref(), Some("sum"));
        }
    }

    pub(crate) fn fenced_terminal_statuses_are_kept(p: &dyn WorkflowPersistence) {
        for terminal in TERMINAL {
            let (id, gen) = leased_run(p, "tok");
            assert_eq!(
                p.update_run_status_fenced(
                    &id,
                    "tok",
                    gen,
                    terminal.clone(),
                    None,
                    None,
                    chrono::Utc::now()
                )
                .unwrap(),
                RunStatusWrite::Applied
            );
            assert_eq!(
                p.update_run_status_fenced(
                    &id,
                    "tok",
                    gen,
                    Running,
                    None,
                    None,
                    chrono::Utc::now()
                )
                .unwrap(),
                RunStatusWrite::Kept {
                    status: terminal.clone()
                }
            );
            assert_eq!(run(p, &id).status, terminal);
        }
    }

    pub(crate) fn cancelling_finishes_only_as_cancelled(p: &dyn WorkflowPersistence) {
        let (id, gen) = leased_run(p, "tok");
        assert_eq!(
            p.update_run_status(&id, Cancelling, None, None, chrono::Utc::now())
                .unwrap(),
            RunStatusWrite::Applied
        );
        for next in [Running, Completed, Failed, Stopped, Pending] {
            assert_eq!(
                p.update_run_status_fenced(
                    &id,
                    "tok",
                    gen,
                    next.clone(),
                    None,
                    None,
                    chrono::Utc::now()
                )
                .unwrap(),
                RunStatusWrite::Kept { status: Cancelling },
                "cancelling -> {next}"
            );
            assert_eq!(
                p.update_run_status(&id, next.clone(), None, None, chrono::Utc::now())
                    .unwrap(),
                RunStatusWrite::Kept { status: Cancelling },
                "cancelling -> {next}"
            );
        }
        assert_eq!(run(p, &id).status, Cancelling);
        assert_eq!(
            p.update_run_status_fenced(&id, "tok", gen, Cancelled, None, None, chrono::Utc::now())
                .unwrap(),
            RunStatusWrite::Applied
        );
        let got = run(p, &id);
        assert_eq!(got.status, Cancelled);
        assert!(got.ended_at.is_some());
    }

    pub(crate) fn missing_run_is_an_error(p: &dyn WorkflowPersistence) {
        assert!(matches!(
            p.update_run_status("missing", Running, None, None, chrono::Utc::now()),
            Err(EngineError::Persistence(_))
        ));
        assert!(matches!(
            p.update_run_status_fenced(
                "missing",
                "tok",
                1,
                Running,
                None,
                None,
                chrono::Utc::now()
            ),
            Err(EngineError::Persistence(_))
        ));
        assert!(matches!(
            p.reopen_ended_run("missing", "tok", 1),
            Err(EngineError::Persistence(_))
        ));
        assert!(!p
            .set_run_waiting("missing", "tok", 1, &person_wait("missing"))
            .unwrap());
        assert!(!p.clear_run_waiting("missing", "tok", 1).unwrap());
    }

    pub(crate) fn waiting_status_is_refused(p: &dyn WorkflowPersistence) {
        let (id, gen) = leased_run(p, "tok");
        assert!(matches!(
            p.update_run_status(&id, Waiting, None, None, chrono::Utc::now()),
            Err(EngineError::Persistence(_))
        ));
        assert!(matches!(
            p.update_run_status_fenced(&id, "tok", gen, Waiting, None, None, chrono::Utc::now()),
            Err(EngineError::Persistence(_))
        ));
    }

    /// `release` clears the run's lease owner, as a host does to hand a run to another
    /// engine.
    pub(crate) fn stale_fenced_write_is_lease_lost(
        p: &dyn WorkflowPersistence,
        release: &dyn Fn(&str),
    ) {
        let id = new_run(p);
        // A is released; B takes the run over and the generation moves on.
        let gen_a = p
            .acquire_lease(&id, "a", 3600, chrono::Utc::now())
            .unwrap()
            .unwrap();
        release(&id);
        let gen_b = p
            .acquire_lease(&id, "b", 3600, chrono::Utc::now())
            .unwrap()
            .unwrap();
        assert_ne!(gen_a, gen_b);
        assert_eq!(
            p.update_run_status_fenced(&id, "b", gen_b, Running, None, None, chrono::Utc::now())
                .unwrap(),
            RunStatusWrite::Applied
        );
        for (tok, gen) in [("a", gen_a), ("a", gen_b), ("b", gen_a)] {
            for status in [Completed, Failed, Cancelled, Stopped] {
                let r = p.update_run_status_fenced(
                    &id,
                    tok,
                    gen,
                    status,
                    Some("x"),
                    None,
                    chrono::Utc::now(),
                );
                assert!(is_lease_lost(&r), "{tok}/{gen}: {r:?}");
            }
            assert!(is_lease_lost(&p.reopen_ended_run(&id, tok, gen)));
        }
        let got = run(p, &id);
        assert_eq!(got.status, Running);
        assert!(got.ended_at.is_none());
        assert!(got.result_summary.is_none());
    }

    pub(crate) fn cancelled_settles_waiting_steps(p: &dyn WorkflowPersistence) {
        // Through the fenced (engine) write and the unfenced (host) write.
        for fenced in [true, false] {
            let (id, gen) = leased_run(p, "tok");
            let gate = waiting_gate(p, &id, gen);
            let done = waiting_gate(p, &id, gen);
            p.update_step(
                &done,
                StepUpdate::completed(gen, None, None, None, None, 0, None),
                chrono::Utc::now(),
            )
            .unwrap();
            p.set_run_waiting(&id, "tok", gen, &person_wait(&id))
                .unwrap();
            host_write(p, &id, Cancelling);
            assert_eq!(step(p, &id, &gate).status, WorkflowStepStatus::Waiting);
            let write = if fenced {
                p.update_run_status_fenced(
                    &id,
                    "tok",
                    gen,
                    Cancelled,
                    None,
                    None,
                    chrono::Utc::now(),
                )
            } else {
                p.update_run_status(&id, Cancelled, None, None, chrono::Utc::now())
            };
            assert_eq!(write.unwrap(), RunStatusWrite::Applied);
            let row = step(p, &id, &gate);
            assert_eq!(row.status, WorkflowStepStatus::Failed);
            assert_eq!(row.step_error.as_deref(), Some("cancelled"));
            assert!(row.ended_at.is_some());
            assert_eq!(
                step(p, &id, &done).status,
                WorkflowStepStatus::Completed,
                "a settled step is left alone"
            );
            assert!(!p
                .get_steps(&id)
                .unwrap()
                .iter()
                .any(|s| s.status == WorkflowStepStatus::Waiting));
        }
    }

    pub(crate) fn a_failed_run_keeps_its_waiting_steps(p: &dyn WorkflowPersistence) {
        // Only Cancelled settles waiting rows.
        let (id, gen) = leased_run(p, "tok");
        let gate = waiting_gate(p, &id, gen);
        host_write(p, &id, Failed);
        assert_eq!(step(p, &id, &gate).status, WorkflowStepStatus::Waiting);
    }

    pub(crate) fn answering_a_gate_that_is_not_waiting_changes_nothing(
        p: &dyn WorkflowPersistence,
    ) {
        let (id, gen) = leased_run(p, "tok");

        // Already approved.
        let gate = waiting_gate(p, &id, gen);
        assert_eq!(
            p.approve_gate(&id, &gate, "alice", Some("ok"), None, chrono::Utc::now())
                .unwrap(),
            GateAnswer::Recorded
        );
        let before = step(p, &id, &gate);
        let not_waiting = GateAnswer::NotWaiting {
            status: WorkflowStepStatus::Completed,
        };
        assert_eq!(
            p.approve_gate(&id, &gate, "bob", Some("again"), None, chrono::Utc::now())
                .unwrap(),
            not_waiting
        );
        assert_eq!(
            p.reject_gate(&id, &gate, "bob", Some("no"), chrono::Utc::now())
                .unwrap(),
            not_waiting
        );
        let after = step(p, &id, &gate);
        assert_eq!(after.status, WorkflowStepStatus::Completed);
        assert_eq!(after.gate_approved_by, before.gate_approved_by);
        assert_eq!(after.gate_feedback, before.gate_feedback);
        assert_eq!(after.gate_approved_at, before.gate_approved_at);

        // Already rejected.
        let gate = waiting_gate(p, &id, gen);
        assert_eq!(
            p.reject_gate(&id, &gate, "carol", Some("no"), chrono::Utc::now())
                .unwrap(),
            GateAnswer::Recorded
        );
        assert_eq!(
            p.approve_gate(&id, &gate, "bob", None, None, chrono::Utc::now())
                .unwrap(),
            GateAnswer::NotWaiting {
                status: WorkflowStepStatus::Failed
            }
        );
        let row = step(p, &id, &gate);
        assert_eq!(row.status, WorkflowStepStatus::Failed);
        assert_eq!(row.gate_approved_by.as_deref(), Some("carol"));
        assert!(row.gate_approved_at.is_none());

        // Timed out.
        let gate = waiting_gate(p, &id, gen);
        p.update_step(
            &gate,
            StepUpdate {
                result_text: Some("gate timed out".into()),
                ..status_only(gen, WorkflowStepStatus::TimedOut)
            },
            chrono::Utc::now(),
        )
        .unwrap();
        assert_eq!(
            p.approve_gate(&id, &gate, "bob", None, None, chrono::Utc::now())
                .unwrap(),
            GateAnswer::NotWaiting {
                status: WorkflowStepStatus::TimedOut
            }
        );
        assert!(step(p, &id, &gate).gate_approved_by.is_none());

        // Cancelled with its run.
        let gate = waiting_gate(p, &id, gen);
        host_write(p, &id, Cancelled);
        let cancelled = GateAnswer::NotWaiting {
            status: WorkflowStepStatus::Failed,
        };
        assert_eq!(
            p.approve_gate(&id, &gate, "bob", None, None, chrono::Utc::now())
                .unwrap(),
            cancelled
        );
        assert_eq!(
            p.reject_gate(&id, &gate, "bob", None, chrono::Utc::now())
                .unwrap(),
            cancelled
        );
        let row = step(p, &id, &gate);
        assert_eq!(row.step_error.as_deref(), Some("cancelled"));
        assert!(row.gate_approved_by.is_none());
        assert!(row.gate_feedback.is_none());
    }

    pub(crate) fn a_gate_answer_must_name_a_waiting_gate_of_its_run(p: &dyn WorkflowPersistence) {
        let (id, gen) = leased_run(p, "tok");
        let (other, other_gen) = leased_run(p, "tok2");

        // A waiting gate of another run.
        let gate = waiting_gate(p, &other, other_gen);
        assert_eq!(
            p.approve_gate(&id, &gate, "bob", Some("x"), None, chrono::Utc::now())
                .unwrap(),
            GateAnswer::OtherRun
        );
        assert_eq!(
            p.reject_gate(&id, &gate, "bob", Some("x"), chrono::Utc::now())
                .unwrap(),
            GateAnswer::OtherRun
        );
        let row = step(p, &other, &gate);
        assert_eq!(row.status, WorkflowStepStatus::Waiting);
        assert!(row.gate_approved_by.is_none());
        assert!(row.gate_feedback.is_none());

        // A waiting step that isn't a gate, such as one suspended for a pool place.
        let plain = p
            .insert_step(
                NewStep {
                    generation: gen,
                    workflow_run_id: id.clone(),
                    step_name: "build".to_string(),
                    role: "actor".to_string(),
                    can_commit: false,
                    position: 1,
                    iteration: 0,
                    retry_count: None,
                    gate: None,
                    script: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        p.update_step(
            &plain,
            status_only(gen, WorkflowStepStatus::Waiting),
            chrono::Utc::now(),
        )
        .unwrap();
        assert_eq!(
            p.approve_gate(&id, &plain, "bob", None, None, chrono::Utc::now())
                .unwrap(),
            GateAnswer::NoGate
        );
        assert_eq!(
            p.reject_gate(&id, &plain, "bob", None, chrono::Utc::now())
                .unwrap(),
            GateAnswer::NoGate
        );
        let row = step(p, &id, &plain);
        assert_eq!(row.status, WorkflowStepStatus::Waiting);
        assert!(row.gate_approved_by.is_none());

        // A missing step changes nothing and is not an error.
        assert_eq!(
            p.approve_gate(&id, "missing", "bob", None, None, chrono::Utc::now())
                .unwrap(),
            GateAnswer::NoGate
        );
        assert_eq!(
            p.reject_gate(&id, "missing", "bob", None, chrono::Utc::now())
                .unwrap(),
            GateAnswer::NoGate
        );

        // With selections, an unanswerable step gets the same answers, not a
        // validation error, and nothing is written.
        let chosen = ["a".to_string()];
        let approve = |run_id: &str, step_id: &str| {
            p.approve_gate(
                run_id,
                step_id,
                "bob",
                None,
                Some(&chosen[..]),
                chrono::Utc::now(),
            )
            .unwrap()
        };
        assert_eq!(approve(&id, &gate), GateAnswer::OtherRun);
        assert_eq!(approve(&id, &plain), GateAnswer::NoGate);
        assert_eq!(approve(&id, "missing"), GateAnswer::NoGate);
        for (run_id, step_id) in [(&other, &gate), (&id, &plain)] {
            let row = step(p, run_id, step_id);
            assert_eq!(row.status, WorkflowStepStatus::Waiting);
            assert!(row.gate_approved_by.is_none());
            assert!(row.gate_selections.is_none());
        }

        // The gate of its own run is still answerable.
        assert_eq!(
            p.approve_gate(&other, &gate, "carol", None, None, chrono::Utc::now())
                .unwrap(),
            GateAnswer::Recorded
        );
        assert_eq!(
            approve(&other, &gate),
            GateAnswer::NotWaiting {
                status: WorkflowStepStatus::Completed
            }
        );
        let row = step(p, &other, &gate);
        assert_eq!(row.gate_approved_by.as_deref(), Some("carol"));
        assert!(row.gate_selections.is_none());
    }

    pub(crate) fn run_waiting_writes_are_fenced(p: &dyn WorkflowPersistence) {
        let (id, gen) = leased_run(p, "tok");
        assert!(!p
            .set_run_waiting(&id, "other", gen, &person_wait(&id))
            .unwrap());
        assert!(!p
            .set_run_waiting(&id, "tok", gen + 1, &person_wait(&id))
            .unwrap());
        assert_eq!(run(p, &id).status, Pending);

        assert!(p
            .set_run_waiting(&id, "tok", gen, &person_wait(&id))
            .unwrap());
        let got = run(p, &id);
        assert_eq!(got.status, Waiting);
        assert!(matches!(
            got.waiting_on,
            Some(WaitingOn::Person(GateWait { ref gate_name, ref run_id, .. }))
                if gate_name == "approve" && *run_id == id
        ));

        assert!(!p.clear_run_waiting(&id, "other", gen).unwrap());
        assert!(!p.clear_run_waiting(&id, "tok", gen + 1).unwrap());
        assert_eq!(run(p, &id).status, Waiting);

        assert!(p.clear_run_waiting(&id, "tok", gen).unwrap());
        let got = run(p, &id);
        assert_eq!(got.status, Running);
        assert!(got.waiting_on.is_none());
    }

    pub(crate) fn run_waiting_writes_leave_cancelling_and_terminal_runs(
        p: &dyn WorkflowPersistence,
    ) {
        for status in [Cancelling, Completed, Failed, Cancelled, Stopped] {
            let (id, gen) = leased_run(p, "tok");
            host_write(p, &id, status.clone());
            assert!(!p
                .set_run_waiting(&id, "tok", gen, &person_wait(&id))
                .unwrap());
            assert!(!p.clear_run_waiting(&id, "tok", gen).unwrap());
            let got = run(p, &id);
            assert_eq!(got.status, status);
            assert!(got.waiting_on.is_none());
        }
        // clear_run_waiting only changes a waiting run.
        let (id, gen) = leased_run(p, "tok");
        host_write(p, &id, Running);
        assert!(!p.clear_run_waiting(&id, "tok", gen).unwrap());
        assert_eq!(run(p, &id).status, Running);
    }

    pub(crate) fn status_write_clears_waiting_on(p: &dyn WorkflowPersistence) {
        let (id, gen) = leased_run(p, "tok");
        p.set_run_waiting(&id, "tok", gen, &person_wait(&id))
            .unwrap();
        assert_eq!(
            p.update_run_status_fenced(&id, "tok", gen, Running, None, None, chrono::Utc::now())
                .unwrap(),
            RunStatusWrite::Applied
        );
        let got = run(p, &id);
        assert_eq!(got.status, Running);
        assert!(got.waiting_on.is_none());
    }

    pub(crate) fn resource_wait_sets_and_clears(p: &dyn WorkflowPersistence) {
        let (id, gen) = running_run_under(p, None);
        let wait = WaitingOn::Resource {
            run_id: id.clone(),
            pool: PoolKey::new("merge"),
            step: "merge".to_string(),
            since: T1.to_string(),
        };
        assert!(p.set_run_waiting(&id, "tok", gen, &wait).unwrap());
        assert_wait(p, &id, Waiting, Some(&wait));
        assert!(p.clear_run_waiting(&id, "tok", gen).unwrap());
        assert_wait(p, &id, Running, None);
    }

    pub(crate) fn child_wait_marks_every_ancestor(p: &dyn WorkflowPersistence) {
        let (grandparent, _) = running_run_under(p, None);
        let (parent, _) = running_run_under(p, Some(&grandparent));
        let (child, gen) = running_run_under(p, Some(&parent));
        let wait = person_wait(&child);
        assert!(p.set_run_waiting(&child, "tok", gen, &wait).unwrap());
        for id in [&child, &parent, &grandparent] {
            assert_wait(p, id, Waiting, Some(&wait));
        }
        assert!(p.clear_run_waiting(&child, "tok", gen).unwrap());
        for id in [&child, &parent, &grandparent] {
            assert_wait(p, id, Running, None);
        }
    }

    pub(crate) fn person_wait_wins_and_oldest_among_equals(p: &dyn WorkflowPersistence) {
        let (parent, _) = running_run_under(p, None);
        let (c1, g1) = running_run_under(p, Some(&parent));
        let (c2, g2) = running_run_under(p, Some(&parent));
        let (c3, g3) = running_run_under(p, Some(&parent));
        let auto_late = automatic_wait_at(&c1, T2);
        let auto_early = automatic_wait_at(&c2, T1);
        let person = person_wait_at(&c3, T3);

        assert!(p.set_run_waiting(&c1, "tok", g1, &auto_late).unwrap());
        assert_wait(p, &parent, Waiting, Some(&auto_late));
        // Among equals, the oldest wins.
        assert!(p.set_run_waiting(&c2, "tok", g2, &auto_early).unwrap());
        assert_wait(p, &parent, Waiting, Some(&auto_early));
        // A person wait wins over older automatic ones.
        assert!(p.set_run_waiting(&c3, "tok", g3, &person).unwrap());
        assert_wait(p, &parent, Waiting, Some(&person));

        // Clearing recomputes from the children still waiting.
        assert!(p.clear_run_waiting(&c3, "tok", g3).unwrap());
        assert_wait(p, &parent, Waiting, Some(&auto_early));
        assert!(p.clear_run_waiting(&c2, "tok", g2).unwrap());
        assert_wait(p, &parent, Waiting, Some(&auto_late));
        assert!(p.clear_run_waiting(&c1, "tok", g1).unwrap());
        assert_wait(p, &parent, Running, None);
    }

    pub(crate) fn ancestor_propagation_leaves_cancelling_and_terminal_runs(
        p: &dyn WorkflowPersistence,
    ) {
        for status in [Pending, Cancelling, Completed, Failed, Cancelled, Stopped] {
            let (grandparent, _) = running_run_under(p, None);
            let parent = new_run_under(p, Some(&grandparent));
            if status != Pending {
                host_write(p, &parent, status.clone());
            }
            let (child, gen) = running_run_under(p, Some(&parent));
            assert!(p
                .set_run_waiting(&child, "tok", gen, &person_wait(&child))
                .unwrap());
            assert_wait(p, &parent, status.clone(), None);
            // The walk goes on past the untouched parent, which is not waiting itself.
            assert_wait(p, &grandparent, Running, None);
            assert!(p.clear_run_waiting(&child, "tok", gen).unwrap());
            assert_wait(p, &parent, status, None);
        }
    }

    pub(crate) fn child_ending_recomputes_ancestors(p: &dyn WorkflowPersistence) {
        let (parent, _) = running_run_under(p, None);

        // A host cancels the waiting child.
        let (child, gen) = running_run_under(p, Some(&parent));
        let wait = person_wait(&child);
        assert!(p.set_run_waiting(&child, "tok", gen, &wait).unwrap());
        assert_wait(p, &parent, Waiting, Some(&wait));
        host_write(p, &child, Cancelled);
        assert_wait(p, &parent, Running, None);

        // The child's engine ends it.
        let (child, gen) = running_run_under(p, Some(&parent));
        let wait = automatic_wait_at(&child, T2);
        assert!(p.set_run_waiting(&child, "tok", gen, &wait).unwrap());
        assert_wait(p, &parent, Waiting, Some(&wait));
        assert_eq!(
            p.update_run_status_fenced(
                &child,
                "tok",
                gen,
                Completed,
                None,
                None,
                chrono::Utc::now()
            )
            .unwrap(),
            RunStatusWrite::Applied
        );
        assert_wait(p, &parent, Running, None);
    }

    pub(crate) fn an_ancestors_own_gate_returns_when_a_child_wait_clears(
        p: &dyn WorkflowPersistence,
    ) {
        // The parent waits at its own human_approval gate.
        let (parent, pgen) = running_run_under(p, None);
        let gate = waiting_gate(p, &parent, pgen);
        let own = person_wait_at(&parent, T2);
        assert!(p.set_run_waiting(&parent, "tok", pgen, &own).unwrap());

        // An older person wait in a child hides it.
        let (child, gen) = running_run_under(p, Some(&parent));
        let wait = person_wait_at(&child, T1);
        assert!(p.set_run_waiting(&child, "tok", gen, &wait).unwrap());
        assert_wait(p, &parent, Waiting, Some(&wait));

        // When the child's wait clears, the parent shows its own gate again.
        assert!(p.clear_run_waiting(&child, "tok", gen).unwrap());
        let got = run(p, &parent);
        assert_eq!(got.status, Waiting);
        assert!(
            matches!(
                &got.waiting_on,
                Some(WaitingOn::Person(GateWait { run_id, step_id, gate_name, kind: GateKind::HumanApproval, .. }))
                    if *run_id == parent && gate_name == "approve" && step_id.as_ref() == Some(&gate)
            ),
            "{:?}",
            got.waiting_on
        );
    }

    /// `release_lease` by the holder clears the owner and leaves status and generation;
    /// another token then takes the run over at the next generation.
    pub(crate) fn released_lease_is_taken_over_at_the_next_generation(p: &dyn WorkflowPersistence) {
        let (id, gen) = leased_run(p, "a");
        host_write(p, &id, Running);
        assert!(p.release_lease(&id, "a", gen).unwrap());
        let got = run(p, &id);
        assert_eq!(got.owner_token, None);
        assert_eq!(got.lease_until, None);
        assert_eq!(got.generation, gen);
        assert_eq!(got.status, Running);
        assert_eq!(
            p.acquire_lease(&id, "b", 3600, chrono::Utc::now()).unwrap(),
            Some(gen + 1)
        );
        assert_eq!(run(p, &id).owner_token.as_deref(), Some("b"));
    }

    /// A release by a token that does not hold the run changes nothing: the holder keeps
    /// its lease, so another token cannot take the run.
    pub(crate) fn release_by_another_token_changes_nothing(p: &dyn WorkflowPersistence) {
        let (id, gen) = leased_run(p, "a");
        let before = run(p, &id);
        assert!(!p.release_lease(&id, "b", gen).unwrap());
        let got = run(p, &id);
        assert_eq!(got.owner_token.as_deref(), Some("a"));
        assert_eq!(got.lease_until, before.lease_until);
        assert_eq!(got.generation, gen);
        assert_eq!(
            p.acquire_lease(&id, "c", 3600, chrono::Utc::now()).unwrap(),
            None
        );
    }

    /// A release fenced by a generation the run has moved past changes nothing, even for
    /// the same token.
    pub(crate) fn release_at_a_stale_generation_changes_nothing(p: &dyn WorkflowPersistence) {
        let (id, gen_1) = leased_run(p, "a");
        assert!(p.release_lease(&id, "a", gen_1).unwrap());
        let gen_2 = p
            .acquire_lease(&id, "a", 3600, chrono::Utc::now())
            .unwrap()
            .unwrap();
        assert_eq!(gen_2, gen_1 + 1);
        assert!(!p.release_lease(&id, "a", gen_1).unwrap());
        let got = run(p, &id);
        assert_eq!(got.owner_token.as_deref(), Some("a"));
        assert!(got.lease_until.is_some());
        assert_eq!(got.generation, gen_2);
        assert_eq!(
            p.acquire_lease(&id, "b", 3600, chrono::Utc::now()).unwrap(),
            None
        );
    }

    pub(crate) fn release_of_a_missing_run_is_false(p: &dyn WorkflowPersistence) {
        assert!(!p.release_lease("no-such-run", "a", 1).unwrap());
    }

    /// Writes fenced by a released `(token, generation)` fail with `LeaseLost`, before
    /// and after another engine takes the run over.
    pub(crate) fn released_fence_is_lease_lost(p: &dyn WorkflowPersistence) {
        let (id, gen) = leased_run(p, "a");
        host_write(p, &id, Running);
        assert!(p.release_lease(&id, "a", gen).unwrap());
        let r =
            p.update_run_status_fenced(&id, "a", gen, Completed, None, None, chrono::Utc::now());
        assert!(is_lease_lost(&r), "{r:?}");
        let gen_b = p
            .acquire_lease(&id, "b", 3600, chrono::Utc::now())
            .unwrap()
            .unwrap();
        let r =
            p.update_run_status_fenced(&id, "a", gen, Completed, None, None, chrono::Utc::now());
        assert!(is_lease_lost(&r), "{r:?}");
        assert_eq!(
            p.update_run_status_fenced(&id, "b", gen_b, Completed, None, None, chrono::Utc::now())
                .unwrap(),
            RunStatusWrite::Applied
        );
    }

    /// A store with a wake counter (read by `count`) raises it when a run ends or
    /// suspends and when a gate's answer is recorded, and on nothing else.
    pub(crate) fn raises_wake_on_end_suspend_and_answers(
        p: &dyn WorkflowPersistence,
        count: &dyn Fn() -> u64,
    ) {
        let id = new_run(p);
        let approved = waiting_gate(p, &id, 0);
        let rejected = waiting_gate(p, &id, 0);
        assert_eq!(count(), 0, "inserting and updating steps doesn't raise");

        let now = chrono::Utc::now();
        assert_eq!(
            p.approve_gate(&id, &approved, "alice", None, None, now)
                .unwrap(),
            GateAnswer::Recorded
        );
        assert_eq!(count(), 1, "an approval raises");
        assert!(matches!(
            p.approve_gate(&id, &approved, "alice", None, None, now)
                .unwrap(),
            GateAnswer::NotWaiting { .. }
        ));
        assert_eq!(count(), 1, "an answer to a gate not waiting doesn't raise");
        assert_eq!(
            p.reject_gate(&id, &rejected, "bob", None, now).unwrap(),
            GateAnswer::Recorded
        );
        assert_eq!(count(), 2, "a rejection raises");

        let gen = p.acquire_lease(&id, "tok", 3600, now).unwrap().unwrap();
        assert_eq!(
            p.update_run_status_fenced(&id, "tok", gen, Running, None, None, now)
                .unwrap(),
            RunStatusWrite::Applied
        );
        assert_eq!(count(), 2, "a run going on doesn't raise");

        let wait = WaitingOn::Resource {
            run_id: id.clone(),
            pool: PoolKey::new("agent"),
            step: "build".to_string(),
            since: T1.to_string(),
        };
        assert!(p.set_run_waiting(&id, "tok", gen, &wait).unwrap());
        assert_eq!(count(), 3, "a run suspending raises");
        assert!(!p.set_run_waiting(&id, "other", gen, &wait).unwrap());
        assert_eq!(count(), 3, "a refused wait doesn't raise");
        assert!(p.clear_run_waiting(&id, "tok", gen).unwrap());
        assert_eq!(count(), 3, "a run resuming doesn't raise");

        host_write(p, &id, Completed);
        assert_eq!(count(), 4, "a run ending raises");
        assert!(matches!(
            p.update_run_status(&id, Failed, None, None, now).unwrap(),
            RunStatusWrite::Kept { .. }
        ));
        assert_eq!(count(), 4, "a kept status doesn't raise");
    }
}

/// Generate one `#[test]` per [`step_progress_contract`] check. `$fresh` builds a fresh
/// store.
#[cfg(test)]
macro_rules! step_progress_contract_tests {
    ($fresh:expr) => {
        mod step_progress_contract_tests {
            #[allow(unused_imports)]
            use super::*;
            use crate::test_helpers::step_progress_contract as c;

            #[test]
            fn progress_reads_back_while_running() {
                c::progress_reads_back_while_running(&$fresh);
            }
            #[test]
            fn newest_progress_replaces_the_previous() {
                c::newest_progress_replaces_the_previous(&$fresh);
            }
            #[test]
            fn progress_write_leaves_a_terminal_row() {
                c::progress_write_leaves_a_terminal_row(&$fresh);
            }
            #[test]
            fn stale_progress_write_is_lease_lost() {
                c::stale_progress_write_is_lease_lost(&$fresh);
            }
            #[test]
            fn progress_write_to_a_missing_step_is_an_error() {
                c::progress_write_to_a_missing_step_is_an_error(&$fresh);
            }
            #[test]
            fn starting_update_clears_progress() {
                c::starting_update_clears_progress(&$fresh);
            }
            #[test]
            fn terminal_update_keeps_progress() {
                c::terminal_update_keeps_progress(&$fresh);
            }
            #[test]
            fn script_wait_reads_back_while_running() {
                c::script_wait_reads_back_while_running(&$fresh);
            }
            #[test]
            fn newest_script_wait_replaces_the_previous() {
                c::newest_script_wait_replaces_the_previous(&$fresh);
            }
            #[test]
            fn starting_update_clears_script_wait() {
                c::starting_update_clears_script_wait(&$fresh);
            }
            #[test]
            fn terminal_update_clears_script_wait() {
                c::terminal_update_clears_script_wait(&$fresh);
            }
            #[test]
            fn progress_at_reads_back_while_running() {
                c::progress_at_reads_back_while_running(&$fresh);
            }
            #[test]
            fn progress_at_none_clears_it() {
                c::progress_at_none_clears_it(&$fresh);
            }
            #[test]
            fn starting_update_clears_progress_at() {
                c::starting_update_clears_progress_at(&$fresh);
            }
            #[test]
            fn terminal_update_keeps_progress_at() {
                c::terminal_update_keeps_progress_at(&$fresh);
            }
        }
    };
}
#[cfg(test)]
pub(crate) use step_progress_contract_tests;

/// Contract tests for `StepStore::set_step_progress` (#388), shared by the in-memory and
/// SQLite backends so both behave the same.
#[cfg(test)]
pub(crate) mod step_progress_contract {
    use crate::cancellation_reason::CancellationReason;
    use crate::engine_error::EngineError;
    use crate::status::WorkflowStepStatus;
    use crate::test_helpers::{create_test_run, step_progress};
    use crate::traits::persistence::{
        NewStep, StepProgressUpdate, StepUpdate, WorkflowPersistence,
    };
    use crate::types::{ScriptWait, StepProgress, WorkflowRunStep};

    /// A leased run with one running step; returns (run id, step id, generation).
    fn running_step(p: &dyn WorkflowPersistence) -> (String, String, i64) {
        let run_id = create_test_run(p);
        let gen = p
            .acquire_lease(&run_id, "tok", 3600, chrono::Utc::now())
            .unwrap()
            .unwrap();
        let step_id = p
            .insert_step(
                NewStep {
                    generation: gen,
                    workflow_run_id: run_id.clone(),
                    step_name: "s".to_string(),
                    role: crate::constants::STEP_ROLE_SCRIPT.to_string(),
                    can_commit: false,
                    position: 0,
                    iteration: 0,
                    retry_count: Some(0),
                    gate: None,
                    script: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        (run_id, step_id, gen)
    }

    fn step(p: &dyn WorkflowPersistence, run_id: &str, step_id: &str) -> WorkflowRunStep {
        p.get_steps(run_id)
            .unwrap()
            .into_iter()
            .find(|s| s.id == step_id)
            .unwrap()
    }

    fn progress(doing: &str, done: u64) -> StepProgress {
        step_progress(doing, Some(done), Some(10))
    }

    fn at(secs: i64) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from_timestamp(1_800_000_000 + secs, 0).unwrap()
    }

    /// The `progress_at` that [`update`] writes with output at `secs`: a time of its own,
    /// so a store that mixed it up with `last_output_at` is seen.
    fn changed_at(secs: i64) -> chrono::DateTime<chrono::Utc> {
        at(secs - 1_000)
    }

    fn update(gen: i64, doing: &str, done: u64, secs: i64) -> StepProgressUpdate {
        StepProgressUpdate {
            generation: gen,
            output_file: Some(format!("/logs/{doing}.log")),
            progress: Some(progress(doing, done)),
            progress_at: Some(changed_at(secs)),
            last_output_at: Some(at(secs)),
            script_wait: None,
        }
    }

    fn person(message: &str, secs: i64) -> ScriptWait {
        ScriptWait::Person {
            message: message.to_string(),
            since_at: at(secs),
        }
    }

    fn quiet(message: &str, secs: i64, until: Option<i64>) -> ScriptWait {
        ScriptWait::Quiet {
            message: message.to_string(),
            since_at: at(secs),
            until: until.map(at),
        }
    }

    fn with_wait(gen: i64, wait: Option<ScriptWait>) -> StepProgressUpdate {
        StepProgressUpdate {
            script_wait: wait,
            ..update(gen, "build", 3, 1)
        }
    }

    fn status_update(gen: i64, status: WorkflowStepStatus) -> StepUpdate {
        StepUpdate::new(gen, status)
    }

    fn stored_time(row: &WorkflowRunStep) -> Option<chrono::DateTime<chrono::Utc>> {
        row.last_output_at.as_deref().map(|t| {
            chrono::DateTime::parse_from_rfc3339(t)
                .unwrap()
                .with_timezone(&chrono::Utc)
        })
    }

    fn stored_progress_at(row: &WorkflowRunStep) -> Option<chrono::DateTime<chrono::Utc>> {
        row.progress_at.as_deref().map(|t| {
            chrono::DateTime::parse_from_rfc3339(t)
                .unwrap()
                .with_timezone(&chrono::Utc)
        })
    }

    pub(crate) fn progress_reads_back_while_running(p: &dyn WorkflowPersistence) {
        let (run_id, step_id, gen) = running_step(p);
        assert_eq!(step(p, &run_id, &step_id).progress, None);
        assert_eq!(step(p, &run_id, &step_id).last_output_at, None);
        p.set_step_progress(&step_id, update(gen, "build", 3, 1))
            .unwrap();
        let row = step(p, &run_id, &step_id);
        assert_eq!(row.progress, Some(progress("build", 3)));
        assert_eq!(stored_time(&row), Some(at(1)));
        assert_eq!(row.output_file.as_deref(), Some("/logs/build.log"));
    }

    pub(crate) fn newest_progress_replaces_the_previous(p: &dyn WorkflowPersistence) {
        let (run_id, step_id, gen) = running_step(p);
        p.set_step_progress(&step_id, update(gen, "build", 3, 1))
            .unwrap();
        p.set_step_progress(&step_id, update(gen, "test", 7, 2))
            .unwrap();
        let row = step(p, &run_id, &step_id);
        assert_eq!(row.progress, Some(progress("test", 7)));
        assert_eq!(stored_time(&row), Some(at(2)));
        assert_eq!(row.output_file.as_deref(), Some("/logs/test.log"));
        // `None` clears, unlike `StepUpdate::output_file`.
        p.set_step_progress(
            &step_id,
            StepProgressUpdate {
                generation: gen,
                output_file: None,
                progress: None,
                progress_at: None,
                last_output_at: None,
                script_wait: None,
            },
        )
        .unwrap();
        let row = step(p, &run_id, &step_id);
        assert_eq!(row.progress, None);
        assert_eq!(row.progress_at, None);
        assert_eq!(row.last_output_at, None);
        assert_eq!(row.output_file, None);
    }

    pub(crate) fn progress_write_leaves_a_terminal_row(p: &dyn WorkflowPersistence) {
        let (run_id, step_id, gen) = running_step(p);
        p.set_step_progress(&step_id, update(gen, "build", 3, 1))
            .unwrap();
        p.update_step(
            &step_id,
            status_update(gen, WorkflowStepStatus::Failed),
            chrono::Utc::now(),
        )
        .unwrap();
        p.set_step_progress(&step_id, update(gen, "late", 9, 5))
            .unwrap();
        let row = step(p, &run_id, &step_id);
        assert_eq!(row.progress, Some(progress("build", 3)));
        assert_eq!(stored_time(&row), Some(at(1)));
        assert_eq!(row.output_file.as_deref(), Some("/logs/build.log"));
    }

    pub(crate) fn stale_progress_write_is_lease_lost(p: &dyn WorkflowPersistence) {
        let (run_id, step_id, gen) = running_step(p);
        let r = p.set_step_progress(&step_id, update(gen - 1, "stale", 1, 1));
        assert!(
            matches!(
                r,
                Err(EngineError::Cancelled(CancellationReason::LeaseLost))
            ),
            "{r:?}"
        );
        assert_eq!(step(p, &run_id, &step_id).progress, None);
    }

    pub(crate) fn progress_write_to_a_missing_step_is_an_error(p: &dyn WorkflowPersistence) {
        let (_, _, gen) = running_step(p);
        let r = p.set_step_progress("no-such-step", update(gen, "x", 1, 1));
        assert!(matches!(r, Err(EngineError::Persistence(_))), "{r:?}");
    }

    pub(crate) fn starting_update_clears_progress(p: &dyn WorkflowPersistence) {
        let (run_id, step_id, gen) = running_step(p);
        p.set_step_progress(&step_id, update(gen, "build", 3, 1))
            .unwrap();
        p.update_step(
            &step_id,
            status_update(gen, WorkflowStepStatus::Running),
            chrono::Utc::now(),
        )
        .unwrap();
        let row = step(p, &run_id, &step_id);
        assert_eq!(row.progress, None);
        assert_eq!(row.progress_at, None);
        assert_eq!(row.last_output_at, None);
    }

    pub(crate) fn terminal_update_keeps_progress(p: &dyn WorkflowPersistence) {
        let (run_id, step_id, gen) = running_step(p);
        p.set_step_progress(&step_id, update(gen, "build", 3, 1))
            .unwrap();
        p.update_step(
            &step_id,
            status_update(gen, WorkflowStepStatus::Completed),
            chrono::Utc::now(),
        )
        .unwrap();
        let row = step(p, &run_id, &step_id);
        assert_eq!(row.status, WorkflowStepStatus::Completed);
        assert_eq!(row.progress, Some(progress("build", 3)));
        assert_eq!(stored_progress_at(&row), Some(changed_at(1)));
        assert_eq!(stored_time(&row), Some(at(1)));
    }

    pub(crate) fn script_wait_reads_back_while_running(p: &dyn WorkflowPersistence) {
        let (run_id, step_id, gen) = running_step(p);
        assert_eq!(step(p, &run_id, &step_id).script_wait, None);
        for wait in [
            person("Allow access", 1),
            quiet("CI checks", 2, Some(600)),
            quiet("CI checks", 3, None),
        ] {
            p.set_step_progress(&step_id, with_wait(gen, Some(wait.clone())))
                .unwrap();
            let row = step(p, &run_id, &step_id);
            assert_eq!(row.status, WorkflowStepStatus::Running);
            assert_eq!(row.script_wait, Some(wait));
            assert_eq!(row.progress, Some(progress("build", 3)));
        }
    }

    pub(crate) fn newest_script_wait_replaces_the_previous(p: &dyn WorkflowPersistence) {
        let (run_id, step_id, gen) = running_step(p);
        p.set_step_progress(&step_id, with_wait(gen, Some(person("a", 1))))
            .unwrap();
        p.set_step_progress(&step_id, with_wait(gen, Some(quiet("b", 2, None))))
            .unwrap();
        assert_eq!(
            step(p, &run_id, &step_id).script_wait,
            Some(quiet("b", 2, None))
        );
        // `None` clears it.
        p.set_step_progress(&step_id, with_wait(gen, None)).unwrap();
        let row = step(p, &run_id, &step_id);
        assert_eq!(row.script_wait, None);
        assert_eq!(row.progress, Some(progress("build", 3)));
    }

    pub(crate) fn starting_update_clears_script_wait(p: &dyn WorkflowPersistence) {
        let (run_id, step_id, gen) = running_step(p);
        p.set_step_progress(&step_id, with_wait(gen, Some(person("a", 1))))
            .unwrap();
        p.update_step(
            &step_id,
            status_update(gen, WorkflowStepStatus::Running),
            chrono::Utc::now(),
        )
        .unwrap();
        assert_eq!(step(p, &run_id, &step_id).script_wait, None);
    }

    pub(crate) fn terminal_update_clears_script_wait(p: &dyn WorkflowPersistence) {
        let (run_id, step_id, gen) = running_step(p);
        p.set_step_progress(&step_id, with_wait(gen, Some(person("a", 1))))
            .unwrap();
        p.update_step(
            &step_id,
            status_update(gen, WorkflowStepStatus::Completed),
            chrono::Utc::now(),
        )
        .unwrap();
        let row = step(p, &run_id, &step_id);
        assert_eq!(row.status, WorkflowStepStatus::Completed);
        assert_eq!(row.script_wait, None);
        assert_eq!(row.progress, Some(progress("build", 3)), "progress stays");
    }

    pub(crate) fn progress_at_reads_back_while_running(p: &dyn WorkflowPersistence) {
        let (run_id, step_id, gen) = running_step(p);
        assert_eq!(step(p, &run_id, &step_id).progress_at, None);
        p.set_step_progress(&step_id, update(gen, "build", 3, 1))
            .unwrap();
        let row = step(p, &run_id, &step_id);
        assert_eq!(stored_progress_at(&row), Some(changed_at(1)));
        assert_eq!(stored_time(&row), Some(at(1)), "a column of its own");
        p.set_step_progress(&step_id, update(gen, "test", 7, 2))
            .unwrap();
        let row = step(p, &run_id, &step_id);
        assert_eq!(stored_progress_at(&row), Some(changed_at(2)), "replaced");
    }

    pub(crate) fn progress_at_none_clears_it(p: &dyn WorkflowPersistence) {
        let (run_id, step_id, gen) = running_step(p);
        p.set_step_progress(&step_id, update(gen, "build", 3, 1))
            .unwrap();
        p.set_step_progress(
            &step_id,
            StepProgressUpdate {
                progress_at: None,
                ..update(gen, "build", 3, 2)
            },
        )
        .unwrap();
        let row = step(p, &run_id, &step_id);
        assert_eq!(row.progress_at, None);
        assert_eq!(row.progress, Some(progress("build", 3)));
        assert_eq!(stored_time(&row), Some(at(2)));
    }

    /// A retry's attempt and a resumed step start with an update to `running` (or
    /// `waiting`, for a gate): either clears `progress_at`.
    pub(crate) fn starting_update_clears_progress_at(p: &dyn WorkflowPersistence) {
        for status in [WorkflowStepStatus::Running, WorkflowStepStatus::Waiting] {
            let (run_id, step_id, gen) = running_step(p);
            p.set_step_progress(&step_id, update(gen, "build", 3, 1))
                .unwrap();
            assert!(step(p, &run_id, &step_id).progress_at.is_some());
            p.update_step(
                &step_id,
                status_update(gen, status.clone()),
                chrono::Utc::now(),
            )
            .unwrap();
            let row = step(p, &run_id, &step_id);
            assert_eq!(row.status, status);
            assert_eq!(row.progress_at, None, "{status:?}");
        }
    }

    /// A step that ended keeps the `progress_at` of its last progress.
    pub(crate) fn terminal_update_keeps_progress_at(p: &dyn WorkflowPersistence) {
        for status in [
            WorkflowStepStatus::Completed,
            WorkflowStepStatus::Failed,
            WorkflowStepStatus::TimedOut,
        ] {
            let (run_id, step_id, gen) = running_step(p);
            p.set_step_progress(&step_id, update(gen, "build", 3, 1))
                .unwrap();
            p.update_step(
                &step_id,
                status_update(gen, status.clone()),
                chrono::Utc::now(),
            )
            .unwrap();
            let row = step(p, &run_id, &step_id);
            assert_eq!(row.status, status);
            assert_eq!(stored_progress_at(&row), Some(changed_at(1)), "{status:?}");
        }
    }
}
