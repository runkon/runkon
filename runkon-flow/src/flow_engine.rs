use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::cancellation::CancellationToken;
use crate::cancellation_reason::CancellationReason;
use crate::dsl::validation::{report_missing_target, CallTarget};
use crate::dsl::{
    detect_workflow_cycles, ValidationError, ValidationReport, WorkflowDef, WorkflowLoadError,
    WorkflowNode,
};
use crate::engine::{
    lease_still_held, run_workflow_engine, ChildWorkflowContext, ChildWorkflowRunner,
    ExecutionState,
};
use crate::engine_error::EngineError;
use crate::events::EventSink;
use crate::output_schema::OutputSchema;
use crate::status::WorkflowRunStatus;
use crate::traits::action_executor::{ActionExecutor, ActionRegistry};
use crate::traits::gate_resolver::{GateResolver, GateResolverRegistry};
use crate::traits::item_provider::{ItemProvider, ItemProviderRegistry};
use crate::traits::persistence::prelude::*;
use crate::traits::persistence::RunStatusWrite;
use crate::traits::run_context::RunContext;
use crate::traits::script_env_provider::ScriptEnvProvider;
use crate::traits::workflow_resolver::WorkflowResolver;
use crate::types::{WaitingOn, WorkflowExecConfig, WorkflowResult};
use crate::workflow_resolver_directory::DirectoryWorkflowResolver;

// ---------------------------------------------------------------------------
// FlowEngine
// ---------------------------------------------------------------------------

/// All per-run state needed by `cancel_run()` and `Drop`. Stored atomically in
/// a single `Mutex<HashMap>` so register/deregister/drain are each one lock.
struct ActiveRunEntry {
    token: CancellationToken,
    persistence: Arc<dyn WorkflowPersistence>,
    registry: Arc<ActionRegistry>,
    /// (executor_label, step_id) of the step currently in flight, if any.
    exec_info: Arc<Mutex<Option<(String, String)>>>,
    /// Stop flag for the lease refresh thread. Set to `true` to ask it to exit.
    refresh_stop: Arc<AtomicBool>,
    /// Thread handle used to `unpark()` the refresh thread for fast teardown.
    refresh_thread: Option<std::thread::Thread>,
    /// Join handle for the refresh thread.
    refresh_handle: Option<std::thread::JoinHandle<()>>,
}

// ---------------------------------------------------------------------------
// Lease refresh thread
// ---------------------------------------------------------------------------

/// How long the refresh thread waits before it tries a renewal that failed again, at most.
/// It waits less when the lease runs out sooner or when the refresh interval is shorter.
const LEASE_RETRY_INTERVAL: Duration = Duration::from_secs(1);

struct RefreshContext {
    persistence: Arc<dyn WorkflowPersistence>,
    run_id: String,
    token: String,
    ttl_seconds: i64,
    refresh_interval: Duration,
    /// How long to wait before trying a renewal that failed with a store error again.
    retry_interval: Duration,
    /// The `now` the lease was last taken or renewed with: it lasts `ttl_seconds` from then.
    lease_renewed_at: chrono::DateTime<chrono::Utc>,
    stop: Arc<AtomicBool>,
    cancellation: CancellationToken,
    registry: Arc<ActionRegistry>,
    exec_info: Arc<Mutex<Option<(String, String)>>>,
    /// Renews the run's pool place after each lease refresh; `None` without a pool store.
    places: Option<crate::pools::PlaceRenewer>,
}

/// How the refresh thread ended. The thread drops it; the tests read it.
#[derive(Debug)]
#[cfg_attr(not(test), allow(dead_code))]
enum RefreshEnd {
    /// Asked to stop: the run ended.
    Stopped,
    /// Another engine holds the lease; the run was cancelled with `LeaseLost`.
    Reclaimed,
    /// Renewals failed with store errors until the lease ran out; the run was cancelled
    /// with `LeaseLost`.
    RanOut {
        failing_for: Duration,
        last_error: String,
    },
}

/// What the refresh thread logs when the lease ran out while its renewals were failing.
fn ran_out_message(run_id: &str, failing_for: Duration, last_error: &str) -> String {
    format!(
        "run {run_id}: lease renewals failed for {failing_for:?}, last error: {last_error}; \
         the lease has run out, aborting"
    )
}

/// Keep the run's lease: renew it every `refresh_interval` until asked to stop.
///
/// A renewal that finds another owner cancels the run with `LeaseLost` at once. One that
/// fails with a store error is tried again every `retry_interval` until the lease last
/// renewed runs out, and only then cancels the run with `LeaseLost`: nobody else can take
/// the run before then, so a store that stalls for a while doesn't end a healthy run.
fn refresh_lease_loop(ctx: RefreshContext) -> RefreshEnd {
    let ttl = chrono::Duration::seconds(ctx.ttl_seconds);
    let mut lease_until = ctx.lease_renewed_at + ttl;
    // The `now` of the first renewal that failed since the last one that worked.
    let mut failing_since: Option<chrono::DateTime<chrono::Utc>> = None;
    let mut wait = ctx.refresh_interval;
    loop {
        // `stop_refresh_thread` unparks the thread, so a stop ends any wait at once. A
        // spurious wakeup only makes the next try early.
        std::thread::park_timeout(wait);
        if ctx.stop.load(Ordering::SeqCst) {
            return RefreshEnd::Stopped;
        }
        let now = chrono::Utc::now();
        match lease_still_held(
            ctx.persistence.as_ref(),
            &ctx.run_id,
            &ctx.token,
            ctx.ttl_seconds,
            None,
            now,
        ) {
            Ok(true) => {
                lease_until = now + ttl;
                if let Some(since) = failing_since.take() {
                    tracing::info!(
                        "run {}: lease renewed after failing for {:?}",
                        ctx.run_id,
                        (now - since).to_std().unwrap_or_default()
                    );
                }
                // Renewed. The run's pool place is renewed with it, so a dead run's place
                // expires with its lease and `reap_expired` frees it.
                if let Some(places) = &ctx.places {
                    places.renew(&ctx.run_id);
                }
                wait = ctx.refresh_interval;
            }
            Ok(false) => {
                tracing::warn!(
                    "run {}: lease reclaimed by another engine, aborting",
                    ctx.run_id
                );
                abort_run(
                    &ctx.cancellation,
                    CancellationReason::LeaseLost,
                    &ctx.registry,
                    &ctx.exec_info,
                );
                return RefreshEnd::Reclaimed;
            }
            Err(e) => {
                let since = *failing_since.get_or_insert(now);
                let left = (lease_until - chrono::Utc::now())
                    .to_std()
                    .unwrap_or_default();
                if left.is_zero() {
                    let failing_for = (now - since).to_std().unwrap_or_default();
                    let last_error = e.to_string();
                    tracing::warn!("{}", ran_out_message(&ctx.run_id, failing_for, &last_error));
                    abort_run(
                        &ctx.cancellation,
                        CancellationReason::LeaseLost,
                        &ctx.registry,
                        &ctx.exec_info,
                    );
                    return RefreshEnd::RanOut {
                        failing_for,
                        last_error,
                    };
                }
                // The last try lands when the lease runs out, not up to a retry after it.
                wait = ctx.retry_interval.min(left);
                tracing::warn!(
                    "run {}: lease refresh DB error: {e}; retrying in {wait:?} \
                     (the lease runs out in {left:?})",
                    ctx.run_id
                );
            }
        }
    }
}

/// Stop one run: cancel its token, then ask the executor of the step in flight to stop.
///
/// The host's shutdown flag ([`WorkflowExecConfig::shutdown`]) is never written: other
/// runs may share it.
fn abort_run(
    token: &CancellationToken,
    reason: CancellationReason,
    registry: &Arc<ActionRegistry>,
    exec_info: &Mutex<Option<(String, String)>>,
) {
    token.cancel(reason);
    let snap = exec_info.lock().unwrap_or_else(|e| e.into_inner()).clone();
    if let Some((exec_label, step_id)) = snap {
        crate::executors::cancel_step_executor(registry, exec_label, step_id);
    }
}

/// Signal the refresh thread to exit and wake it immediately.
fn stop_refresh_thread(stop: &AtomicBool, thread: Option<&std::thread::Thread>) {
    stop.store(true, Ordering::SeqCst);
    if let Some(t) = thread {
        t.unpark();
    }
}

/// The primary harness for running and validating workflows.
///
/// Produced by [`FlowEngineBuilder::build()`].
///
/// # Ownership: builder vs `RunInput`
///
/// The builder holds engine-wide hooks: gate resolvers, the workflow resolver and
/// event sinks. Runs take their per-run registries (actions, item providers) and
/// the script env provider from [`RunInput`] / [`ChildRunInput`]. The actions and
/// item providers registered on the builder are used only by [`FlowEngine::validate`];
/// use [`FlowEngine::validate_with`] to pre-flight against a run's own registries.
pub struct FlowEngine {
    pub(crate) action_registry: ActionRegistry,
    pub(crate) item_provider_registry: ItemProviderRegistry,
    pub(crate) gate_resolver_registry: Arc<GateResolverRegistry>,
    pub(crate) workflow_resolver: Option<Arc<dyn WorkflowResolver>>,
    pub(crate) event_sinks: Vec<Arc<dyn EventSink>>,
    /// The host's pool store and agent pool; `None` runs steps without pool places.
    pub(crate) pool_config: Option<Arc<crate::pools::PoolConfig>>,
    /// All per-run cancellation state in a single map so register/deregister
    /// are atomic (one lock covers token + shutdown + persistence + registry).
    active_runs: Mutex<HashMap<String, ActiveRunEntry>>,
}

/// All inputs required to start a top-level workflow execution via [`FlowEngine::run_workflow`].
///
/// When adding new fields to [`crate::engine::ExecutionState`], add the corresponding slot here
/// so production callers can supply them without reaching into `test_helpers`.
#[non_exhaustive]
pub struct RunInput {
    pub persistence: Arc<dyn WorkflowPersistence>,
    pub workflow_run_id: String,
    pub workflow_name: String,
    pub action_registry: Arc<ActionRegistry>,
    pub item_provider_registry: Arc<ItemProviderRegistry>,
    pub script_env_provider: Arc<dyn ScriptEnvProvider>,
    pub run_ctx: Arc<dyn RunContext>,
    pub extra_plugin_dirs: Vec<String>,
    pub model: Option<String>,
    pub exec_config: WorkflowExecConfig,
    pub inputs: HashMap<String, String>,
    /// Empty string for top-level runs.
    pub parent_run_id: String,
    pub depth: u32,
    pub target_label: Option<String>,
    pub default_as_identity: Option<String>,
    pub triggered_by_hook: bool,
    /// Host schema lookup. Build it on [`crate::lookup::PipelineLayers`] so schemas
    /// resolve repo-first, then through the host's fallback roots, like every other
    /// pipeline file.
    #[allow(clippy::type_complexity)]
    pub schema_resolver:
        Option<Arc<dyn Fn(&str) -> crate::engine_error::Result<OutputSchema> + Send + Sync>>,
    pub child_runner: Option<Arc<dyn ChildWorkflowRunner>>,
    pub cancellation: CancellationToken,
    /// Per-run sinks appended after the engine's own event sinks.
    pub event_sinks: Vec<Arc<dyn EventSink>>,
}

/// Inputs for running a child workflow from a [`ChildWorkflowRunner`] implementation.
///
/// Pairs with [`ChildWorkflowContext`] (projected from the parent run) to supply fields
/// that the parent context does not carry. Pass to [`FlowEngine::run_child`].
///
/// **Note on `child_runner`:** pass `Some(Arc::clone(&self_runner))` from a
/// `ChildWorkflowRunner::execute_child` implementation so grandchild workflow calls work.
/// A `None` value produces a child run that cannot fan out further.
#[non_exhaustive]
pub struct ChildRunInput {
    /// The pre-created child run ID (from persistence).
    pub workflow_run_id: String,
    pub persistence: Arc<dyn WorkflowPersistence>,
    pub action_registry: Arc<ActionRegistry>,
    pub item_provider_registry: Arc<ItemProviderRegistry>,
    pub script_env_provider: Arc<dyn ScriptEnvProvider>,
    /// Re-inject the same runner for grandchild support; `None` disables further nesting.
    pub child_runner: Option<Arc<dyn ChildWorkflowRunner>>,
    #[allow(clippy::type_complexity)]
    pub schema_resolver:
        Option<Arc<dyn Fn(&str) -> crate::engine_error::Result<OutputSchema> + Send + Sync>>,
    /// Maps to `ExecutionState::default_as_identity`.
    pub as_identity: Option<String>,
    pub depth: u32,
    pub cancellation: CancellationToken,
    pub target_label: Option<String>,
    pub triggered_by_hook: bool,
    /// When `Some`, replaces the parent context's `inputs`; when `None`, parent inputs flow through.
    pub inputs_override: Option<HashMap<String, String>>,
}

impl RunInput {
    /// Construct a `RunInput` with required fields; all optional/defaultable fields are zeroed.
    ///
    /// Use direct field assignment (`input.model = Some(...)`) to set any optional fields.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        persistence: Arc<dyn WorkflowPersistence>,
        workflow_run_id: String,
        workflow_name: String,
        action_registry: Arc<ActionRegistry>,
        item_provider_registry: Arc<ItemProviderRegistry>,
        script_env_provider: Arc<dyn ScriptEnvProvider>,
        run_ctx: Arc<dyn RunContext>,
        cancellation: CancellationToken,
    ) -> Self {
        Self {
            persistence,
            workflow_run_id,
            workflow_name,
            action_registry,
            item_provider_registry,
            script_env_provider,
            run_ctx,
            extra_plugin_dirs: vec![],
            model: None,
            exec_config: WorkflowExecConfig::default(),
            inputs: HashMap::new(),
            parent_run_id: String::new(),
            depth: 0,
            target_label: None,
            default_as_identity: None,
            triggered_by_hook: false,
            schema_resolver: None,
            child_runner: None,
            cancellation,
            event_sinks: vec![],
        }
    }
}

impl ChildRunInput {
    /// Construct a `ChildRunInput` with required fields; all optional/defaultable fields are zeroed.
    ///
    /// Use direct field assignment (`input.as_identity = Some(...)`) to set any optional fields.
    pub fn new(
        workflow_run_id: String,
        persistence: Arc<dyn WorkflowPersistence>,
        action_registry: Arc<ActionRegistry>,
        item_provider_registry: Arc<ItemProviderRegistry>,
        script_env_provider: Arc<dyn ScriptEnvProvider>,
        depth: u32,
        cancellation: CancellationToken,
    ) -> Self {
        Self {
            workflow_run_id,
            persistence,
            action_registry,
            item_provider_registry,
            script_env_provider,
            child_runner: None,
            schema_resolver: None,
            as_identity: None,
            depth,
            cancellation,
            target_label: None,
            triggered_by_hook: false,
            inputs_override: None,
        }
    }
}

/// Build an `ExecutionState` from caller-supplied config fields with all runtime accumulators
/// zeroed. Centralises the accumulator defaults so `run_workflow` and `run_child` stay in sync.
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn make_fresh_execution_state(
    persistence: Arc<dyn WorkflowPersistence>,
    action_registry: Arc<ActionRegistry>,
    item_provider_registry: Arc<ItemProviderRegistry>,
    script_env_provider: Arc<dyn ScriptEnvProvider>,
    workflow_run_id: String,
    workflow_name: String,
    run_ctx: Arc<dyn RunContext>,
    extra_plugin_dirs: Vec<String>,
    model: Option<String>,
    exec_config: WorkflowExecConfig,
    inputs: HashMap<String, String>,
    parent_run_id: String,
    depth: u32,
    target_label: Option<String>,
    default_as_identity: Option<String>,
    triggered_by_hook: bool,
    #[allow(clippy::type_complexity)] schema_resolver: Option<
        Arc<dyn Fn(&str) -> crate::engine_error::Result<OutputSchema> + Send + Sync>,
    >,
    child_runner: Option<Arc<dyn ChildWorkflowRunner>>,
    cancellation: CancellationToken,
    event_sinks: Arc<[Arc<dyn EventSink>]>,
) -> ExecutionState {
    ExecutionState {
        persistence,
        action_registry,
        script_env_provider,
        workflow_run_id,
        workflow_name,
        run_ctx,
        extra_plugin_dirs,
        model,
        exec_config,
        inputs,
        parent_run_id,
        depth,
        target_label,
        default_as_identity,
        gate_resolvers: Arc::default(),
        triggered_by_hook,
        schema_resolver,
        child_runner,
        cancellation,
        event_sinks,
        registry: item_provider_registry,
        // Runtime accumulators — zeroed for a fresh run.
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
        last_heartbeat_at: ExecutionState::new_heartbeat(),
        current_execution_id: Arc::new(Mutex::new(None)),
        owner_token: None,
        lease_generation: None,
        pools: Default::default(),
    }
}

impl FlowEngine {
    /// Validate a workflow definition against the registered executors, providers,
    /// and gate resolvers.
    ///
    /// Collects all errors before returning. Returns `Ok(())` when valid, or
    /// `Err(errors)` with one entry per problem found. Public so CI lint tools
    /// can call it without actually running the workflow.
    ///
    /// # Registry asymmetry with `run()`
    ///
    /// This method validates against the **`FlowEngine`'s own registries** (the
    /// actions and item providers registered on `FlowEngineBuilder`).
    /// `run_workflow` / `run_child` validate against the registries in
    /// `RunInput` / `ChildRunInput` instead. Because the two sets are independent,
    /// a workflow that passes `validate()` may still be rejected by a run whose
    /// registries differ. Use `validate()` for hosts that register executors on the
    /// builder (CI lint without a run). To pre-flight against exactly the
    /// registries a run will use, call [`FlowEngine::validate_with`].
    pub fn validate(&self, def: &WorkflowDef) -> Result<(), Vec<ValidationError>> {
        self.validate_with(def, &self.action_registry, &self.item_provider_registry)
    }

    /// Like [`FlowEngine::validate`], but returns the full [`ValidationReport`], including
    /// `info` notes for `optional = true` targets that were not found.
    pub fn validate_report(&self, def: &WorkflowDef) -> ValidationReport {
        self.validate_report_with(def, &self.action_registry, &self.item_provider_registry)
    }

    /// Build the merged event-sink slice: engine-wide sinks followed by per-run `extra` sinks.
    fn build_event_sinks(&self, extra: &[Arc<dyn EventSink>]) -> Arc<[Arc<dyn EventSink>]> {
        let mut sinks = self.event_sinks.clone();
        sinks.extend_from_slice(extra);
        Arc::from(sinks)
    }

    /// Core execution path. Validates, acquires a lease, runs the workflow, and tears down.
    /// Does **not** overwrite `state.event_sinks` — callers set it before entering.
    ///
    /// Whatever the outcome, the run's pool places are released once the lease-refresh
    /// thread has stopped; a suspended run also releases its lease, so another engine can
    /// resume it at once.
    fn run_inner(
        &self,
        def: &WorkflowDef,
        state: &mut ExecutionState,
        reopen_ended: bool,
    ) -> crate::engine_error::Result<WorkflowResult> {
        // Every run path (run, run_child, resume) goes through here, so steps always take
        // places in the engine's pools.
        if let Some(config) = &self.pool_config {
            state.pools.set_config(Arc::clone(config));
        }
        // A child already has its root's hold, from `run_child` or `resume_child`.
        crate::pools::hold_gate_place(state);
        let result = self.run_leased(def, state, reopen_ended);
        crate::pools::release_all(state);
        if matches!(&result, Ok(r) if r.suspended.is_some()) {
            if let Ok((token, generation)) = state.lease_fence() {
                match state
                    .persistence
                    .release_lease(&state.workflow_run_id, token, generation)
                {
                    Ok(true) => {}
                    Ok(false) => tracing::warn!(
                        "run {}: suspended, but its lease was no longer this engine's",
                        state.workflow_run_id
                    ),
                    Err(e) => tracing::warn!(
                        "run {}: suspended, but releasing its lease failed: {e}",
                        state.workflow_run_id
                    ),
                }
            }
        }
        result
    }

    /// [`run_inner`](Self::run_inner) up to the join of the lease-refresh thread.
    fn run_leased(
        &self,
        def: &WorkflowDef,
        state: &mut ExecutionState,
        reopen_ended: bool,
    ) -> crate::engine_error::Result<WorkflowResult> {
        // Every run path (run, run_child, resume) goes through here, so gates always poll
        // the engine's resolvers.
        state.gate_resolvers = Arc::clone(&self.gate_resolver_registry);
        if let Err(validation_errors) =
            self.validate_with(def, &state.action_registry, &state.registry)
        {
            let joined = validation_errors
                .iter()
                .map(|e| e.to_string())
                .collect::<Vec<_>>()
                .join("\n");
            return Err(EngineError::Workflow(format!(
                "workflow '{}' failed validation:\n{}",
                def.name, joined
            )));
        }
        crate::traits::script_env_provider::validate_input_env_prefix(
            state.script_env_provider.input_env_prefix(),
        )
        .map_err(|e| EngineError::Workflow(format!("workflow '{}': {e}", def.name)))?;

        // A declared input that should have a value but is missing from the run's inputs
        // (a host that never applied its default, conductor-ai#3449) would reach a script
        // as an empty string. Fail here, naming the variable, env key and step.
        let unresolved = crate::executors::script::check_workflow_script_env(def, &state.inputs);
        if !unresolved.is_empty() {
            let joined = unresolved
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("\n");
            tracing::warn!("workflow '{}': {}", def.name, joined);
            return Err(EngineError::Workflow(format!(
                "workflow '{}': {}",
                def.name, joined
            )));
        }

        let lease_ttl_secs = state.exec_config.lease_ttl_secs;
        let refresh_interval = state.exec_config.lease_refresh_interval;

        // Acquire or re-claim lease (idempotent when token already set by resume()). The
        // refresh thread counts the lease's end from `lease_taken_at`, as the store does.
        let token = state
            .owner_token
            .get_or_insert_with(|| ulid::Ulid::new().to_string())
            .as_str();
        let lease_taken_at = chrono::Utc::now();
        match state.persistence.acquire_lease(
            &state.workflow_run_id,
            token,
            lease_ttl_secs,
            lease_taken_at,
        ) {
            Ok(Some(gen)) => {
                state.lease_generation = Some(gen);
            }
            Ok(None) => return Err(EngineError::AlreadyOwned(state.workflow_run_id.clone())),
            Err(e) => return Err(e),
        }

        // The run is running from here on, fenced by the lease just taken. `resume` reopens
        // a failed or stopped run here, after every fallible setup step, so a resume that
        // errors earlier keeps the run failed or stopped with its cause. Otherwise a run
        // already cancelling carries on and finishes Cancelled at its first step boundary;
        // a run that has ended cannot run again. A run that died at a gate may be
        // `Waiting`: the `Running` write clears that, and a gate still pending sets it
        // again.
        let (token, generation) = state.lease_fence()?;
        // `reopen_ended_run_at` also records the gap since the run ended as a wait, in the
        // same write.
        if reopen_ended
            && state.persistence.reopen_ended_run_at(
                &state.workflow_run_id,
                token,
                generation,
                chrono::Utc::now(),
            )?
        {
            tracing::info!("resume: reopened run '{}'", state.workflow_run_id);
        } else {
            match state.persistence.update_run_status_fenced(
                &state.workflow_run_id,
                token,
                generation,
                WorkflowRunStatus::Running,
                None,
                None,
                chrono::Utc::now(),
            )? {
                RunStatusWrite::Applied
                | RunStatusWrite::Kept {
                    status: WorkflowRunStatus::Cancelling,
                } => {}
                RunStatusWrite::Kept { status } => {
                    return Err(EngineError::Workflow(format!(
                        "run {} is {status} and cannot be run",
                        state.workflow_run_id
                    )));
                }
            }
        }

        // The status write above ends a pool wait the run was suspended on. Close any wait
        // still open, as from a store whose status write doesn't, and an external wait an
        // engine that died left open: the run holds no place yet.
        close_open_waits(state.persistence.as_ref(), &state.workflow_run_id);

        // A run started with a place (a queue item's, handed to the run that starts its
        // phase) takes it over now, before its first step needs the pool.
        crate::pools::adopt_start_place(state);

        let run_id = state.workflow_run_id.clone();

        // Spawn the background refresh thread.
        let refresh_stop = Arc::new(AtomicBool::new(false));
        let refresh_handle = {
            let ctx = RefreshContext {
                persistence: Arc::clone(&state.persistence),
                run_id: run_id.clone(),
                token: state
                    .owner_token
                    .clone()
                    .expect("owner_token was just set by get_or_insert_with"),
                ttl_seconds: lease_ttl_secs,
                refresh_interval,
                retry_interval: LEASE_RETRY_INTERVAL.min(refresh_interval),
                lease_renewed_at: lease_taken_at,
                stop: Arc::clone(&refresh_stop),
                cancellation: state.cancellation.clone(),
                registry: Arc::clone(&state.action_registry),
                exec_info: Arc::clone(&state.current_execution_id),
                places: state.pools.renewer(lease_ttl_secs),
            };
            std::thread::spawn(move || {
                refresh_lease_loop(ctx);
            })
        };
        let refresh_thread = refresh_handle.thread().clone();

        // Register all per-run cancellation state in a single lock so cancel_run()
        // and Drop each see a consistent snapshot.
        {
            let mut runs = self.active_runs.lock().unwrap_or_else(|e| e.into_inner());
            runs.insert(
                run_id.clone(),
                ActiveRunEntry {
                    token: state.cancellation.clone(),
                    persistence: Arc::clone(&state.persistence),
                    registry: Arc::clone(&state.action_registry),
                    exec_info: Arc::clone(&state.current_execution_id),
                    refresh_stop,
                    refresh_thread: Some(refresh_thread),
                    refresh_handle: Some(refresh_handle),
                },
            );
        }

        let result = run_workflow_engine(state, def);

        // Capture LeaseLost BEFORE stopping the refresh thread to avoid a teardown
        // race where the thread sets LeaseLost after the run has already succeeded.
        let lease_lost_during_run = matches!(
            state.cancellation.reason(),
            Some(CancellationReason::LeaseLost)
        );

        // Stop the refresh thread and join it before deregistering.
        let join_handle = {
            let mut runs = self.active_runs.lock().unwrap_or_else(|e| e.into_inner());
            runs.remove(&run_id).and_then(|entry| {
                stop_refresh_thread(&entry.refresh_stop, entry.refresh_thread.as_ref());
                entry.refresh_handle
            })
        };
        // Join outside the lock to avoid blocking cancel_run callers.
        if let Some(h) = join_handle {
            let _ = h.join();
        }

        if lease_lost_during_run {
            return Err(EngineError::Cancelled(CancellationReason::LeaseLost));
        }

        result
    }

    /// Run a workflow definition with a pre-built execution state.
    ///
    /// Validates against the execution state's own registries (action,
    /// item-provider) so the validation check uses the same source of truth
    /// as dispatch-time lookup.  Gate resolvers are validated against the
    /// FlowEngine's registry because `ExecutionState` carries none — gates
    /// are resolved via persistence callbacks, not the executor pipeline.
    ///
    /// Event sinks registered on the engine are injected into the state for
    /// this run; any sinks already set on `state.event_sinks` are replaced.
    pub fn run(
        &self,
        def: &WorkflowDef,
        state: &mut ExecutionState,
    ) -> crate::engine_error::Result<WorkflowResult> {
        state.event_sinks = self.build_event_sinks(&[]);
        self.run_inner(def, state, false)
    }

    /// Run a top-level workflow, constructing `ExecutionState` internally from `input`.
    ///
    /// Acquires the lease inside this call so callers never observe an uninitialized
    /// `lease_generation`. Engine-wide event sinks are merged with `input.event_sinks`
    /// (engine sinks first).
    pub fn run_workflow(
        &self,
        def: &WorkflowDef,
        input: RunInput,
    ) -> crate::engine_error::Result<WorkflowResult> {
        let event_sinks = self.build_event_sinks(&input.event_sinks);
        let mut state = make_fresh_execution_state(
            input.persistence,
            input.action_registry,
            input.item_provider_registry,
            input.script_env_provider,
            input.workflow_run_id,
            input.workflow_name,
            input.run_ctx,
            input.extra_plugin_dirs,
            input.model,
            input.exec_config,
            input.inputs,
            input.parent_run_id,
            input.depth,
            input.target_label,
            input.default_as_identity,
            input.triggered_by_hook,
            input.schema_resolver,
            input.child_runner,
            input.cancellation,
            event_sinks,
        );
        self.run_inner(def, &mut state, false)
    }

    /// Run a child workflow as part of a [`ChildWorkflowRunner`] implementation.
    ///
    /// Inherits `run_ctx`, `extra_plugin_dirs`, `model`, `exec_config`, and event sinks
    /// from `parent_ctx`. Remaining harness-side fields come from `input`. The child's
    /// `parent_run_id` is set to `parent_ctx.workflow_run_id`.
    ///
    /// `inputs` is sourced from `input.inputs_override` when `Some`, otherwise from
    /// `parent_ctx.inputs`.
    ///
    /// Engine-wide event sinks are merged with `parent_ctx.event_sinks` (engine first).
    pub fn run_child(
        &self,
        def: &WorkflowDef,
        input: ChildRunInput,
        parent_ctx: &ChildWorkflowContext,
    ) -> crate::engine_error::Result<WorkflowResult> {
        let event_sinks = self.build_event_sinks(&parent_ctx.event_sinks);
        let inputs = input
            .inputs_override
            .unwrap_or_else(|| parent_ctx.inputs.clone());
        let mut state = make_fresh_execution_state(
            input.persistence,
            input.action_registry,
            input.item_provider_registry,
            input.script_env_provider,
            input.workflow_run_id,
            def.name.clone(),
            Arc::clone(&parent_ctx.run_ctx),
            parent_ctx.extra_plugin_dirs.clone(),
            parent_ctx.model.clone(),
            parent_ctx.exec_config.clone(),
            inputs,
            parent_ctx.workflow_run_id.clone(),
            input.depth,
            input.target_label,
            input.as_identity,
            input.triggered_by_hook,
            input.schema_resolver,
            input.child_runner,
            input.cancellation,
            event_sinks,
        );
        state.pools.set_inherited(parent_ctx.held_pools.clone());
        state.pools.set_never_suspend(parent_ctx.never_suspend);
        state.pools.set_gate_hold(parent_ctx.gate_hold.clone());
        self.run_inner(def, &mut state, false)
    }

    /// Resume a child run as part of a [`ChildWorkflowRunner::resume_child`]
    /// implementation: [`resume`](Self::resume), carrying the pools the parent run tree
    /// holds (`parent_ctx.held_pools`), its never-suspend mode and its share of the root's
    /// gate place (`parent_ctx.gate_hold`) into the child, as
    /// [`run_child`](Self::run_child) does for a new child. A runner that calls `resume`
    /// instead loses that: the child may suspend on a pool its parent holds, and goes on
    /// after a gate without the gate place.
    pub fn resume_child(
        &self,
        def: &WorkflowDef,
        state: &mut ExecutionState,
        parent_ctx: &ChildWorkflowContext,
    ) -> crate::engine_error::Result<WorkflowResult> {
        state.pools.set_inherited(parent_ctx.held_pools.clone());
        state.pools.set_never_suspend(parent_ctx.never_suspend);
        state.pools.set_gate_hold(parent_ctx.gate_hold.clone());
        self.resume(def, state)
    }

    /// Resume a workflow from the post-reset DB state.
    ///
    /// Reads completed steps from persistence, builds the skip set internally, and
    /// runs the workflow, reopening a `Failed` or `Stopped` run once setup has succeeded.
    /// Resuming a stopped run re-runs the stopping step, as resuming a failed one re-runs
    /// the failed step. A run suspended on a pool (`waiting` on `WaitingOn::Resource`)
    /// goes on from its waiting step; resume the root of a run tree, which resumes the
    /// suspended child. `Completed` and `Cancelled` runs are final and are refused. The
    /// `state.resume_ctx` must be `None` on entry — this method owns skip-set construction
    /// so that it reads the *post-reset* DB state.
    pub fn resume(
        &self,
        def: &WorkflowDef,
        state: &mut ExecutionState,
    ) -> crate::engine_error::Result<WorkflowResult> {
        if state.resume_ctx.is_some() {
            return Err(EngineError::Workflow(
                "resume() requires resume_ctx to be None on entry".to_string(),
            ));
        }

        // Completed and cancelled runs are final. Those statuses never change, so reading
        // before the lease is taken is race-free for these two.
        let run = state
            .persistence
            .get_run(&state.workflow_run_id)?
            .ok_or_else(|| {
                EngineError::Workflow(format!("resume: run '{}' not found", state.workflow_run_id))
            })?;
        if !run.status.is_resumable() {
            return Err(EngineError::Workflow(format!(
                "run {} is {}; only a failed or unfinished run can be resumed",
                state.workflow_run_id, run.status
            )));
        }

        // Acquire before any step reads so concurrent resume() calls race exactly once.
        let token = ulid::Ulid::new().to_string();
        let lease_ttl_secs = state.exec_config.lease_ttl_secs;
        match state.persistence.acquire_lease(
            &state.workflow_run_id,
            &token,
            lease_ttl_secs,
            chrono::Utc::now(),
        ) {
            Ok(Some(gen)) => {
                state.owner_token = Some(token);
                state.lease_generation = Some(gen);
            }
            Ok(None) => return Err(EngineError::AlreadyOwned(state.workflow_run_id.clone())),
            Err(e) => return Err(e),
        }
        // A run that waited on a descendant's pool resumes with the place granted to that
        // descendant; if it must suspend before it resumes the descendant, it gives the
        // place back (it never waits while holding a place).
        state
            .pools
            .set_descendant_grant(crate::pools::descendant_grant_from(
                &state.workflow_run_id,
                run.waiting_on.as_ref(),
            ));

        let steps = state
            .persistence
            .get_steps(&state.workflow_run_id)
            .map_err(|e| {
                EngineError::Workflow(format!(
                    "resume: failed to load steps for run '{}': {e}",
                    state.workflow_run_id
                ))
            })?;
        // A paused run goes on: the root's pause request ends here (a person may have taken
        // it back already). A child run resumed on its own leaves its root's request alone,
        // and pauses again at its first boundary while the request stands.
        let unpaused_by = match run.waiting_on.as_ref() {
            Some(WaitingOn::Paused { by, .. }) => {
                if run.parent_workflow_run_id.is_none() {
                    state
                        .persistence
                        .clear_pause_request(&state.workflow_run_id)?;
                }
                Some(by.clone())
            }
            _ => None,
        };
        // The gate this run waited at, read before the run is set to running again. A wait
        // inherited from a child run, or for a pool, is not this run's gate. A run paused at
        // one of its own gates waited at the gate's latest row.
        let paused_gate = match run.waiting_on.as_ref() {
            Some(WaitingOn::Paused { run_id, step, .. }) if *run_id == state.workflow_run_id => {
                paused_gate_row(&steps, step)
            }
            _ => None,
        };
        let waited_gate = match run.waiting_on.as_ref() {
            Some(WaitingOn::Person(w) | WaitingOn::Automatic(w))
                if w.run_id == state.workflow_run_id =>
            {
                w.step_id.as_deref()
            }
            _ => paused_gate.as_deref(),
        };
        let mut ctx = crate::engine::ResumeContext::from_steps_waiting_at(steps, waited_gate);
        ctx.unpaused_by = unpaused_by;
        // A run whose only recorded steps failed still resumes when one of them left an
        // agent run to recover output from (#143), and a run that stopped at a gate
        // resumes so the gate reuses its waiting row (or its rejected one, when it was
        // rejected while no engine ran). A paused run always resumes, so its resume is
        // reported (`RunResumed`, `RunUnpaused`).
        if !ctx.is_empty()
            || ctx.has_prior_failed()
            || ctx.has_waiting()
            || ctx.unpaused_by.is_some()
        {
            state.resume_ctx = Some(ctx);
        }
        state.event_sinks = self.build_event_sinks(&[]);
        self.run_inner(def, state, true)
    }

    /// Cancel a running workflow by run ID.
    ///
    /// Marks the DB run as `Cancelling`, signals the in-memory token so the engine
    /// halts at the next step boundary, and fire-and-forgets `executor.cancel()`
    /// for the step currently in flight. It doesn't set the host's shutdown flag
    /// ([`WorkflowExecConfig::shutdown`]).
    ///
    /// Returns `Err` if the run is not currently active in this engine instance.
    pub fn cancel_run(
        &self,
        run_id: &str,
        reason: CancellationReason,
    ) -> crate::engine_error::Result<()> {
        // Pull all per-run state out in a single lock.
        let entry = {
            let runs = self.active_runs.lock().unwrap_or_else(|e| e.into_inner());
            runs.get(run_id).map(|e| {
                (
                    e.token.clone(),
                    Arc::clone(&e.persistence),
                    Arc::clone(&e.registry),
                    Arc::clone(&e.exec_info),
                    Arc::clone(&e.refresh_stop),
                    e.refresh_thread.clone(),
                )
            })
        };

        let (token, persistence, registry, exec_info, refresh_stop, refresh_thread) = match entry {
            Some(e) => e,
            None => {
                return Err(EngineError::Workflow(format!(
                    "cancel_run: run '{run_id}' is not active in this engine instance"
                )))
            }
        };

        // Mark DB as Cancelling so cross-process engines also observe the signal. A run
        // that has already ended keeps its status.
        match persistence.update_run_status(
            run_id,
            WorkflowRunStatus::Cancelling,
            None,
            None,
            chrono::Utc::now(),
        ) {
            Ok(RunStatusWrite::Applied) => {}
            Ok(RunStatusWrite::Kept { status }) => tracing::debug!(
                "cancel_run: run {run_id} is {status}; its status was not changed to cancelling"
            ),
            Err(e) => {
                tracing::warn!("cancel_run: failed to mark run {run_id} as Cancelling in DB: {e}")
            }
        }

        abort_run(&token, reason, &registry, &exec_info);

        // Stop the refresh thread (does not join — run() teardown handles the join).
        stop_refresh_thread(&refresh_stop, refresh_thread.as_ref());

        Ok(())
    }

    /// Validate `def` against the given registries, plus the engine's gate
    /// resolvers and workflow resolver.
    ///
    /// Pass the same registries you give to [`RunInput`] / [`ChildRunInput`] to
    /// pre-flight exactly what `run_workflow` / `run_child` will check: they run this
    /// same validation before executing. [`FlowEngine::validate`] calls this with the
    /// builder's own registries.
    ///
    /// Collects all errors before returning. `Ok(())` means valid; use
    /// [`FlowEngine::validate_report_with`] to also see informational notes, such as
    /// `optional = true` targets that were not found and will be skipped.
    pub fn validate_with(
        &self,
        def: &WorkflowDef,
        action_registry: &ActionRegistry,
        item_provider_registry: &ItemProviderRegistry,
    ) -> Result<(), Vec<ValidationError>> {
        let report = self.validate_report_with(def, action_registry, item_provider_registry);
        for note in &report.info {
            tracing::info!("workflow '{}': {note}", def.name);
        }
        if report.errors.is_empty() {
            Ok(())
        } else {
            Err(report.errors)
        }
    }

    /// Like [`FlowEngine::validate_with`], but returns the full [`ValidationReport`]:
    /// errors plus `info` notes for `optional = true` calls whose target (a workflow or an
    /// `ActionExecutor`) does not exist and will be skipped. A misspelled hook name shows
    /// up there instead of being skipped silently.
    pub fn validate_report_with(
        &self,
        def: &WorkflowDef,
        action_registry: &ActionRegistry,
        item_provider_registry: &ItemProviderRegistry,
    ) -> ValidationReport {
        let gate_resolver_registry: &GateResolverRegistry = &self.gate_resolver_registry;
        let mut report = ValidationReport::default();

        // Cycle / depth detection — only when a workflow resolver is configured.
        // Without a resolver we cannot traverse sub-workflows, so we degrade gracefully.
        if let Some(resolver) = &self.workflow_resolver {
            let r = Arc::clone(resolver);
            let root_name = def.name.clone();
            // Inject the root def so detect_workflow_cycles can resolve it by name.
            let cycle_loader = |name: &str| -> std::result::Result<WorkflowDef, WorkflowLoadError> {
                if name == root_name.as_str() {
                    Ok(def.clone())
                } else {
                    r.resolve(name)
                        .map(|arc_def| (*arc_def).clone())
                        .map_err(WorkflowLoadError::from)
                }
            };
            if let Err(cycle_msg) = detect_workflow_cycles(&def.name, &cycle_loader) {
                report.errors.push(ValidationError::new(cycle_msg));
            }
        }

        let ctx = ValidateCtx {
            action_registry,
            item_provider_registry,
            gate_resolver_registry,
            workflow_resolver: &self.workflow_resolver,
        };
        let mut visited: HashSet<String> = HashSet::new();
        validate_workflow_sections(&ctx, &def.body, &def.always, &mut report, &mut visited);
        report
    }
}

/// The gate row a run paused at its own gate `step` waited on: the run's latest step row,
/// when it is that gate's. A run paused at the boundary before the gate has a later row of
/// another step, or none, and then the gate starts afresh.
fn paused_gate_row(steps: &[crate::types::WorkflowRunStep], step: &str) -> Option<String> {
    steps
        .iter()
        .max_by(|a, b| (&a.started_at, &a.id).cmp(&(&b.started_at, &b.id)))
        .filter(|row| row.step_name == step && row.gate_type.is_some())
        .map(|row| row.id.clone())
}

struct ValidateCtx<'a> {
    action_registry: &'a ActionRegistry,
    item_provider_registry: &'a ItemProviderRegistry,
    gate_resolver_registry: &'a GateResolverRegistry,
    workflow_resolver: &'a Option<Arc<dyn WorkflowResolver>>,
}

fn validate_workflow_sections(
    ctx: &ValidateCtx<'_>,
    body: &[WorkflowNode],
    always: &[WorkflowNode],
    report: &mut ValidationReport,
    visited: &mut HashSet<String>,
) {
    validate_nodes_impl(ctx, body, report, visited);
    validate_nodes_impl(ctx, always, report, visited);
}

fn validate_nodes_impl(
    ctx: &ValidateCtx<'_>,
    nodes: &[WorkflowNode],
    report: &mut ValidationReport,
    visited: &mut HashSet<String>,
) {
    for node in nodes {
        match node {
            WorkflowNode::Call(n) => {
                let name = n.agent.label();
                if !ctx.action_registry.has_action(name) {
                    report_missing_target(report, CallTarget::Agent, name, n.optional, || {
                        ValidationError::new(format!(
                            "call '{}': no registered ActionExecutor for '{}'",
                            n.agent.step_key(),
                            name
                        ))
                        .with_hint(format!(
                            "register an executor named '{}' or add a fallback executor",
                            name
                        ))
                        .at_step(n.agent.step_key())
                    });
                }
            }
            WorkflowNode::Parallel(n) => {
                for agent_ref in &n.calls {
                    let name = agent_ref.label();
                    if !ctx.action_registry.has_action(name) {
                        report.errors.push(
                            ValidationError::new(format!(
                                "parallel call '{}': no registered ActionExecutor for '{}'",
                                agent_ref.step_key(),
                                name
                            ))
                            .with_hint(format!(
                                "register an executor named '{}' or add a fallback executor",
                                name
                            ))
                            .at_step(agent_ref.step_key()),
                        );
                    }
                }
            }
            WorkflowNode::ForEach(n) => {
                if ctx.item_provider_registry.get(&n.over).is_none() {
                    report.errors.push(
                        ValidationError::new(format!(
                            "foreach '{}': no registered ItemProvider for '{}'",
                            n.name, n.over
                        ))
                        .with_hint(format!(
                            "register a provider with name '{}' via FlowEngineBuilder::item_provider()",
                            n.over
                        ))
                        .at_step(&n.name),
                    );
                }
            }
            WorkflowNode::Gate(n) => {
                // QualityGate is evaluated inline and never goes through a GateResolver.
                if n.gate_type.uses_resolver() {
                    let type_str = n.gate_type.as_str();
                    if !ctx.gate_resolver_registry.has_kind(&n.gate_type) {
                        report.errors.push(
                            ValidationError::new(format!(
                                "gate '{}': no registered GateResolver for type '{}'",
                                n.name, type_str
                            ))
                            .with_hint(format!(
                                "register a resolver with gate_kind() == GateKind::parse(\"{}\") via FlowEngineBuilder::gate_resolver()",
                                type_str
                            ))
                            .at_step(&n.name),
                        );
                    }
                }
            }
            WorkflowNode::CallWorkflow(n) => {
                if !visited.contains(&n.workflow) {
                    visited.insert(n.workflow.clone());
                    if let Some(resolver) = ctx.workflow_resolver {
                        match resolver.resolve(&n.workflow).map(|d| (*d).clone()) {
                            Ok(sub_def) => {
                                let mut sub_report = ValidationReport::default();
                                validate_workflow_sections(
                                    ctx,
                                    &sub_def.body,
                                    &sub_def.always,
                                    &mut sub_report,
                                    visited,
                                );
                                report.info.append(&mut sub_report.info);
                                for sub_err in sub_report.errors {
                                    report.errors.push(ValidationError {
                                        message: format!(
                                            "in sub-workflow '{}': {}",
                                            n.workflow, sub_err.message
                                        ),
                                        hint: sub_err.hint,
                                        // Drawn on the parent's `call workflow` node.
                                        step: Some(n.workflow.clone()),
                                    });
                                }
                            }
                            Err(e) => {
                                // Report every load failure so all missing sub-workflows
                                // surface in one pass, not just the first one.
                                let load_error = || {
                                    ValidationError::new(format!(
                                        "call workflow '{}': sub-workflow could not be loaded: {}",
                                        n.workflow, e
                                    ))
                                    .at_step(&n.workflow)
                                };
                                if matches!(e, EngineError::WorkflowNotFound(_)) {
                                    report_missing_target(
                                        report,
                                        CallTarget::Workflow,
                                        &n.workflow,
                                        n.optional,
                                        load_error,
                                    );
                                } else {
                                    report.errors.push(load_error());
                                }
                            }
                        }
                    }
                }
            }
            _ => {
                if let Some(body) = node.body() {
                    validate_nodes_impl(ctx, body, report, visited);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// FlowEngineBuilder
// ---------------------------------------------------------------------------

/// Builder for constructing a [`FlowEngine`].
///
/// Register action executors with `.action()` / `.action_fallback()`,
/// foreach item sources with `.item_provider()`, gate resolvers with
/// `.gate_resolver()`. Actions and item providers registered here serve
/// [`FlowEngine::validate`] only; runs take their registries, and the script env
/// provider, from [`RunInput`] / [`ChildRunInput`]. Use [`FlowEngine::validate_with`]
/// to pre-flight against those.
pub struct FlowEngineBuilder {
    named: HashMap<String, Box<dyn ActionExecutor>>,
    fallback: Option<Box<dyn ActionExecutor>>,
    item_providers: ItemProviderRegistry,
    gate_resolvers: GateResolverRegistry,
    workflow_resolver: Option<Box<dyn WorkflowResolver>>,
    event_sinks: Vec<Arc<dyn EventSink>>,
    pool_store: Option<Arc<dyn runkon_pool::PoolStore>>,
    agent_pool: Option<crate::types::PoolKey>,
    long_tool_calls: crate::pools::LongToolCalls,
}

impl FlowEngineBuilder {
    pub fn new() -> Self {
        Self {
            named: HashMap::new(),
            fallback: None,
            item_providers: ItemProviderRegistry::new(),
            gate_resolvers: GateResolverRegistry::new(),
            workflow_resolver: None,
            event_sinks: Vec::new(),
            pool_store: None,
            agent_pool: None,
            long_tool_calls: crate::pools::LongToolCalls::Hold,
        }
    }

    /// Give runs a pool store: steps then take and give back pool places at step
    /// boundaries, and a run whose next pool is full suspends (see `docs/resource-pools.md`).
    /// Without one, steps run without places and `resource` keys are ignored. The engine
    /// that runs child workflows (in a [`ChildWorkflowRunner`]) needs the same store.
    pub fn pool_store(mut self, store: Arc<dyn runkon_pool::PoolStore>) -> Self {
        self.pool_store = Some(store);
        self
    }

    /// The pool agent `call` steps and `parallel` blocks take a place in when they declare
    /// no `resource`. Defaults to `agent`; with [`NO_AGENT_POOL`](crate::types::NO_AGENT_POOL)
    /// they take no place. A run overrides it with
    /// [`WorkflowExecConfig::agent_pool`](crate::types::WorkflowExecConfig::agent_pool). Used
    /// only with a [`pool_store`](Self::pool_store).
    pub fn agent_pool(mut self, pool: impl Into<crate::types::PoolKey>) -> Self {
        self.agent_pool = Some(pool.into());
        self
    }

    /// Whether agent `call` steps give their own pool place back while their agent waits
    /// for long tool calls (see `docs/resource-pools.md`). Defaults to
    /// [`LongToolCalls::Hold`](crate::pools::LongToolCalls::Hold). A run overrides it with
    /// [`WorkflowExecConfig::long_tool_calls`](crate::types::WorkflowExecConfig::long_tool_calls).
    /// Used only with a [`pool_store`](Self::pool_store), and only for agent executors that
    /// report their agent's tool calls to the
    /// [`ToolCallReporter`](crate::extensions::ToolCallReporter) in `ActionParams.extensions`.
    pub fn long_tool_calls(mut self, long_tool_calls: crate::pools::LongToolCalls) -> Self {
        self.long_tool_calls = long_tool_calls;
        self
    }

    /// Register a named executor. The executor's `name()` is used as the lookup key.
    #[allow(dead_code)]
    pub fn action(mut self, executor: Box<dyn ActionExecutor>) -> Self {
        self.named.insert(executor.name().to_string(), executor);
        self
    }

    /// Register the fallback (catch-all) executor.
    ///
    /// Returns `Err` if called more than once — only one fallback is allowed.
    pub fn action_fallback(
        mut self,
        executor: Box<dyn ActionExecutor>,
    ) -> Result<Self, EngineError> {
        if self.fallback.is_some() {
            return Err(EngineError::Workflow(
                "action_fallback already set — only one fallback executor is allowed".to_string(),
            ));
        }
        self.fallback = Some(executor);
        Ok(self)
    }

    /// Register an item provider for foreach fan-outs.
    pub fn item_provider<P: ItemProvider + 'static>(mut self, provider: P) -> Self {
        self.item_providers.register(provider);
        self
    }

    /// Register a gate resolver for a specific gate type.
    pub fn gate_resolver<R: GateResolver + 'static>(mut self, resolver: R) -> Self {
        self.gate_resolvers.register(resolver);
        self
    }

    /// Convenience: register a `DirectoryWorkflowResolver` rooted at `path`.
    ///
    /// `FlowEngine::validate()` will read `<path>/<name>.wf` on each `call workflow`
    /// node it encounters. Re-reads on every call so hot-reload is preserved.
    pub fn workflow_dir(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.workflow_resolver = Some(Box::new(DirectoryWorkflowResolver::new(path)));
        self
    }

    /// Like [`workflow_dir`](Self::workflow_dir), but also searches
    /// `<root>/<workflows_subdir>` for each of `fallback_roots`, in order, after `path`, so `FlowEngine::validate()` resolves `call workflow` children
    /// through the same layers as the run. A fallback hit must stay inside its dir.
    pub fn workflow_dir_with_fallbacks(
        mut self,
        path: impl Into<std::path::PathBuf>,
        fallback_roots: &crate::lookup::FallbackRoots,
        workflows_subdir: impl AsRef<std::path::Path>,
    ) -> Self {
        self.workflow_resolver = Some(Box::new(
            DirectoryWorkflowResolver::new(path)
                .with_fallback_roots(fallback_roots, workflows_subdir),
        ));
        self
    }

    /// Set a custom `WorkflowResolver` for sub-workflow validation and cycle detection.
    ///
    /// Overrides any previous `.workflow_dir()` call.
    pub fn workflow_resolver(mut self, resolver: Box<dyn WorkflowResolver>) -> Self {
        self.workflow_resolver = Some(resolver);
        self
    }

    /// Register an event sink. Multiple calls register multiple sinks; events are
    /// emitted to all sinks in registration order.
    pub fn event_sink(mut self, sink: Box<dyn EventSink>) -> Self {
        self.event_sinks.push(Arc::from(sink));
        self
    }

    /// Register multiple event sinks from an existing `Arc<[Arc<dyn EventSink>]>`.
    /// Sinks are appended in slice order after any already registered.
    pub fn with_event_sinks(mut self, sinks: &Arc<[Arc<dyn EventSink>]>) -> Self {
        self.event_sinks.extend(sinks.iter().cloned());
        self
    }

    /// Consume the builder and produce a [`FlowEngine`].
    pub fn build(self) -> Result<FlowEngine, EngineError> {
        Ok(FlowEngine {
            action_registry: ActionRegistry::new(self.named, self.fallback),
            item_provider_registry: self.item_providers,
            gate_resolver_registry: Arc::new(self.gate_resolvers),
            workflow_resolver: self.workflow_resolver.map(Arc::from),
            event_sinks: self.event_sinks,
            pool_config: self.pool_store.map(|store| {
                Arc::new(
                    crate::pools::PoolConfig::new(
                        store,
                        self.agent_pool.unwrap_or_else(|| {
                            crate::types::PoolKey::new(crate::pools::DEFAULT_AGENT_POOL)
                        }),
                    )
                    .with_long_tool_calls(self.long_tool_calls),
                )
            }),
            active_runs: Mutex::new(HashMap::new()),
        })
    }
}

impl Default for FlowEngineBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for FlowEngine {
    fn drop(&mut self) {
        let entries: Vec<ActiveRunEntry> = {
            let mut guard = self.active_runs.lock().unwrap_or_else(|e| e.into_inner());
            guard.drain().map(|(_, e)| e).collect()
        };
        for entry in entries {
            // Stop the refresh thread first so it exits before we cancel the token.
            stop_refresh_thread(&entry.refresh_stop, entry.refresh_thread.as_ref());
            // Dropping refresh_handle detaches the thread; no join in Drop to avoid deadlock.
            abort_run(
                &entry.token,
                CancellationReason::EngineShutdown,
                &entry.registry,
                &entry.exec_info,
            );
        }
    }
}

/// Close the open `pool` and `external` waits of `run_id` at the current time: the run is
/// running again, and holds no place yet. An `external` wait left open is one an engine that
/// died never closed, so its downtime counts as waiting outside. Waits are reporting data, so
/// a failed read or write is logged and never fails the run.
fn close_open_waits(persistence: &dyn WorkflowPersistence, run_id: &str) {
    if !persistence.records_waits() {
        return;
    }
    let waits = match persistence.run_waits(&[run_id.to_string()]) {
        Ok(waits) => waits,
        Err(e) => {
            tracing::warn!("run {run_id}: could not read its waits to close them: {e}");
            return;
        }
    };
    for wait in waits.iter().filter(|w| {
        w.ended_at.is_none()
            && matches!(
                w.kind,
                crate::types::RunWaitKind::Pool | crate::types::RunWaitKind::External
            )
    }) {
        crate::pools::close_wait_logged(persistence, run_id, &wait.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dsl::{
        ApprovalMode, CallWorkflowNode, ForEachNode, GateKind, GateNode, OnChildFail, OnCycle,
        OnTimeout,
    };
    use crate::engine_error::EngineError;
    use crate::test_helpers::{
        call_node, make_def, make_params, make_run_ctx, make_step_info, ForwardSink, VecSink,
    };
    use crate::traits::action_executor::{ActionOutput, ActionParams, StepInfo};
    use crate::traits::gate_resolver::{GateParams, GatePoll};
    use crate::traits::item_provider::{FanOutItem, ProviderInfo};
    use crate::traits::run_context::RunContext;
    use crate::workflow_resolver_memory::InMemoryWorkflowResolver;
    use std::collections::HashMap;

    // --- test executors / providers / resolvers ---

    struct AlphaExecutor;
    impl ActionExecutor for AlphaExecutor {
        fn name(&self) -> &str {
            "alpha"
        }
        fn execute(
            &self,
            _ctx: &dyn RunContext,
            _info: &StepInfo,
            _params: &ActionParams,
        ) -> Result<ActionOutput, EngineError> {
            Ok(ActionOutput {
                markers: vec!["alpha".to_string()],
                ..Default::default()
            })
        }
    }

    struct BetaExecutor;
    impl ActionExecutor for BetaExecutor {
        fn name(&self) -> &str {
            "beta"
        }
        fn execute(
            &self,
            _ctx: &dyn RunContext,
            _info: &StepInfo,
            _params: &ActionParams,
        ) -> Result<ActionOutput, EngineError> {
            Ok(ActionOutput {
                markers: vec!["beta".to_string()],
                ..Default::default()
            })
        }
    }

    struct CountingExecutor {
        name: &'static str,
        count: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl ActionExecutor for CountingExecutor {
        fn name(&self) -> &str {
            self.name
        }
        fn execute(
            &self,
            _: &dyn RunContext,
            _: &StepInfo,
            _: &ActionParams,
        ) -> Result<ActionOutput, EngineError> {
            self.count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(ActionOutput::default())
        }
    }

    fn make_test_run(
        p: &Arc<crate::persistence_memory::InMemoryWorkflowPersistence>,
    ) -> crate::types::WorkflowRun {
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::NewRun;
        p.create_run(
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
    }

    /// Build an `ExecutionState` wired with two `CountingExecutor`s (alpha, beta)
    /// and return the counters alongside the state.
    fn make_counting_state(
        persistence: Arc<crate::persistence_memory::InMemoryWorkflowPersistence>,
        run_id: String,
    ) -> (
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::atomic::AtomicUsize>,
        crate::engine::ExecutionState,
    ) {
        let alpha_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let beta_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut m = HashMap::new();
        m.insert(
            "alpha".to_string(),
            Box::new(CountingExecutor {
                name: "alpha",
                count: Arc::clone(&alpha_count),
            }) as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );
        m.insert(
            "beta".to_string(),
            Box::new(CountingExecutor {
                name: "beta",
                count: Arc::clone(&beta_count),
            }) as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );
        let mut state = make_bare_state("wf");
        state.persistence = persistence;
        state.action_registry = Arc::new(ActionRegistry::new(m, None));
        state.workflow_run_id = run_id;
        (alpha_count, beta_count, state)
    }

    struct TicketsProvider;
    impl crate::traits::item_provider::ItemProvider for TicketsProvider {
        fn name(&self) -> &str {
            "tickets"
        }
        fn items(
            &self,
            _ctx: &dyn RunContext,
            _info: &ProviderInfo,
            _scope: Option<&dyn std::any::Any>,
            _filter: &HashMap<String, String>,
        ) -> Result<Vec<FanOutItem>, EngineError> {
            Ok(vec![])
        }
    }

    struct HumanApprovalResolver;
    impl crate::traits::gate_resolver::GateResolver for HumanApprovalResolver {
        fn gate_kind(&self) -> GateKind {
            GateKind::HumanApproval
        }
        fn poll(
            &self,
            _run_id: &str,
            _params: &GateParams,
            _ctx: &dyn RunContext,
        ) -> Result<GatePoll, EngineError> {
            Ok(GatePoll::Approved(None))
        }
    }

    // --- helpers ---

    fn foreach_node(step: &str, over: &str) -> WorkflowNode {
        WorkflowNode::ForEach(ForEachNode {
            name: step.to_string(),
            over: over.to_string(),
            scope: None,
            filter: HashMap::new(),
            ordered: false,
            on_cycle: OnCycle::Fail,
            max_parallel: 1,
            workflow: "child_wf".to_string(),
            inputs: HashMap::new(),
            on_child_fail: OnChildFail::Halt,
            resource: None,
        })
    }

    fn gate_node(name: &str, gate_type: &str) -> WorkflowNode {
        WorkflowNode::Gate(GateNode {
            name: name.to_string(),
            gate_type: GateKind::parse(gate_type),
            prompt: None,
            min_approvals: 1,
            approval_mode: ApprovalMode::default(),
            timeout_secs: Some(0),
            on_timeout: OnTimeout::Fail,
            on_reject: crate::dsl::OnReject::Fail,
            as_identity: None,
            quality_gate: None,
            options: None,
        })
    }

    // --- existing FlowEngineBuilder tests (now produce FlowEngine) ---

    #[test]
    fn build_with_named_executor() {
        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .build()
            .unwrap();
        let ctx = make_run_ctx();
        let info = make_step_info();
        let output = engine
            .action_registry
            .dispatch("alpha", ctx.as_ref(), &info, &make_params("alpha"))
            .unwrap();
        assert_eq!(output.markers, vec!["alpha"]);
    }

    #[test]
    fn build_with_fallback() {
        let engine = FlowEngineBuilder::new()
            .action_fallback(Box::new(BetaExecutor))
            .unwrap()
            .build()
            .unwrap();
        let ctx = make_run_ctx();
        let info = make_step_info();
        let output = engine
            .action_registry
            .dispatch("anything", ctx.as_ref(), &info, &make_params("anything"))
            .unwrap();
        assert_eq!(output.markers, vec!["beta"]);
    }

    #[test]
    fn named_takes_precedence_over_fallback() {
        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .action_fallback(Box::new(BetaExecutor))
            .unwrap()
            .build()
            .unwrap();
        let ctx = make_run_ctx();
        let info = make_step_info();
        let output = engine
            .action_registry
            .dispatch("alpha", ctx.as_ref(), &info, &make_params("alpha"))
            .unwrap();
        assert_eq!(output.markers, vec!["alpha"]);
    }

    #[test]
    fn second_action_fallback_returns_err() {
        let result = FlowEngineBuilder::new()
            .action_fallback(Box::new(AlphaExecutor))
            .unwrap()
            .action_fallback(Box::new(BetaExecutor));
        assert!(result.is_err(), "second action_fallback should return Err");
    }

    // --- validate_with() ---

    #[test]
    fn validate_with_uses_given_registries_not_builder_ones() {
        let def = make_def("wf", vec![call_node("alpha")]);
        let engine = FlowEngineBuilder::new().build().unwrap();
        assert!(
            engine.validate(&def).is_err(),
            "builder has no 'alpha' executor"
        );

        let registry = ActionRegistry::from_executors(
            [(
                "alpha".to_string(),
                Box::new(AlphaExecutor) as Box<dyn ActionExecutor>,
            )]
            .into_iter()
            .collect::<HashMap<_, _>>(),
            None,
        );
        assert!(
            engine
                .validate_with(&def, &registry, &ItemProviderRegistry::new())
                .is_ok(),
            "validate_with must use the passed action registry"
        );
    }

    #[test]
    fn validate_with_reports_missing_item_provider() {
        let def = make_def("wf", vec![foreach_node("items", "tickets")]);
        let engine = FlowEngineBuilder::new()
            .item_provider(TicketsProvider)
            .build()
            .unwrap();
        assert!(engine.validate(&def).is_ok());

        let errors = engine
            .validate_with(
                &def,
                &ActionRegistry::new(HashMap::new(), None),
                &ItemProviderRegistry::new(),
            )
            .unwrap_err();
        assert!(
            errors.iter().any(|e| e.message.contains("tickets")),
            "error should mention the missing provider; got: {:?}",
            errors
        );
    }

    #[test]
    fn validate_with_uses_engine_gate_resolvers() {
        let def = make_def("wf", vec![gate_node("approval", "human_approval")]);
        let engine = FlowEngineBuilder::new().build().unwrap();

        let errors = engine
            .validate_with(
                &def,
                &ActionRegistry::new(HashMap::new(), None),
                &ItemProviderRegistry::new(),
            )
            .unwrap_err();
        assert!(
            errors.iter().any(|e| e.message.contains("human_approval")),
            "error should mention the missing gate type; got: {:?}",
            errors
        );
    }

    // --- validate() acceptance criteria ---

    // AC1: missing action name produces error
    #[test]
    fn validate_missing_action_name_produces_error() {
        let def = make_def("wf", vec![call_node("missing_agent")]);
        let engine = FlowEngineBuilder::new().build().unwrap();

        let errors = engine.validate(&def).unwrap_err();
        assert!(
            !errors.is_empty(),
            "expected at least one error for missing action"
        );
        assert!(
            errors.iter().any(|e| e.message.contains("missing_agent")),
            "error should name the missing executor; got: {:?}",
            errors
        );
    }

    // AC2: missing item provider produces error
    #[test]
    fn validate_missing_item_provider_produces_error() {
        let def = make_def("wf", vec![foreach_node("items", "tickets")]);
        let engine = FlowEngineBuilder::new().build().unwrap();

        let errors = engine.validate(&def).unwrap_err();
        assert!(
            errors.iter().any(|e| e.message.contains("tickets")),
            "error should mention the missing provider name; got: {:?}",
            errors
        );
    }

    // AC3: missing gate type produces error
    #[test]
    fn validate_missing_gate_type_produces_error() {
        let def = make_def("wf", vec![gate_node("approval", "human_approval")]);
        let engine = FlowEngineBuilder::new().build().unwrap();

        let errors = engine.validate(&def).unwrap_err();
        assert!(
            errors.iter().any(|e| e.message.contains("human_approval")),
            "error should mention the missing gate type; got: {:?}",
            errors
        );
    }

    // AC3b: QualityGate is excluded from resolver checks
    #[test]
    fn validate_quality_gate_does_not_require_resolver() {
        use crate::dsl::{GateNode, OnFailAction, OnTimeout, QualityGateConfig};
        let gate = WorkflowNode::Gate(GateNode {
            name: "qg".to_string(),
            gate_type: GateKind::Quality,
            prompt: None,
            min_approvals: 1,
            approval_mode: ApprovalMode::default(),
            timeout_secs: Some(0),
            on_timeout: OnTimeout::Fail,
            on_reject: crate::dsl::OnReject::Fail,
            as_identity: None,
            quality_gate: Some(QualityGateConfig {
                source: "step1".to_string(),
                threshold: 80,
                on_fail_action: OnFailAction::Fail,
            }),
            options: None,
        });
        // Also need call step1 to be produced, but validate() only checks harness
        // registrations, not semantic step ordering — so just test the gate alone.
        let def = make_def("wf", vec![gate]);
        let engine = FlowEngineBuilder::new().build().unwrap();
        // No gate resolver registered — but QualityGate must not trigger an error.
        let result = engine.validate(&def);
        // QualityGate check should not produce a gate-resolver error.
        // (There may be no errors at all if no actions are referenced.)
        if let Err(errors) = result {
            assert!(
                !errors.iter().any(|e| e.message.contains("quality_gate")),
                "QualityGate should not produce a resolver error; got: {:?}",
                errors
            );
        }
    }

    // AC4: valid workflow with all registrations passes
    #[test]
    fn validate_valid_workflow_passes() {
        let def = make_def(
            "wf",
            vec![
                call_node("alpha"),
                foreach_node("items", "tickets"),
                gate_node("approval", "human_approval"),
            ],
        );
        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .item_provider(TicketsProvider)
            .gate_resolver(HumanApprovalResolver)
            .build()
            .unwrap();

        assert!(
            engine.validate(&def).is_ok(),
            "all registrations present — validation should pass"
        );
    }

    // Open-registry positive case: a custom gate type with a registered resolver passes validation
    #[test]
    fn validate_open_registry_custom_gate_type_accepted() {
        struct SlackReactionResolver;
        impl crate::traits::gate_resolver::GateResolver for SlackReactionResolver {
            fn gate_kind(&self) -> GateKind {
                GateKind::parse("slack_reaction")
            }
            fn poll(
                &self,
                _run_id: &str,
                _params: &GateParams,
                _ctx: &dyn RunContext,
            ) -> Result<GatePoll, EngineError> {
                Ok(GatePoll::Approved(None))
            }
        }

        let def = make_def("wf", vec![gate_node("notify", "slack_reaction")]);
        let engine = FlowEngineBuilder::new()
            .gate_resolver(SlackReactionResolver)
            .build()
            .unwrap();

        assert!(
            engine.validate(&def).is_ok(),
            "registered slack_reaction resolver should satisfy validation"
        );
    }

    // Unregistered type still fails validation
    #[test]
    fn validate_unregistered_gate_type_produces_error() {
        let def = make_def("wf", vec![gate_node("g", "fictional_type")]);
        let engine = FlowEngineBuilder::new().build().unwrap();

        let errors = engine.validate(&def).unwrap_err();
        assert!(
            errors.iter().any(|e| e.message.contains("fictional_type")),
            "error should mention the unregistered gate type; got: {:?}",
            errors
        );
    }

    // AC5: sub-workflow validation errors surface with path prefix
    #[test]
    fn validate_sub_workflow_errors_have_path_prefix() {
        let sub_def = make_def("sub_wf", vec![call_node("missing_in_sub")]);
        let engine = FlowEngineBuilder::new()
            .workflow_resolver(Box::new(InMemoryWorkflowResolver::new([(
                "sub_wf", sub_def,
            )])))
            .build()
            .unwrap();

        let root_def = make_def(
            "root",
            vec![WorkflowNode::CallWorkflow(CallWorkflowNode {
                optional: false,
                workflow: "sub_wf".to_string(),
                inputs: HashMap::new(),
                retries: 0,
                on_fail: None,
                as_identity: None,
                on_child_stop: Default::default(),
                resource: None,
            })],
        );

        let errors = engine.validate(&root_def).unwrap_err();
        assert!(
            errors
                .iter()
                .any(|e| e.message.contains("in sub-workflow") && e.message.contains("sub_wf")),
            "sub-workflow errors should be prefixed with the sub-workflow name; got: {:?}",
            errors
        );
        assert!(
            errors.iter().any(|e| e.message.contains("missing_in_sub")),
            "error should mention the missing executor from the sub-workflow; got: {:?}",
            errors
        );
    }

    // AC6: cycle detection triggers ValidationError
    #[test]
    fn validate_cycle_detection_triggers_error() {
        // A workflow that calls itself creates a cycle.
        let cycle_def = make_def(
            "cycle_wf",
            vec![WorkflowNode::CallWorkflow(CallWorkflowNode {
                optional: false,
                workflow: "cycle_wf".to_string(),
                inputs: HashMap::new(),
                retries: 0,
                on_fail: None,
                as_identity: None,
                on_child_stop: Default::default(),
                resource: None,
            })],
        );
        let engine = FlowEngineBuilder::new()
            .workflow_resolver(Box::new(InMemoryWorkflowResolver::new([(
                "cycle_wf",
                cycle_def.clone(),
            )])))
            .build()
            .unwrap();

        let errors = engine.validate(&cycle_def).unwrap_err();
        assert!(
            errors
                .iter()
                .any(|e| e.message.contains("Circular") || e.message.contains("cycle")),
            "cycle detection should produce an error; got: {:?}",
            errors
        );
    }

    fn call_wf_node(name: &str, optional: bool) -> WorkflowNode {
        WorkflowNode::CallWorkflow(CallWorkflowNode {
            optional,
            workflow: name.to_string(),
            inputs: HashMap::new(),
            retries: 0,
            on_fail: None,
            as_identity: None,
            on_child_stop: Default::default(),
            resource: None,
        })
    }

    #[test]
    fn validate_missing_optional_sub_workflow_is_not_an_error() {
        let engine = FlowEngineBuilder::new()
            .workflow_resolver(Box::new(InMemoryWorkflowResolver::new(
                [] as [(String, WorkflowDef); 0]
            )))
            .build()
            .unwrap();
        let root = make_def("root", vec![call_wf_node("hook", true)]);
        engine.validate(&root).unwrap();
        let report = engine.validate_report(&root);
        assert!(report.is_ok());
        assert_eq!(
            report.info,
            vec!["optional workflow 'hook' not found; the call will be skipped"]
        );

        let required = make_def("root", vec![call_wf_node("hook", false)]);
        assert!(engine.validate(&required).is_err());
    }

    #[test]
    fn validate_missing_optional_agent_is_not_an_error() {
        let engine = FlowEngineBuilder::new().build().unwrap();
        let WorkflowNode::Call(mut c) = call_node("hook") else {
            unreachable!()
        };
        c.optional = true;
        let root = make_def("root", vec![WorkflowNode::Call(c)]);
        engine.validate(&root).unwrap();
        let report = engine.validate_report(&root);
        assert!(report.is_ok());
        assert_eq!(
            report.info,
            vec!["optional agent 'hook' not found; the call will be skipped"]
        );
        assert!(engine
            .validate(&make_def("root", vec![call_node("hook")]))
            .is_err());
    }

    #[test]
    fn both_validators_report_missing_optional_targets_alike() {
        // runkon#228: the DSL validator and the engine validator share one rule for
        // missing call targets, so the same workflow gets the same notes from both.
        use crate::dsl::validation::ValidationContext;
        use crate::dsl::{validate_workflow_semantics, WorkflowLoadError};
        use crate::traits::item_provider::ItemProviderRegistry;

        let WorkflowNode::Call(mut agent) = call_node("agent-hook") else {
            unreachable!()
        };
        agent.optional = true;
        let def = make_def(
            "root",
            vec![WorkflowNode::Call(agent), call_wf_node("wf-hook", true)],
        );

        let engine = FlowEngineBuilder::new()
            .workflow_resolver(Box::new(InMemoryWorkflowResolver::new(
                [] as [(String, WorkflowDef); 0]
            )))
            .build()
            .unwrap();
        let engine_report = engine.validate_report(&def);

        let registry = ItemProviderRegistry::new();
        let agent_exists = |_: &str| -> Result<bool, String> { Ok(false) };
        let ctx = ValidationContext {
            registry: &registry,
            valid_targets: &[],
            agent_exists: Some(&agent_exists),
        };
        let loader = |name: &str| -> Result<WorkflowDef, WorkflowLoadError> {
            Err(WorkflowLoadError::NotFound(format!(
                "workflow '{name}' not found"
            )))
        };
        let dsl_report = validate_workflow_semantics(&def, &loader, &ctx);

        let expected = vec![
            "optional agent 'agent-hook' not found; the call will be skipped".to_string(),
            "optional workflow 'wf-hook' not found; the call will be skipped".to_string(),
        ];
        assert!(engine_report.is_ok(), "{:?}", engine_report.errors);
        assert!(dsl_report.is_ok(), "{:?}", dsl_report.errors);
        assert_eq!(engine_report.info, expected);
        assert_eq!(dsl_report.info, expected);

        // The same targets, required: both validators report an error and no note.
        let required = make_def(
            "root",
            vec![call_node("agent-hook"), call_wf_node("wf-hook", false)],
        );
        let engine_report = engine.validate_report(&required);
        let dsl_report = validate_workflow_semantics(&required, &loader, &ctx);
        assert!(engine_report.info.is_empty() && dsl_report.info.is_empty());
        assert!(engine_report
            .errors
            .iter()
            .any(|e| e.message.contains("wf-hook")));
        assert!(dsl_report
            .errors
            .iter()
            .any(|e| e.message.contains("wf-hook")));
    }

    #[test]
    fn validate_present_optional_sub_workflow_is_validated() {
        let child = make_def("child", vec![call_node("missing_in_child")]);
        let engine = FlowEngineBuilder::new()
            .workflow_resolver(Box::new(InMemoryWorkflowResolver::new([("child", child)])))
            .build()
            .unwrap();
        let root = make_def("root", vec![call_wf_node("child", true)]);
        let errors = engine.validate(&root).unwrap_err();
        assert!(
            errors
                .iter()
                .any(|e| e.message.contains("in sub-workflow 'child'")),
            "got: {errors:?}"
        );
    }

    #[test]
    fn validate_report_present_optional_sub_workflow_has_no_info() {
        let child = make_def("child", vec![]);
        let engine = FlowEngineBuilder::new()
            .workflow_resolver(Box::new(InMemoryWorkflowResolver::new([("child", child)])))
            .build()
            .unwrap();
        let root = make_def("root", vec![call_wf_node("child", true)]);
        let report = engine.validate_report(&root);
        assert!(report.is_ok(), "{:?}", report.errors);
        assert!(report.info.is_empty(), "{:?}", report.info);
    }

    #[test]
    fn validate_present_optional_sub_workflow_cycle_is_reported() {
        let child = make_def("child", vec![call_wf_node("root", false)]);
        let root = make_def("root", vec![call_wf_node("child", true)]);
        let engine = FlowEngineBuilder::new()
            .workflow_resolver(Box::new(InMemoryWorkflowResolver::new([
                ("child", child),
                ("root", root.clone()),
            ])))
            .build()
            .unwrap();
        let errors = engine.validate(&root).unwrap_err();
        assert!(
            errors.iter().any(|e| e.message.contains("Circular")),
            "got: {errors:?}"
        );
    }

    // AC-new-1: WorkflowNotFound error when resolver misses a sub-workflow
    #[test]
    fn resolver_returns_not_found_error_for_missing_sub_workflow() {
        let engine = FlowEngineBuilder::new()
            .workflow_resolver(Box::new(InMemoryWorkflowResolver::new(
                [] as [(String, WorkflowDef); 0]
            )))
            .build()
            .unwrap();

        let root_def = make_def(
            "root",
            vec![WorkflowNode::CallWorkflow(CallWorkflowNode {
                optional: false,
                workflow: "missing_sub".to_string(),
                inputs: HashMap::new(),
                retries: 0,
                on_fail: None,
                as_identity: None,
                on_child_stop: Default::default(),
                resource: None,
            })],
        );

        let errors = engine.validate(&root_def).unwrap_err();
        assert!(
            errors.iter().any(|e| e.message.contains("missing_sub")),
            "error should mention the missing sub-workflow name; got: {:?}",
            errors
        );
    }

    // AC-new-2: InMemoryWorkflowResolver alone (no filesystem) is sufficient
    #[test]
    fn inmemory_resolver_sufficient_for_full_validation() {
        let sub_def = make_def("sub_wf", vec![call_node("alpha")]);
        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .workflow_resolver(Box::new(InMemoryWorkflowResolver::new([(
                "sub_wf", sub_def,
            )])))
            .build()
            .unwrap();

        let root_def = make_def(
            "root",
            vec![WorkflowNode::CallWorkflow(CallWorkflowNode {
                optional: false,
                workflow: "sub_wf".to_string(),
                inputs: HashMap::new(),
                retries: 0,
                on_fail: None,
                as_identity: None,
                on_child_stop: Default::default(),
                resource: None,
            })],
        );

        assert!(
            engine.validate(&root_def).is_ok(),
            "InMemoryWorkflowResolver alone should be sufficient for full validation"
        );
    }

    // Builds a minimal ExecutionState with empty registries for run() tests.
    fn make_bare_state(wf_name: &str) -> crate::engine::ExecutionState {
        use crate::persistence_memory::InMemoryWorkflowPersistence;

        let persistence = InMemoryWorkflowPersistence::new();
        persistence.seed_run("test-run");
        let mut state = crate::test_helpers::make_test_execution_state(
            Arc::new(persistence),
            "test-run".to_string(),
        );
        state.workflow_name = wf_name.to_string();
        state.lease_generation = None;
        state
    }

    // AC7a: run() validates against state action registry, not engine registry
    // Engine has "alpha" but ExecutionState doesn't — run() must reject.
    #[test]
    fn run_validates_against_state_registries_not_engine() {
        let def = make_def("wf", vec![call_node("alpha")]);
        // Engine has "alpha" registered — validate() on the engine itself would pass.
        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .build()
            .unwrap();
        assert!(
            engine.validate(&def).is_ok(),
            "engine validate() should pass"
        );

        // But ExecutionState has no actions — run() must catch the divergence.
        let mut state = make_bare_state("wf");

        let result = engine.run(&def, &mut state);
        assert!(
            result.is_err(),
            "run() must reject when state action registry lacks 'alpha'"
        );
        assert_eq!(state.position, 0, "no side effects on rejection");
    }

    // AC7b: run() validates against state item-provider registry, not engine registry
    // Engine has "tickets" provider but ExecutionState doesn't — run() must reject.
    #[test]
    fn run_validates_item_provider_against_state_registry_not_engine() {
        let def = make_def("wf", vec![foreach_node("items", "tickets")]);
        // Engine has "tickets" registered — validate() on the engine itself would pass.
        let engine = FlowEngineBuilder::new()
            .item_provider(TicketsProvider)
            .build()
            .unwrap();
        assert!(
            engine.validate(&def).is_ok(),
            "engine validate() should pass for tickets provider"
        );

        // ExecutionState has no item providers — run() must catch the divergence.
        let mut state = make_bare_state("wf");

        let result = engine.run(&def, &mut state);
        assert!(
            result.is_err(),
            "run() must reject when state item-provider registry lacks 'tickets'"
        );
        assert_eq!(state.position, 0, "no side effects on rejection");
    }

    // AC7: run() rejects invalid workflows before any side effects
    #[test]
    fn run_rejects_invalid_workflow_before_side_effects() {
        let def = make_def("wf", vec![call_node("unregistered_agent")]);
        let engine = FlowEngineBuilder::new().build().unwrap();

        let mut state = make_bare_state("wf");

        let result = engine.run(&def, &mut state);
        assert!(result.is_err(), "run() must reject an invalid workflow");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("validation"),
            "error should mention validation; got: {err}"
        );
        assert_eq!(
            state.position, 0,
            "no side effects: position must be unchanged when validation fails"
        );
        assert!(
            state.step_results.is_empty(),
            "no side effects: step_results must be empty when validation fails"
        );
    }

    // ---------------------------------------------------------------------------
    // EventSink tests
    // ---------------------------------------------------------------------------

    use crate::events::{EngineEvent, EngineEventData, EventSink};
    use crate::persistence_memory::InMemoryWorkflowPersistence;

    /// A sink that always panics — used to test panic isolation.
    struct PanicSink;

    impl EventSink for PanicSink {
        fn emit(&self, _event: &EngineEventData) {
            panic!("intentional sink panic");
        }
    }

    /// Build a simple 1-step workflow that uses the NoopAlpha executor.
    fn make_single_step_def() -> WorkflowDef {
        make_def("wf", vec![call_node("alpha")])
    }

    /// Build an ExecutionState with a fresh InMemoryWorkflowPersistence.
    fn make_state_with_persistence(wf_name: &str) -> crate::engine::ExecutionState {
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::NewRun;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        // Create a run record so update_run_status doesn't fail; use the returned ID.
        let run = persistence
            .create_run(
                NewRun {
                    workflow_name: wf_name.to_string(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".to_string(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();

        let mut state = make_bare_state(wf_name);
        state.persistence = persistence;
        state.action_registry = Arc::new(ActionRegistry::new(
            {
                let mut m = HashMap::new();
                m.insert(
                    "alpha".to_string(),
                    Box::new(AlphaExecutor)
                        as Box<dyn crate::traits::action_executor::ActionExecutor>,
                );
                m
            },
            None,
        ));
        state.workflow_run_id = run.id;
        state
    }

    // Test: two sinks both receive all events in registration order
    #[test]
    fn event_sinks_multi_sink_ordering() {
        let sink_a = VecSink::new();
        let sink_b = VecSink::new();

        let sink_a_clone = Arc::clone(&sink_a);
        let sink_b_clone = Arc::clone(&sink_b);

        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .event_sink(Box::new(ForwardSink(sink_a_clone)))
            .event_sink(Box::new(ForwardSink(sink_b_clone)))
            .build()
            .unwrap();

        let def = make_single_step_def();
        let mut state = make_state_with_persistence("wf");
        let result = engine.run(&def, &mut state);
        assert!(result.is_ok(), "run should succeed: {:?}", result);

        let events_a = sink_a.collected();
        let events_b = sink_b.collected();
        assert!(!events_a.is_empty(), "sink_a should have received events");
        assert_eq!(
            events_a.len(),
            events_b.len(),
            "both sinks should receive the same number of events"
        );
        // Verify at least RunStarted and RunCompleted were received
        let has_run_started = events_a
            .iter()
            .any(|e| matches!(e.event, EngineEvent::RunStarted { .. }));
        let has_run_completed = events_a
            .iter()
            .any(|e| matches!(e.event, EngineEvent::RunCompleted { .. }));
        assert!(has_run_started, "should have RunStarted event");
        assert!(has_run_completed, "should have RunCompleted event");
    }

    // Test: with_event_sinks appends pre-built sinks and they all receive events
    #[test]
    fn with_event_sinks_accumulates_sinks() {
        let sink_a = VecSink::new();
        let sink_b = VecSink::new();

        let pre_built: Arc<[Arc<dyn EventSink>]> = Arc::from(vec![
            Arc::clone(&sink_a) as Arc<dyn EventSink>,
            Arc::clone(&sink_b) as Arc<dyn EventSink>,
        ]);

        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .with_event_sinks(&pre_built)
            .build()
            .unwrap();

        let def = make_single_step_def();
        let mut state = make_state_with_persistence("wf");
        let result = engine.run(&def, &mut state);
        assert!(result.is_ok(), "run should succeed: {:?}", result);

        let events_a = sink_a.collected();
        let events_b = sink_b.collected();
        assert!(
            !events_a.is_empty(),
            "sink_a registered via with_event_sinks should receive events"
        );
        assert_eq!(
            events_a.len(),
            events_b.len(),
            "both sinks should receive the same number of events"
        );
        assert!(
            events_a
                .iter()
                .any(|e| matches!(e.event, EngineEvent::RunStarted { .. })),
            "should have RunStarted event"
        );
    }

    // Test: mixing event_sink() and with_event_sinks() accumulates all sinks
    #[test]
    fn event_sink_and_with_event_sinks_both_accumulate() {
        let sink_a = VecSink::new();
        let sink_b = VecSink::new();
        let sink_c = VecSink::new();

        let pre_built: Arc<[Arc<dyn EventSink>]> = Arc::from(vec![
            Arc::clone(&sink_b) as Arc<dyn EventSink>,
            Arc::clone(&sink_c) as Arc<dyn EventSink>,
        ]);

        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .event_sink(Box::new(ForwardSink(Arc::clone(&sink_a))))
            .with_event_sinks(&pre_built)
            .with_event_sinks(&pre_built) // second call appends, not replaces
            .build()
            .unwrap();

        let def = make_single_step_def();
        let mut state = make_state_with_persistence("wf");
        engine.run(&def, &mut state).unwrap();

        // sink_a (via event_sink) and sink_b/sink_c (via with_event_sinks) all fire
        assert!(
            !sink_a.collected().is_empty(),
            "event_sink sink should receive events"
        );
        assert_eq!(
            sink_b.collected().len(),
            sink_a.collected().len() * 2,
            "sink_b registered twice via with_event_sinks should receive 2x events"
        );
        assert_eq!(
            sink_b.collected().len(),
            sink_c.collected().len(),
            "both with_event_sinks sinks should receive the same count"
        );
    }

    // Test: panicking sink doesn't abort the run; the non-panicking sink still receives events
    #[test]
    fn event_sinks_panic_safety() {
        let good_sink = VecSink::new();
        let good_sink_clone = Arc::clone(&good_sink);

        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .event_sink(Box::new(PanicSink))
            .event_sink(Box::new(ForwardSink(good_sink_clone)))
            .build()
            .unwrap();

        let def = make_single_step_def();
        let mut state = make_state_with_persistence("wf");
        let result = engine.run(&def, &mut state);
        assert!(result.is_ok(), "run should succeed despite panicking sink");

        let events = good_sink.collected();
        assert!(
            !events.is_empty(),
            "good sink should still receive events after panicking sink"
        );
    }

    // Test: integration sequence — RunStarted → StepStarted → StepCompleted → MetricsUpdated → RunCompleted
    #[test]
    fn event_sink_integration_sequence() {
        let sink = VecSink::new();
        let sink_clone = Arc::clone(&sink);

        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .event_sink(Box::new(ForwardSink(sink_clone)))
            .build()
            .unwrap();

        let def = make_single_step_def();
        let mut state = make_state_with_persistence("wf");
        let result = engine.run(&def, &mut state);
        assert!(result.is_ok(), "run should succeed: {:?}", result);

        let events = sink.collected();
        let kinds: Vec<&str> = events
            .iter()
            .map(|e| match &e.event {
                EngineEvent::RunStarted { .. } => "RunStarted",
                EngineEvent::RunCompleted { .. } => "RunCompleted",
                EngineEvent::RunResumed { .. } => "RunResumed",
                EngineEvent::RunCancelled { .. } => "RunCancelled",
                EngineEvent::RunStopped { .. } => "RunStopped",
                EngineEvent::RunSuspended { .. } => "RunSuspended",
                EngineEvent::RunPaused { .. } => "RunPaused",
                EngineEvent::RunUnpaused { .. } => "RunUnpaused",
                EngineEvent::StepStarted { .. } => "StepStarted",
                EngineEvent::StepCompleted { .. } => "StepCompleted",
                EngineEvent::StepRetrying { .. } => "StepRetrying",
                EngineEvent::StepProgress { .. } => "StepProgress",
                EngineEvent::GateWaiting { .. } => "GateWaiting",
                EngineEvent::GateResolved { .. } => "GateResolved",
                EngineEvent::FanOutItemsCollected { .. } => "FanOutItemsCollected",
                EngineEvent::FanOutItemStarted { .. } => "FanOutItemStarted",
                EngineEvent::FanOutItemCompleted { .. } => "FanOutItemCompleted",
                EngineEvent::MetricsUpdated { .. } => "MetricsUpdated",
                EngineEvent::Panicked { .. } => "Panicked",
            })
            .collect();

        assert_eq!(kinds[0], "RunStarted", "first event should be RunStarted");
        assert!(
            kinds.contains(&"StepStarted"),
            "should have StepStarted; got: {:?}",
            kinds
        );
        assert!(
            kinds.contains(&"StepCompleted"),
            "should have StepCompleted; got: {:?}",
            kinds
        );
        assert!(
            kinds.contains(&"MetricsUpdated"),
            "should have MetricsUpdated; got: {:?}",
            kinds
        );
        let last = kinds.last().unwrap();
        assert_eq!(*last, "RunCompleted", "last event should be RunCompleted");
    }

    // ---------------------------------------------------------------------------
    // Cancellation integration tests (Task 16)
    // ---------------------------------------------------------------------------

    /// Executor that always fails — used to trigger fail_fast in parallel tests.
    struct FailingExecutor;
    impl ActionExecutor for FailingExecutor {
        fn name(&self) -> &str {
            "failing"
        }
        fn execute(
            &self,
            _ctx: &dyn RunContext,
            _info: &StepInfo,
            _params: &ActionParams,
        ) -> Result<ActionOutput, EngineError> {
            Err(EngineError::Workflow("intentional failure".to_string()))
        }
    }

    // AC: cancel_run marks run as Cancelling in DB and signals the token.
    #[test]
    fn cancel_run_marks_cancelling_in_db() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::status::WorkflowRunStatus;
        use crate::traits::persistence::prelude::*;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);
        assert_eq!(
            persistence
                .update_run_status(
                    &run.id,
                    WorkflowRunStatus::Running,
                    None,
                    None,
                    chrono::Utc::now()
                )
                .unwrap(),
            crate::traits::persistence::RunStatusWrite::Applied
        );

        let engine = FlowEngineBuilder::new().build().unwrap();

        // Register a dummy active run entry so cancel_run finds it.
        {
            let mut runs = engine.active_runs.lock().unwrap_or_else(|e| e.into_inner());
            runs.insert(
                run.id.clone(),
                ActiveRunEntry {
                    token: crate::cancellation::CancellationToken::new(),
                    persistence: Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>,
                    registry: Arc::new(ActionRegistry::new(HashMap::new(), None)),
                    exec_info: Arc::new(Mutex::new(None)),
                    refresh_stop: Arc::new(AtomicBool::new(false)),
                    refresh_thread: None,
                    refresh_handle: None,
                },
            );
        }

        engine
            .cancel_run(&run.id, CancellationReason::UserRequested(None))
            .unwrap();

        let updated = persistence.get_run(&run.id).unwrap().unwrap();
        assert_eq!(
            updated.status,
            WorkflowRunStatus::Cancelling,
            "DB status should be Cancelling after cancel_run"
        );
    }

    // AC: cancel_run returns Err when run is not active in this engine instance.
    #[test]
    fn cancel_run_returns_err_for_unknown_run() {
        let engine = FlowEngineBuilder::new().build().unwrap();
        let result = engine.cancel_run("nonexistent-run", CancellationReason::UserRequested(None));
        assert!(result.is_err(), "cancel_run on unknown run must return Err");
    }

    // AC: token cancelled before run() starts causes the run to not succeed.
    #[test]
    fn pre_cancelled_token_causes_immediate_failure() {
        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .build()
            .unwrap();
        let def = make_def("wf", vec![call_node("alpha")]);
        let mut state = make_state_with_persistence("wf");

        // Cancel the token before run() starts.
        state
            .cancellation
            .cancel(CancellationReason::UserRequested(None));

        // The engine handles cancellation internally, returning Ok(WorkflowResult{ all_succeeded: false }).
        let result = engine.run(&def, &mut state);
        let did_not_succeed = match result {
            Ok(wr) => !wr.all_succeeded,
            Err(_) => true,
        };
        assert!(
            did_not_succeed,
            "run with pre-cancelled token should not succeed"
        );
    }

    // AC: fail_fast on a parallel block stops remaining branches after first failure.
    #[test]
    fn parallel_fail_fast_skips_remaining_branches() {
        use crate::dsl::{ParallelNode, WorkflowNode};
        use crate::persistence_memory::InMemoryWorkflowPersistence;

        // Build engine with both alpha and failing executors.
        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .action(Box::new(FailingExecutor))
            .build()
            .unwrap();

        let parallel = WorkflowNode::Parallel(ParallelNode {
            fail_fast: true,
            min_success: None,
            calls: vec![
                crate::dsl::AgentRef::Name("failing".to_string()),
                crate::dsl::AgentRef::Name("alpha".to_string()),
                crate::dsl::AgentRef::Name("alpha".to_string()),
            ],
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries: HashMap::new(),
            call_require_output: Default::default(),
            resource: None,
        });

        let def = make_def("wf", vec![parallel]);

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);
        let persistence: Arc<dyn crate::traits::persistence::WorkflowPersistence> = persistence;

        // Build a state with both executors in the registry.
        let mut m = HashMap::new();
        m.insert(
            "alpha".to_string(),
            Box::new(AlphaExecutor) as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );
        m.insert(
            "failing".to_string(),
            Box::new(FailingExecutor) as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );
        let mut state = make_bare_state("wf");
        state.persistence = Arc::clone(&persistence);
        state.action_registry = Arc::new(ActionRegistry::new(m, None));
        state.workflow_run_id = run.id.clone();

        engine.run(&def, &mut state).ok(); // may fail due to min_success

        // With true parallel execution all branches are spawned simultaneously. The scope
        // token is cancelled as soon as the first failure result is processed; branches
        // that haven't dispatched yet will see the cancellation and return early. At minimum
        // the explicitly-failing branch must be recorded as Failed.
        let steps = persistence.get_steps(&run.id).unwrap();
        let failed = steps
            .iter()
            .filter(|s| s.status == crate::status::WorkflowStepStatus::Failed)
            .count();
        assert!(
            failed >= 1,
            "at least the first (failing) branch should be Failed; got steps: {:?}",
            steps
        );
    }

    // AC: step-level timeout marks step TimedOut when DSL timeout fires.
    #[test]
    fn step_timeout_marks_timed_out() {
        use crate::dsl::{CallNode, WorkflowNode};
        use crate::persistence_memory::InMemoryWorkflowPersistence;

        // Executor that sleeps longer than the DSL timeout.
        struct SlowExecutor;
        impl ActionExecutor for SlowExecutor {
            fn name(&self) -> &str {
                "slow"
            }
            fn execute(
                &self,
                _ctx: &dyn RunContext,
                _info: &StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                std::thread::sleep(std::time::Duration::from_millis(100));
                Ok(ActionOutput::default())
            }
        }

        let engine = FlowEngineBuilder::new()
            .action(Box::new(SlowExecutor))
            .build()
            .unwrap();

        let timed_out_call = WorkflowNode::Call(CallNode {
            optional: false,
            agent: crate::dsl::AgentRef::Name("slow".to_string()),
            retries: 0,
            on_fail: None,
            output: None,
            with: vec![],
            as_identity: None,
            plugin_dirs: vec![],
            timeout: Some("10ms".to_string()),
            max_turns: None,
            require_output: None,
            resource: None,
        });

        let def = make_def("wf", vec![timed_out_call]);

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);
        let persistence: Arc<dyn crate::traits::persistence::WorkflowPersistence> = persistence;

        let mut m = HashMap::new();
        m.insert(
            "slow".to_string(),
            Box::new(SlowExecutor) as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );
        let mut state = make_bare_state("wf");
        state.persistence = Arc::clone(&persistence);
        state.action_registry = Arc::new(ActionRegistry::new(m, None));
        state.workflow_run_id = run.id.clone();

        engine.run(&def, &mut state).ok();

        let steps = persistence.get_steps(&run.id).unwrap();
        let timed_out = steps
            .iter()
            .any(|s| s.status == crate::status::WorkflowStepStatus::TimedOut);
        assert!(
            timed_out,
            "step should be marked TimedOut; got: {:?}",
            steps
        );
    }

    // ---------------------------------------------------------------------------
    // FlowEngine::resume() tests
    // ---------------------------------------------------------------------------

    // AC: resume() reads completed steps from DB and skips them; pending steps run.
    #[test]
    fn resume_skips_completed_steps() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::status::WorkflowStepStatus;
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::{NewStep, StepUpdate};
        use std::sync::atomic::Ordering;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);

        // Pre-seed alpha as a completed step so resume() will skip it.
        let step_id = persistence
            .insert_step(
                NewStep {
                    generation: 0,
                    workflow_run_id: run.id.clone(),
                    step_name: "alpha".to_string(),
                    role: "actor".to_string(),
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
        persistence
            .update_step(
                &step_id,
                StepUpdate {
                    generation: 0,
                    status: WorkflowStepStatus::Completed,
                    child_run_id: None,
                    result_text: None,
                    context_out: None,
                    markers_out: None,
                    retry_count: None,
                    structured_output: None,
                    step_error: None,
                    output_file: None,
                    failure_cause: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();

        let (alpha_count, beta_count, mut state) =
            make_counting_state(Arc::clone(&persistence), run.id);

        let engine = FlowEngineBuilder::new().build().unwrap();
        let def = make_def("wf", vec![call_node("alpha"), call_node("beta")]);
        engine.resume(&def, &mut state).unwrap();

        assert_eq!(
            alpha_count.load(Ordering::SeqCst),
            0,
            "alpha was pre-completed and should be skipped"
        );
        assert_eq!(
            beta_count.load(Ordering::SeqCst),
            1,
            "beta should execute once"
        );
    }

    /// Emits `blocking` only when `emit_marker` is set; counts runs.
    struct MarkerExecutor {
        name: &'static str,
        count: Arc<std::sync::atomic::AtomicUsize>,
        emit_marker: bool,
    }
    impl crate::traits::action_executor::ActionExecutor for MarkerExecutor {
        fn name(&self) -> &str {
            self.name
        }
        fn execute(
            &self,
            _: &dyn RunContext,
            _: &StepInfo,
            _: &ActionParams,
        ) -> Result<ActionOutput, EngineError> {
            self.count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(ActionOutput {
                markers: if self.emit_marker {
                    vec!["blocking".to_string()]
                } else {
                    vec![]
                },
                ..Default::default()
            })
        }
    }

    fn seed_step(
        persistence: &crate::persistence_memory::InMemoryWorkflowPersistence,
        run_id: &str,
        name: &str,
        position: i64,
        status: crate::status::WorkflowStepStatus,
        markers: &str,
    ) {
        seed_step_at(
            persistence,
            run_id,
            name,
            position,
            0,
            status,
            markers,
            None,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn seed_step_at(
        persistence: &crate::persistence_memory::InMemoryWorkflowPersistence,
        run_id: &str,
        name: &str,
        position: i64,
        iteration: i64,
        status: crate::status::WorkflowStepStatus,
        markers: &str,
        child_run_id: Option<String>,
    ) {
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::{NewStep, StepUpdate};
        let step_id = persistence
            .insert_step(
                NewStep {
                    generation: 0,
                    workflow_run_id: run_id.to_string(),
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
        persistence
            .update_step(
                &step_id,
                StepUpdate {
                    generation: 0,
                    status,
                    child_run_id,
                    result_text: None,
                    context_out: None,
                    markers_out: Some(markers.to_string()),
                    retry_count: None,
                    structured_output: None,
                    step_error: None,
                    output_file: None,
                    failure_cause: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
    }

    /// Resume `call alpha; call beta; call alpha; if alpha.blocking { call gamma }` with
    /// `seed` rows. Returns (alpha runs, gamma runs, final alpha markers).
    fn resume_alpha_twice(
        emit_marker: bool,
        seed: impl FnOnce(&crate::persistence_memory::InMemoryWorkflowPersistence, &str),
    ) -> (usize, usize, Vec<String>) {
        use crate::dsl::{Condition, IfNode};
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);
        seed(&persistence, &run.id);

        let alpha_count = Arc::new(AtomicUsize::new(0));
        let gamma_count = Arc::new(AtomicUsize::new(0));
        let beta_count = Arc::new(AtomicUsize::new(0));
        let mut m = HashMap::new();
        for (name, count, emit) in [
            ("alpha", &alpha_count, emit_marker),
            ("beta", &beta_count, false),
            ("gamma", &gamma_count, false),
        ] {
            m.insert(
                name.to_string(),
                Box::new(MarkerExecutor {
                    name,
                    count: Arc::clone(count),
                    emit_marker: emit,
                }) as Box<dyn crate::traits::action_executor::ActionExecutor>,
            );
        }
        let mut state = make_bare_state("wf");
        state.persistence = persistence;
        state.action_registry = Arc::new(ActionRegistry::new(m, None));
        state.workflow_run_id = run.id;

        let def = make_def(
            "wf",
            vec![
                call_node("alpha"),
                call_node("beta"),
                call_node("alpha"),
                WorkflowNode::If(IfNode {
                    condition: Condition::StepMarker {
                        step: "alpha".to_string(),
                        marker: "blocking".to_string(),
                    },
                    body: vec![call_node("gamma")],
                }),
            ],
        );
        FlowEngineBuilder::new()
            .build()
            .unwrap()
            .resume(&def, &mut state)
            .unwrap();
        let markers = state
            .step_results
            .get("alpha")
            .map(|r| r.markers.clone())
            .unwrap_or_default();
        (
            alpha_count.load(Ordering::SeqCst),
            gamma_count.load(Ordering::SeqCst),
            markers,
        )
    }

    // Regression (#108): interrupted between two same-named steps, the second runs
    // and conditions see its markers, not the first run's.
    #[test]
    fn resume_runs_second_occurrence_of_repeated_step() {
        use crate::status::WorkflowStepStatus::Completed;
        let seed = |p: &crate::persistence_memory::InMemoryWorkflowPersistence, id: &str| {
            seed_step(p, id, "alpha", 0, Completed, r#"["blocking"]"#);
            seed_step(p, id, "beta", 1, Completed, "[]");
        };
        let (alpha, gamma, markers) = resume_alpha_twice(false, seed);
        assert_eq!(alpha, 1, "only the second alpha should run");
        assert_eq!(gamma, 0, "stale first-run marker must not trigger gamma");
        assert!(!markers.contains(&"blocking".to_string()));

        // Mirror: the second run emits the marker, so gamma runs.
        let (alpha, gamma, markers) = resume_alpha_twice(true, seed);
        assert_eq!(alpha, 1);
        assert_eq!(gamma, 1);
        assert!(markers.contains(&"blocking".to_string()));
    }

    // Both runs completed: the later position wins regardless of insertion order.
    #[test]
    fn resume_restores_latest_occurrence_markers_by_position() {
        use crate::status::WorkflowStepStatus::Completed;
        let (alpha, gamma, markers) = resume_alpha_twice(true, |p, id| {
            seed_step(p, id, "alpha", 2, Completed, r#"["blocking"]"#);
            seed_step(p, id, "alpha", 0, Completed, "[]");
            seed_step(p, id, "beta", 1, Completed, "[]");
        });
        assert_eq!(alpha, 0);
        assert_eq!(gamma, 1);
        assert!(markers.contains(&"blocking".to_string()));
    }

    // Retry attempts of one occurrence share a position and collapse into one run.
    #[test]
    fn resume_collapses_retries_into_one_occurrence() {
        use crate::status::WorkflowStepStatus::{Completed, Failed};
        let (alpha, _, _) = resume_alpha_twice(false, |p, id| {
            seed_step(p, id, "alpha", 0, Failed, "[]");
            seed_step(p, id, "alpha", 0, Completed, "[]");
            seed_step(p, id, "beta", 1, Completed, "[]");
        });
        assert_eq!(alpha, 1, "first occurrence skipped, second runs");
    }

    // A failed first occurrence must not hand its slot to the later completed one.
    #[test]
    fn resume_failed_occurrence_before_completed_one() {
        use crate::status::WorkflowStepStatus::{Completed, Failed};
        let (alpha, _, _) = resume_alpha_twice(false, |p, id| {
            seed_step(p, id, "alpha", 0, Failed, "[]");
            seed_step(p, id, "beta", 1, Completed, "[]");
            seed_step(p, id, "alpha", 2, Completed, "[]");
        });
        assert_eq!(alpha, 1, "first occurrence re-runs, second is skipped");
    }

    /// Seed a parent run with a completed `workflow:child-wf` step (optionally
    /// linked to a child run holding a completed `aggregator` step that set
    /// `has_blocking_findings`), then resume a def that branches on that marker.
    /// Returns the alpha counter and the state after resume.
    fn resume_after_child_workflow(
        child_run_id_linked: bool,
    ) -> (
        Arc<std::sync::atomic::AtomicUsize>,
        crate::engine::ExecutionState,
        crate::engine_error::Result<WorkflowResult>,
    ) {
        use crate::dsl::{Condition, IfNode};
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::status::WorkflowStepStatus;
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::{NewRun, NewStep, StepUpdate};

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let parent = make_test_run(&persistence);
        let child = persistence
            .create_run(
                NewRun {
                    workflow_name: "child-wf".to_string(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".to_string(),
                    definition_snapshot: None,
                    parent_workflow_run_id: Some(parent.id.clone()),
                },
                chrono::Utc::now(),
            )
            .unwrap();

        let seed = |run_id: &str,
                    name: &str,
                    child_run_id: Option<String>,
                    markers: &str,
                    context: &str| {
            let step_id = persistence
                .insert_step(
                    NewStep {
                        generation: 0,
                        workflow_run_id: run_id.to_string(),
                        step_name: name.to_string(),
                        role: "actor".to_string(),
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
            persistence
                .update_step(
                    &step_id,
                    StepUpdate {
                        generation: 0,
                        status: WorkflowStepStatus::Completed,
                        child_run_id,
                        result_text: None,
                        context_out: Some(context.to_string()),
                        markers_out: Some(markers.to_string()),
                        retry_count: None,
                        structured_output: None,
                        step_error: None,
                        output_file: None,
                        failure_cause: None,
                    },
                    chrono::Utc::now(),
                )
                .unwrap();
        };
        seed(
            &child.id,
            "aggregator",
            None,
            r#"["has_blocking_findings"]"#,
            "agg ctx",
        );
        seed(
            &parent.id,
            "workflow:child-wf",
            child_run_id_linked.then(|| child.id.clone()),
            "[]",
            "wf ctx",
        );

        let (alpha_count, _beta_count, mut state) =
            make_counting_state(Arc::clone(&persistence), parent.id);
        let def = make_def(
            "wf",
            vec![
                WorkflowNode::CallWorkflow(CallWorkflowNode {
                    optional: false,
                    workflow: "child-wf".to_string(),
                    inputs: HashMap::new(),
                    retries: 0,
                    on_fail: None,
                    as_identity: None,
                    on_child_stop: Default::default(),
                    resource: None,
                }),
                WorkflowNode::If(IfNode {
                    condition: Condition::StepMarker {
                        step: "aggregator".to_string(),
                        marker: "has_blocking_findings".to_string(),
                    },
                    body: vec![call_node("alpha")],
                }),
            ],
        );
        let engine = FlowEngineBuilder::new().build().unwrap();
        let result = engine.resume(&def, &mut state);
        (alpha_count, state, result)
    }

    // Regression (#90): resume restores a completed child workflow's step
    // markers and contexts, so `if <child-step>.<marker>` matches a live run.
    #[test]
    fn resume_restores_child_workflow_step_markers() {
        use std::sync::atomic::Ordering;

        let (alpha_count, state, result) = resume_after_child_workflow(true);
        result.unwrap();

        assert_eq!(
            alpha_count.load(Ordering::SeqCst),
            1,
            "branch on the child's marker should run after resume"
        );
        assert!(state.step_results.contains_key("aggregator"));
        assert!(state.step_results.contains_key("child-wf"));
        assert!(!state.step_results.contains_key("workflow:child-wf"));

        let pos = |name: &str| state.contexts.iter().position(|c| c.step == name).unwrap();
        assert!(
            pos("aggregator") < pos("child-wf"),
            "child contexts come before the call_workflow's own entry"
        );
    }

    // Rows without a child_run_id can't restore child steps: the resume fails
    // explicitly (all_succeeded = false) rather than silently skipping
    // branches that depend on the child's markers.
    #[test]
    fn resume_without_child_run_id_fails() {
        use std::sync::atomic::Ordering;

        let (alpha_count, _state, result) = resume_after_child_workflow(false);

        assert!(!result.unwrap().all_succeeded);
        assert_eq!(alpha_count.load(Ordering::SeqCst), 0);
    }

    // AC: resume() skips pre-completed steps and runs remaining steps.
    // Metrics from pre-completed steps are sourced via agent_runs JOIN (conductor-side),
    // not from the removed WorkflowRunStep metric fields.
    #[test]
    fn resume_skips_pre_completed_steps() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::status::WorkflowStepStatus;
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::{NewStep, StepUpdate};

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);

        // Pre-seed alpha as a completed step.
        let step_id = persistence
            .insert_step(
                NewStep {
                    generation: 0,
                    workflow_run_id: run.id.clone(),
                    step_name: "alpha".to_string(),
                    role: "actor".to_string(),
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
        persistence
            .update_step(
                &step_id,
                StepUpdate {
                    generation: 0,
                    status: WorkflowStepStatus::Completed,
                    child_run_id: None,
                    result_text: None,
                    context_out: None,
                    markers_out: None,
                    retry_count: None,
                    structured_output: None,
                    step_error: None,
                    output_file: None,
                    failure_cause: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();

        let (alpha_count, beta_count, mut state) =
            make_counting_state(Arc::clone(&persistence), run.id);

        let engine = FlowEngineBuilder::new().build().unwrap();
        let def = make_def("wf", vec![call_node("alpha"), call_node("beta")]);
        engine.resume(&def, &mut state).unwrap();

        assert_eq!(
            alpha_count.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "alpha was pre-completed and should be skipped"
        );
        assert_eq!(
            beta_count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "beta should execute once"
        );
    }

    // AC: resume() with no completed steps runs all steps (same behaviour as run()).
    #[test]
    fn resume_empty_skip_set_runs_all() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use std::sync::atomic::Ordering;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);

        let (alpha_count, beta_count, mut state) = make_counting_state(persistence, run.id);

        let engine = FlowEngineBuilder::new().build().unwrap();
        let def = make_def("wf", vec![call_node("alpha"), call_node("beta")]);
        engine.resume(&def, &mut state).unwrap();

        assert_eq!(
            alpha_count.load(Ordering::SeqCst),
            1,
            "alpha should execute once when no completed steps exist"
        );
        assert_eq!(
            beta_count.load(Ordering::SeqCst),
            1,
            "beta should execute once when no completed steps exist"
        );
    }

    // AC: resume() with a while loop fast-forwards past completed iterations and only
    // executes body steps for the first incomplete iteration.
    #[test]
    fn resume_while_loop_starts_at_first_incomplete_iteration() {
        use crate::dsl::{OnMaxIter, WhileNode, WorkflowNode};
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::status::WorkflowStepStatus;
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::{NewStep, StepUpdate};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);

        // Pre-seed the condition step (outside the while loop) as completed with a "continue" marker.
        let cond_id = persistence
            .insert_step(
                NewStep {
                    generation: 0,
                    workflow_run_id: run.id.clone(),
                    step_name: "cond".to_string(),
                    role: "actor".to_string(),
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
        persistence
            .update_step(
                &cond_id,
                StepUpdate {
                    generation: 0,
                    status: WorkflowStepStatus::Completed,
                    child_run_id: None,
                    result_text: None,
                    context_out: None,
                    markers_out: Some(r#"["continue"]"#.to_string()),
                    retry_count: None,
                    structured_output: None,
                    step_error: None,
                    output_file: None,
                    failure_cause: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();

        // Pre-seed body_a and body_b for iterations 0 and 1.
        for iter in 0i64..2 {
            for (pos_offset, name) in [(0i64, "body_a"), (1, "body_b")] {
                let sid = persistence
                    .insert_step(
                        NewStep {
                            generation: 0,
                            workflow_run_id: run.id.clone(),
                            step_name: name.to_string(),
                            role: "actor".to_string(),
                            can_commit: false,
                            position: iter * 2 + pos_offset + 1,
                            iteration: iter,
                            retry_count: Some(0),
                            gate: None,
                            script: None,
                        },
                        chrono::Utc::now(),
                    )
                    .unwrap();
                persistence
                    .update_step(
                        &sid,
                        StepUpdate {
                            generation: 0,
                            status: WorkflowStepStatus::Completed,
                            child_run_id: None,
                            result_text: None,
                            context_out: None,
                            markers_out: None,
                            retry_count: None,
                            structured_output: None,
                            step_error: None,
                            output_file: None,
                            failure_cause: None,
                        },
                        chrono::Utc::now(),
                    )
                    .unwrap();
            }
        }

        // Build state with CountingExecutors for body_a and body_b.
        let a_count = Arc::new(AtomicUsize::new(0));
        let b_count = Arc::new(AtomicUsize::new(0));
        let mut m = HashMap::new();
        m.insert(
            "body_a".to_string(),
            Box::new(CountingExecutor {
                name: "body_a",
                count: Arc::clone(&a_count),
            }) as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );
        m.insert(
            "body_b".to_string(),
            Box::new(CountingExecutor {
                name: "body_b",
                count: Arc::clone(&b_count),
            }) as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );
        // Also register "cond" with a counting executor (it is pre-completed and will
        // be skipped, but must be present in the registry so validation passes).
        m.insert(
            "cond".to_string(),
            Box::new(CountingExecutor {
                name: "cond",
                count: Arc::new(AtomicUsize::new(0)),
            }) as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );
        let mut state = make_bare_state("wf");
        state.persistence = Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>;
        state.action_registry = Arc::new(ActionRegistry::new(m, None));
        state.workflow_run_id = run.id.clone();

        // Workflow: cond (outside) -> while(cond.continue, max=3) { body_a, body_b }
        let while_node = WorkflowNode::While(WhileNode {
            step: "cond".to_string(),
            marker: "continue".to_string(),
            max_iterations: 3,
            stuck_after: None,
            on_max_iter: OnMaxIter::Continue,
            max_cost_usd: None,
            on_max_cost: None,
            body: vec![call_node("body_a"), call_node("body_b")],
        });
        let def = make_def("wf", vec![call_node("cond"), while_node]);

        let engine = FlowEngineBuilder::new().build().unwrap();
        engine.resume(&def, &mut state).unwrap();

        assert_eq!(
            a_count.load(Ordering::SeqCst),
            1,
            "body_a should execute only for the third iteration (first incomplete)"
        );
        assert_eq!(
            b_count.load(Ordering::SeqCst),
            1,
            "body_b should execute only for the third iteration (first incomplete)"
        );
    }

    /// Shape of the loop `resume_exhausted_loop` resumes.
    #[derive(Clone, Copy)]
    enum LoopShape {
        /// `do { alpha } while alpha.blocking`, then `beta`.
        DoWhile,
        /// `alpha; while alpha.blocking { alpha }`, then `beta`.
        While,
    }

    /// Resume the loop described by `shape` (max 2 iterations, `on_max_iter`,
    /// `stuck_after`) followed by `beta`, with the loop body `alpha` completed at
    /// iterations `0..seeded` carrying `blocking` and, if `fail_next`, a failed row at
    /// iteration `seeded`. Returns (alpha runs, beta runs, `all_succeeded`, the run's
    /// recorded error text). A body error does not make `resume` return `Err`; it fails
    /// the run and is recorded on it.
    fn resume_exhausted_loop(
        shape: LoopShape,
        on_max_iter: crate::dsl::OnMaxIter,
        stuck_after: Option<u32>,
        seeded: i64,
        fail_next: bool,
        still_broken: bool,
        varied_history: bool,
    ) -> (usize, usize, bool, String) {
        use crate::dsl::{DoWhileNode, WhileNode, WorkflowNode};
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::status::WorkflowStepStatus::{Completed, Failed};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);
        let run_id = run.id.clone();
        // A `while` is preceded by the `alpha` call that sets its condition.
        let base = match shape {
            LoopShape::DoWhile => 0,
            LoopShape::While => {
                seed_step_at(
                    &persistence,
                    &run.id,
                    "alpha",
                    0,
                    0,
                    Completed,
                    r#"["blocking"]"#,
                    None,
                );
                1
            }
        };
        for i in 0..seeded {
            seed_step_at(
                &persistence,
                &run.id,
                "alpha",
                base + i,
                i,
                Completed,
                if varied_history && i == 0 {
                    r#"["blocking","older"]"#
                } else {
                    r#"["blocking"]"#
                },
                None,
            );
        }
        if fail_next {
            seed_step_at(
                &persistence,
                &run.id,
                "alpha",
                base + seeded,
                seeded,
                Failed,
                "[]",
                None,
            );
        }
        let alpha_count = Arc::new(AtomicUsize::new(0));
        let beta_count = Arc::new(AtomicUsize::new(0));
        let mut m = HashMap::new();
        m.insert(
            "alpha".to_string(),
            Box::new(MarkerExecutor {
                name: "alpha",
                count: Arc::clone(&alpha_count),
                emit_marker: still_broken,
            }) as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );
        m.insert(
            "beta".to_string(),
            Box::new(CountingExecutor {
                name: "beta",
                count: Arc::clone(&beta_count),
            }) as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );
        let mut state = make_bare_state("wf");
        state.persistence = persistence.clone();
        state.action_registry = Arc::new(ActionRegistry::new(m, None));
        state.workflow_run_id = run.id;
        let (step, marker, body) = (
            "alpha".to_string(),
            "blocking".to_string(),
            vec![call_node("alpha")],
        );
        let looped = match shape {
            LoopShape::DoWhile => WorkflowNode::DoWhile(DoWhileNode {
                step,
                marker,
                max_iterations: 2,
                stuck_after,
                on_max_iter,
                max_cost_usd: None,
                on_max_cost: None,
                body,
            }),
            LoopShape::While => WorkflowNode::While(WhileNode {
                step,
                marker,
                max_iterations: 2,
                stuck_after,
                on_max_iter,
                max_cost_usd: None,
                on_max_cost: None,
                body,
            }),
        };
        let nodes = match shape {
            LoopShape::DoWhile => vec![looped, call_node("beta")],
            LoopShape::While => vec![call_node("alpha"), looped, call_node("beta")],
        };
        let def = make_def("wf", nodes);
        let result = FlowEngineBuilder::new()
            .build()
            .unwrap()
            .resume(&def, &mut state)
            .unwrap();
        let stored = persistence.get_run(&run_id).unwrap().unwrap();
        let recorded = format!(
            "{} {}",
            stored.error.unwrap_or_default(),
            stored.result_summary.unwrap_or_default()
        );
        (
            alpha_count.load(Ordering::SeqCst),
            beta_count.load(Ordering::SeqCst),
            result.all_succeeded,
            recorded,
        )
    }

    /// #257: a do-while that left on its cost ceiling with `on_max_cost = continue`
    /// recorded an `<step>.<marker>:over_budget` row. A resume doesn't enter the loop
    /// again, and the `over_budget` marker is back for the `if` that follows it.
    #[test]
    fn resume_after_loop_left_over_budget_does_not_reenter_it() {
        use crate::dsl::{Condition, DoWhileNode, IfNode, OnMaxIter, WorkflowNode};
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::status::WorkflowStepStatus::Completed;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);
        for i in 0..2 {
            seed_step_at(
                &persistence,
                &run.id,
                "alpha",
                i,
                i,
                Completed,
                r#"["blocking"]"#,
                None,
            );
        }
        seed_step_at(
            &persistence,
            &run.id,
            "alpha.blocking:over_budget",
            2,
            2,
            Completed,
            r#"["over_budget"]"#,
            None,
        );
        let alpha_count = Arc::new(AtomicUsize::new(0));
        let beta_count = Arc::new(AtomicUsize::new(0));
        let mut m = HashMap::new();
        m.insert(
            "alpha".to_string(),
            Box::new(MarkerExecutor {
                name: "alpha",
                count: Arc::clone(&alpha_count),
                emit_marker: true,
            }) as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );
        m.insert(
            "beta".to_string(),
            Box::new(CountingExecutor {
                name: "beta",
                count: Arc::clone(&beta_count),
            }) as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );
        let mut state = make_bare_state("wf");
        state.persistence = persistence.clone();
        state.action_registry = Arc::new(ActionRegistry::new(m, None));
        state.workflow_run_id = run.id.clone();
        let def = make_def(
            "wf",
            vec![
                WorkflowNode::DoWhile(DoWhileNode {
                    step: "alpha".to_string(),
                    marker: "blocking".to_string(),
                    max_iterations: 10,
                    stuck_after: None,
                    on_max_iter: OnMaxIter::Fail,
                    max_cost_usd: Some("5".to_string()),
                    on_max_cost: Some(OnMaxIter::Continue),
                    body: vec![call_node("alpha")],
                }),
                WorkflowNode::If(IfNode {
                    condition: Condition::StepMarker {
                        step: "alpha".to_string(),
                        marker: "over_budget".to_string(),
                    },
                    body: vec![call_node("beta")],
                }),
            ],
        );
        let result = FlowEngineBuilder::new()
            .build()
            .unwrap()
            .resume(&def, &mut state)
            .unwrap();
        assert!(result.all_succeeded);
        assert_eq!(
            alpha_count.load(Ordering::SeqCst),
            0,
            "the loop is not re-entered"
        );
        assert_eq!(
            beta_count.load(Ordering::SeqCst),
            1,
            "the marker is restored"
        );
    }

    fn resume_exhausted_do_while(
        on_max_iter: crate::dsl::OnMaxIter,
        seeded: i64,
        fail_next: bool,
        still_broken: bool,
    ) -> (usize, usize, bool, String) {
        resume_exhausted_loop(
            LoopShape::DoWhile,
            on_max_iter,
            None,
            seeded,
            fail_next,
            still_broken,
            false,
        )
    }

    fn resume_exhausted_while(
        on_max_iter: crate::dsl::OnMaxIter,
        seeded: i64,
        fail_next: bool,
        still_broken: bool,
    ) -> (usize, usize, bool, String) {
        resume_exhausted_loop(
            LoopShape::While,
            on_max_iter,
            None,
            seeded,
            fail_next,
            still_broken,
            false,
        )
    }

    // #133: a do-while that exhausted max_iterations gets a fresh budget on resume, so
    // once the cause is fixed the loop runs again and the steps after it run.
    #[test]
    fn resume_exhausted_do_while_gets_fresh_budget_and_completes() {
        let (alpha, beta, ok, _) =
            resume_exhausted_do_while(crate::dsl::OnMaxIter::Fail, 2, false, false);
        assert!(ok);
        assert_eq!(alpha, 1, "alpha runs once, at iteration 2");
        assert_eq!(beta, 1, "the step after the loop runs");
    }

    // The fresh budget is bounded: still broken, it runs max_iterations more times.
    #[test]
    fn resume_exhausted_do_while_still_broken_fails_after_fresh_budget() {
        let (alpha, beta, ok, err) =
            resume_exhausted_do_while(crate::dsl::OnMaxIter::Fail, 2, false, true);
        assert!(!ok);
        assert!(err.contains("reached max_iterations (2)"), "{err}");
        assert_eq!(alpha, 2);
        assert_eq!(beta, 0);
    }

    // A failure that was not exhaustion keeps the original budget.
    #[test]
    fn resume_mid_loop_failure_keeps_original_budget() {
        let (alpha, beta, ok, err) =
            resume_exhausted_do_while(crate::dsl::OnMaxIter::Fail, 1, true, true);
        assert!(!ok);
        assert!(err.contains("reached max_iterations (2)"), "{err}");
        assert_eq!(alpha, 1, "only the failed iteration re-runs");
        assert_eq!(beta, 0);
    }

    // on_max_iter = continue: the loop is not re-entered on resume.
    #[test]
    fn resume_exhausted_do_while_continue_does_not_reenter_loop() {
        let (alpha, beta, ok, _) =
            resume_exhausted_do_while(crate::dsl::OnMaxIter::Continue, 2, false, false);
        assert!(ok);
        assert_eq!(alpha, 0);
        assert_eq!(beta, 1);
    }

    // #133: the same behaviour for a `while` loop.
    #[test]
    fn resume_exhausted_while_gets_fresh_budget_and_completes() {
        let (alpha, beta, ok, _) =
            resume_exhausted_while(crate::dsl::OnMaxIter::Fail, 2, false, false);
        assert!(ok);
        assert_eq!(alpha, 1, "alpha runs once, at iteration 2");
        assert_eq!(beta, 1, "the step after the loop runs");
    }

    #[test]
    fn resume_exhausted_while_still_broken_fails_after_fresh_budget() {
        let (alpha, beta, ok, err) =
            resume_exhausted_while(crate::dsl::OnMaxIter::Fail, 2, false, true);
        assert!(!ok);
        assert!(err.contains("reached max_iterations (2)"), "{err}");
        assert_eq!(alpha, 2);
        assert_eq!(beta, 0);
    }

    #[test]
    fn resume_while_mid_loop_failure_keeps_original_budget() {
        let (alpha, beta, ok, err) =
            resume_exhausted_while(crate::dsl::OnMaxIter::Fail, 1, true, true);
        assert!(!ok);
        assert!(err.contains("reached max_iterations (2)"), "{err}");
        assert_eq!(alpha, 1, "only the failed iteration re-runs");
        assert_eq!(beta, 0);
    }

    #[test]
    fn resume_exhausted_while_continue_does_not_reenter_loop() {
        let (alpha, beta, ok, _) =
            resume_exhausted_while(crate::dsl::OnMaxIter::Continue, 2, false, false);
        assert!(ok);
        assert_eq!(alpha, 0);
        assert_eq!(beta, 1);
    }

    // #133: the fresh window starts with no stuck history, so replayed rows never count
    // toward `stuck_after`; the check still fires on iterations run inside the window.
    // Replayed rows all carry the marker; with `stuck_after = 3` a stale history would
    // make the first live iteration look stuck.
    #[test]
    fn resume_fresh_budget_ignores_replayed_rows_for_stuck_after() {
        for shape in [LoopShape::DoWhile, LoopShape::While] {
            let (alpha, beta, ok, err) = resume_exhausted_loop(
                shape,
                crate::dsl::OnMaxIter::Fail,
                Some(3),
                2,
                false,
                true,
                false,
            );
            assert!(!ok);
            assert!(err.contains("reached max_iterations (2)"), "{err}");
            assert!(!err.contains("stuck"), "{err}");
            assert_eq!(alpha, 2);
            assert_eq!(beta, 0);
        }
    }

    // Replayed marker sets differ from the live one, so stuck fires only after two live
    // iterations; stale replayed history would fire it after one.
    #[test]
    fn resume_fresh_budget_still_detects_stuck_within_window() {
        for shape in [LoopShape::DoWhile, LoopShape::While] {
            let (alpha, beta, ok, err) = resume_exhausted_loop(
                shape,
                crate::dsl::OnMaxIter::Fail,
                Some(2),
                2,
                false,
                true,
                true,
            );
            assert!(!ok);
            assert!(err.contains("stuck after 2 iterations"), "{err}");
            assert_eq!(alpha, 2);
            assert_eq!(beta, 0);
        }
    }

    // #108: a fast-forwarded `while` consumes its body's occurrences, so a same-named
    // step after the loop (same iteration 0) matches its own record, not the loop's.
    #[test]
    fn resume_while_fast_forward_consumes_body_occurrences() {
        use crate::dsl::{OnMaxIter, WhileNode};
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::status::WorkflowStepStatus::Completed;
        use std::sync::atomic::Ordering;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);
        seed_step(
            &persistence,
            &run.id,
            "beta",
            0,
            Completed,
            r#"["continue"]"#,
        );
        // Loop body runs alpha twice per iteration; iterations 0 and 1 are done.
        for pos in 1..5 {
            seed_step_at(
                &persistence,
                &run.id,
                "alpha",
                pos,
                (pos - 1) / 2,
                Completed,
                "[]",
                None,
            );
        }
        let (alpha_count, _beta, mut state) =
            make_counting_state(Arc::clone(&persistence), run.id.clone());
        let def = make_def(
            "wf",
            vec![
                call_node("beta"),
                WorkflowNode::While(WhileNode {
                    step: "beta".to_string(),
                    marker: "continue".to_string(),
                    max_iterations: 3,
                    stuck_after: None,
                    on_max_iter: OnMaxIter::Continue,
                    max_cost_usd: None,
                    on_max_cost: None,
                    body: vec![call_node("alpha"), call_node("alpha")],
                }),
                call_node("alpha"),
            ],
        );
        FlowEngineBuilder::new()
            .build()
            .unwrap()
            .resume(&def, &mut state)
            .unwrap();
        // Iteration 2 runs alpha twice, and the trailing alpha (no record) once more.
        assert_eq!(alpha_count.load(Ordering::SeqCst), 3);
    }

    // #108: the same gate twice in one iteration; only the first is recorded, so the
    // second runs (dry-run auto-approves it and records a row).
    #[test]
    fn resume_runs_second_occurrence_of_repeated_gate() {
        use crate::dsl::{ApprovalMode, GateNode, OnTimeout};
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::persistence::prelude::*;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);
        seed_step(
            &persistence,
            &run.id,
            "approve",
            0,
            crate::status::WorkflowStepStatus::Completed,
            "[]",
        );
        let (_a, _b, mut state) = make_counting_state(Arc::clone(&persistence), run.id.clone());
        state.exec_config.dry_run = true;
        let gate = || {
            WorkflowNode::Gate(GateNode {
                name: "approve".to_string(),
                gate_type: GateKind::HumanApproval,
                prompt: None,
                min_approvals: 1,
                approval_mode: ApprovalMode::default(),
                timeout_secs: Some(1),
                on_timeout: OnTimeout::Fail,
                on_reject: crate::dsl::OnReject::Fail,
                as_identity: None,
                quality_gate: None,
                options: None,
            })
        };
        let def = make_def("wf", vec![gate(), gate()]);
        FlowEngineBuilder::new()
            .gate_resolver(HumanApprovalResolver)
            .build()
            .unwrap()
            .resume(&def, &mut state)
            .unwrap();
        let rows = persistence
            .get_steps(&run.id)
            .unwrap()
            .into_iter()
            .filter(|s| s.step_name == "approve")
            .count();
        assert_eq!(rows, 2, "second gate must run and record its own row");
    }

    // #108: the same `call workflow` twice; the first is recorded, the second must
    // run (it fails here: no child runner), not be skipped.
    #[test]
    fn resume_runs_second_occurrence_of_repeated_call_workflow() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::NewRun;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);
        let child = persistence
            .create_run(
                NewRun {
                    workflow_name: "child-wf".to_string(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".to_string(),
                    definition_snapshot: None,
                    parent_workflow_run_id: Some(run.id.clone()),
                },
                chrono::Utc::now(),
            )
            .unwrap();
        seed_step(
            &persistence,
            &child.id,
            "aggregator",
            0,
            crate::status::WorkflowStepStatus::Completed,
            "[]",
        );
        seed_step_at(
            &persistence,
            &run.id,
            "workflow:child-wf",
            0,
            0,
            crate::status::WorkflowStepStatus::Completed,
            "[]",
            Some(child.id.clone()),
        );
        let (_a, _b, mut state) = make_counting_state(Arc::clone(&persistence), run.id.clone());
        let call_wf = || {
            WorkflowNode::CallWorkflow(CallWorkflowNode {
                optional: false,
                workflow: "child-wf".to_string(),
                inputs: HashMap::new(),
                retries: 0,
                on_fail: None,
                as_identity: None,
                on_child_stop: Default::default(),
                resource: None,
            })
        };
        let def = make_def("wf", vec![call_wf(), call_wf()]);
        let result = FlowEngineBuilder::new()
            .build()
            .unwrap()
            .resume(&def, &mut state);
        // The first occurrence is restored from its child run; the second has no
        // record and runs, failing for lack of a child runner.
        assert!(state.step_results.contains_key("aggregator"));
        assert!(result.map_or(true, |r| !r.all_succeeded));
    }

    // AC: resume() propagates persistence errors from get_steps().
    #[test]
    fn resume_propagates_get_steps_error() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        persistence.seed_run("run-123");
        persistence.set_fail_get_steps(true);

        let engine = FlowEngineBuilder::new().build().unwrap();
        let def = make_def("wf", vec![call_node("alpha")]);
        let mut state = make_bare_state("wf");
        state.persistence = persistence;
        state.workflow_run_id = "run-123".to_string();

        let err = engine.resume(&def, &mut state).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("resume: failed to load steps for run"),
            "error should contain the prefix; got: {msg}"
        );
        assert!(
            msg.contains("run-123"),
            "error should contain the run ID; got: {msg}"
        );
    }

    // AC: resume() returns Err when called with a pre-seeded resume_ctx.
    #[test]
    fn resume_rejects_pre_seeded_resume_ctx() {
        use crate::engine::ResumeContext;

        let engine = FlowEngineBuilder::new().build().unwrap();
        let def = make_def("wf", vec![call_node("alpha")]);
        let mut state = make_bare_state("wf");
        state.resume_ctx = Some(ResumeContext::default());
        state.workflow_run_id = "run-precond".to_string();

        let err = engine.resume(&def, &mut state).unwrap_err();
        assert!(
            err.to_string().contains("resume_ctx"),
            "error should mention resume_ctx; got: {err}"
        );
    }

    // ---------------------------------------------------------------------------
    // Lease acquisition tests
    // ---------------------------------------------------------------------------

    // AC: run() sets owner_token and lease_generation after a successful acquire.
    #[test]
    fn run_sets_lease_fields_on_success() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);

        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .build()
            .unwrap();
        let def = make_def("wf", vec![call_node("alpha")]);

        let mut state = make_bare_state("wf");
        state.persistence =
            Arc::clone(&persistence) as Arc<dyn crate::traits::persistence::WorkflowPersistence>;
        state.action_registry = Arc::new(ActionRegistry::new(
            {
                let mut m = HashMap::new();
                m.insert(
                    "alpha".to_string(),
                    Box::new(AlphaExecutor)
                        as Box<dyn crate::traits::action_executor::ActionExecutor>,
                );
                m
            },
            None,
        ));
        state.workflow_run_id = run.id.clone();

        engine.run(&def, &mut state).unwrap();

        assert!(
            state.owner_token.is_some(),
            "owner_token should be set after run()"
        );
        assert_eq!(
            state.lease_generation,
            Some(1),
            "lease_generation should be 1 after first acquire"
        );
    }

    // AC: two concurrent FlowEngine::run calls on same run_id → exactly one succeeds.
    #[test]
    fn two_concurrent_runs_exactly_one_succeeds() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::persistence::prelude::*;
        use std::thread;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);
        let run_id = run.id.clone();

        let persistence: Arc<dyn WorkflowPersistence> = persistence;

        // Build a state factory
        let make_state_for_run = |run_id: String, p: Arc<dyn WorkflowPersistence>| {
            let mut s = make_bare_state("wf");
            s.persistence = p;
            s.action_registry = Arc::new(ActionRegistry::new(
                {
                    let mut m = HashMap::new();
                    m.insert(
                        "alpha".to_string(),
                        Box::new(AlphaExecutor)
                            as Box<dyn crate::traits::action_executor::ActionExecutor>,
                    );
                    m
                },
                None,
            ));
            s.workflow_run_id = run_id;
            s
        };

        let def = make_def("wf", vec![call_node("alpha")]);

        // Use a barrier so both threads start run() at the same time.
        let barrier = Arc::new(std::sync::Barrier::new(2));

        let p1 = Arc::clone(&persistence);
        let run_id1 = run_id.clone();
        let barrier1 = Arc::clone(&barrier);
        let def1 = def.clone();
        let t1 = thread::spawn(move || {
            let engine = FlowEngineBuilder::new()
                .action(Box::new(AlphaExecutor))
                .build()
                .unwrap();
            let mut state = make_state_for_run(run_id1, p1);
            barrier1.wait();
            engine.run(&def1, &mut state)
        });

        let p2 = Arc::clone(&persistence);
        let run_id2 = run_id.clone();
        let barrier2 = Arc::clone(&barrier);
        let def2 = def.clone();
        let t2 = thread::spawn(move || {
            let engine = FlowEngineBuilder::new()
                .action(Box::new(AlphaExecutor))
                .build()
                .unwrap();
            let mut state = make_state_for_run(run_id2, p2);
            barrier2.wait();
            engine.run(&def2, &mut state)
        });

        let r1 = t1.join().unwrap();
        let r2 = t2.join().unwrap();

        let successes = [&r1, &r2].iter().filter(|r| r.is_ok()).count();
        let already_owned = [&r1, &r2]
            .iter()
            .filter(|r| matches!(r, Err(EngineError::AlreadyOwned(_))))
            .count();

        assert_eq!(
            successes, 1,
            "exactly one run should succeed; got r1={r1:?}, r2={r2:?}"
        );
        assert_eq!(
            already_owned, 1,
            "exactly one run should fail with AlreadyOwned; got r1={r1:?}, r2={r2:?}"
        );
    }

    // AC: resume() acquires lease before get_steps() — a pre-held lease blocks resume().
    #[test]
    fn resume_acquires_before_get_steps() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::persistence::prelude::*;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);

        // Manually acquire the lease for another token (TTL = 1 hour, won't expire).
        persistence
            .acquire_lease(&run.id, "other-engine-token", 3600, chrono::Utc::now())
            .unwrap();

        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .build()
            .unwrap();
        let def = make_def("wf", vec![call_node("alpha")]);

        let mut state = make_bare_state("wf");
        state.persistence = Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>;
        state.workflow_run_id = run.id.clone();

        let err = engine.resume(&def, &mut state).unwrap_err();
        assert!(
            matches!(err, EngineError::AlreadyOwned(_)),
            "resume() with a pre-held lease should fail with AlreadyOwned; got {err:?}"
        );
    }

    // A resumed run that was left `Waiting` at a gate does not stay waiting.
    #[test]
    fn resume_clears_a_stale_waiting_status() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::persistence::prelude::*;
        use crate::types::{GateWait, WaitingOn};

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);
        // An earlier engine set the run waiting, then went away and released the lease.
        let generation = persistence
            .acquire_lease(&run.id, "earlier-engine", 3600, chrono::Utc::now())
            .unwrap()
            .unwrap();
        assert!(persistence
            .set_run_waiting(
                &run.id,
                "earlier-engine",
                generation,
                &WaitingOn::Automatic(GateWait {
                    run_id: run.id.clone(),
                    step_id: None,
                    gate_name: "g".to_string(),
                    kind: GateKind::PrChecks,
                    prompt: None,
                    options: vec![],
                    approvals_needed: None,
                    since: chrono::Utc::now().to_rfc3339(),
                }),
            )
            .unwrap());
        persistence.clear_lease_owner(&run.id, 0);

        // resume() dispatches through the state's registry, not the builder's.
        let (_alpha_count, _beta_count, mut state) =
            make_counting_state(Arc::clone(&persistence), run.id.clone());
        let engine = FlowEngineBuilder::new().build().unwrap();
        let def = make_def("wf", vec![call_node("alpha")]);

        engine.resume(&def, &mut state).unwrap();
        let got = persistence.get_run(&run.id).unwrap().unwrap();
        assert_eq!(got.status, WorkflowRunStatus::Completed);
        assert!(got.waiting_on.is_none());
    }

    // AC: existing single-engine workflow still completes normally.
    #[test]
    fn single_engine_workflow_still_completes() {
        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .build()
            .unwrap();
        let def = make_single_step_def();
        let mut state = make_state_with_persistence("wf");
        let result = engine.run(&def, &mut state).unwrap();
        assert!(
            result.all_succeeded,
            "single-engine workflow should complete successfully"
        );
    }

    /// An executor that runs until `cancel()` is called for its step, and fails after 30 s
    /// without it. It counts the steps that started, and those that `cancel()` ended.
    struct UntilCancelled {
        name: &'static str,
        started: Arc<std::sync::atomic::AtomicUsize>,
        stopped: Arc<std::sync::atomic::AtomicUsize>,
        cancelled: Mutex<std::collections::HashSet<String>>,
    }

    impl UntilCancelled {
        fn new(
            name: &'static str,
            started: &Arc<std::sync::atomic::AtomicUsize>,
            stopped: &Arc<std::sync::atomic::AtomicUsize>,
        ) -> Self {
            Self {
                name,
                started: Arc::clone(started),
                stopped: Arc::clone(stopped),
                cancelled: Mutex::default(),
            }
        }
    }

    impl crate::traits::action_executor::ActionExecutor for UntilCancelled {
        fn name(&self) -> &str {
            self.name
        }

        fn execute(
            &self,
            _ctx: &dyn crate::traits::run_context::RunContext,
            info: &crate::traits::action_executor::StepInfo,
            _: &crate::traits::action_executor::ActionParams,
        ) -> Result<crate::traits::action_executor::ActionOutput, EngineError> {
            self.started.fetch_add(1, Ordering::SeqCst);
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            while !self.cancelled.lock().unwrap().contains(&info.step_id) {
                if std::time::Instant::now() > deadline {
                    return Err(EngineError::Workflow("cancel() was never called".into()));
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            self.stopped.fetch_add(1, Ordering::SeqCst);
            Ok(Default::default())
        }

        fn cancel(&self, execution_id: &str) -> Result<(), EngineError> {
            self.cancelled
                .lock()
                .unwrap()
                .insert(execution_id.to_string());
            Ok(())
        }
    }

    /// Run `nodes`, call `stop` once `steps` executors run, and check that all of them are
    /// cancelled and that the host's shutdown flag stays unset.
    fn assert_executors_are_cancelled(
        nodes: Vec<crate::dsl::WorkflowNode>,
        steps: usize,
        cancellation: CancellationToken,
        stop: impl FnOnce(&FlowEngine, &str, &dyn WorkflowPersistence),
    ) {
        use crate::persistence_memory::InMemoryWorkflowPersistence;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);
        let started = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stopped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut executors: HashMap<
            String,
            Box<dyn crate::traits::action_executor::ActionExecutor>,
        > = HashMap::new();
        for name in ["alpha", "beta"] {
            executors.insert(
                name.to_string(),
                Box::new(UntilCancelled::new(name, &started, &stopped)),
            );
        }
        let flag = Arc::new(AtomicBool::new(false));
        let mut state = make_bare_state("wf");
        state.persistence = Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>;
        state.action_registry = Arc::new(ActionRegistry::new(executors, None));
        state.workflow_run_id = run.id.clone();
        state.cancellation = cancellation;
        state.exec_config.shutdown = Some(Arc::clone(&flag));
        let engine = FlowEngineBuilder::new().build().unwrap();
        let def = make_def("wf", nodes);

        let result = std::thread::scope(|scope| {
            let running = scope.spawn(|| engine.run(&def, &mut state));
            while started.load(Ordering::SeqCst) < steps && !running.is_finished() {
                std::thread::sleep(Duration::from_millis(5));
            }
            stop(&engine, &run.id, persistence.as_ref());
            running.join().expect("the engine's thread")
        });

        assert_eq!(started.load(Ordering::SeqCst), steps);
        assert!(!flag.load(Ordering::SeqCst));
        // The result doesn't tell: a cancelled run reports the cancel also when an executor
        // gave up waiting.
        assert_eq!(stopped.load(Ordering::SeqCst), steps, "{result:?}");
        assert!(state.cancellation.is_cancelled());
    }

    // A `call` in a child run has a token derived from its parent's, and no one calls
    // `cancel_run` for it.
    #[test]
    fn a_cancelled_parent_token_cancels_the_executor_in_flight() {
        let parent = CancellationToken::new();
        assert_executors_are_cancelled(vec![call_node("alpha")], 1, parent.child(), |_, _, _| {
            parent.cancel(CancellationReason::LeaseLost)
        });
    }

    // A cancel from another process reaches the engine only through the store.
    #[test]
    fn a_cancel_in_the_store_cancels_the_executor_in_flight() {
        let token = CancellationToken::new();
        assert_executors_are_cancelled(
            vec![call_node("alpha")],
            1,
            token.clone(),
            |_, run, persistence| {
                let write = persistence
                    .update_run_status(
                        run,
                        WorkflowRunStatus::Cancelling,
                        None,
                        None,
                        chrono::Utc::now(),
                    )
                    .expect("mark the run as cancelling");
                assert_eq!(write, crate::traits::persistence::RunStatusWrite::Applied);
            },
        );
        assert_eq!(
            token.reason(),
            Some(CancellationReason::UserRequested(None))
        );
    }

    #[test]
    fn cancel_run_cancels_every_branch_of_a_parallel_block() {
        let block = crate::dsl::WorkflowNode::Parallel(crate::dsl::ParallelNode {
            fail_fast: false,
            min_success: None,
            calls: ["alpha", "beta"]
                .map(|n| crate::dsl::AgentRef::Name(n.to_string()))
                .to_vec(),
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries: HashMap::new(),
            call_require_output: HashMap::new(),
            resource: None,
        });
        assert_executors_are_cancelled(
            vec![block],
            2,
            CancellationToken::new(),
            |engine, run, _| {
                engine
                    .cancel_run(run, CancellationReason::UserRequested(None))
                    .expect("the run is active")
            },
        );
    }

    // AC: refresh_lease_loop Err path — renewals that keep failing with a DB error abort
    // with LeaseLost once the lease has run out.
    //
    // Setup: executor blocks until its cancel() is called; fail_acquire_lease is flipped
    // from a side thread once the executor is running so the initial acquire() in run()
    // still succeeds. Every refresh tick after it returns Err, and the thread retries until
    // the 1 s lease it last renewed has run out. Only then does it call abort_run, which
    // calls cancel(). The executor exits, and run() returns Err(Cancelled(LeaseLost)), at
    // least the TTL after the lease was taken. The host's shutdown flag stays unset.
    #[test]
    fn refresh_db_error_causes_lease_lost_abort() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::persistence::prelude::*;
        use std::sync::atomic::Ordering;
        use std::thread;
        use std::time::Duration;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);

        let started = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stopped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let started_clone = Arc::clone(&started);
        let persistence_clone = Arc::clone(&persistence);

        // Side thread: wait until the executor has started (initial acquire done),
        // then flip fail_acquire_lease so the next refresh tick returns Err.
        let watcher = thread::spawn(move || {
            while started_clone.load(Ordering::SeqCst) == 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
            persistence_clone.set_fail_acquire_lease(true);
        });

        let shared_shutdown = Arc::new(AtomicBool::new(false));

        let mut m = HashMap::new();
        m.insert(
            "alpha".to_string(),
            Box::new(UntilCancelled::new("alpha", &started, &stopped))
                as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );
        let mut state = make_bare_state("wf");
        state.persistence = Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>;
        state.action_registry = Arc::new(ActionRegistry::new(m, None));
        state.workflow_run_id = run.id.clone();
        state.exec_config.shutdown = Some(Arc::clone(&shared_shutdown));
        // Short refresh interval so the error is detected quickly, and a 1 s lease so it
        // runs out quickly.
        state.exec_config.lease_refresh_interval = Duration::from_millis(15);
        state.exec_config.lease_ttl_secs = 1;

        let engine = FlowEngineBuilder::new().build().unwrap();
        let def = make_def("wf", vec![call_node("alpha")]);

        let began = std::time::Instant::now();
        let result = engine.run(&def, &mut state);
        let took = began.elapsed();
        watcher.join().unwrap();

        assert!(
            took >= Duration::from_secs(1),
            "the run must not be cancelled before its lease has run out; took {took:?}"
        );
        assert!(
            persistence.failed_acquire_leases() > 1,
            "renewals were retried"
        );
        assert_eq!(stopped.load(Ordering::SeqCst), 1, "{result:?}");
        assert!(
            matches!(
                result,
                Err(EngineError::Cancelled(CancellationReason::LeaseLost))
            ),
            "DB error in refresh should abort with LeaseLost; got {result:?}"
        );
        assert!(!shared_shutdown.load(Ordering::SeqCst));
    }

    // ── Retrying a lease renewal that failed with a store error ──

    /// A run in `persistence` leased just now by "engine", and a context for refreshing that
    /// lease, which lasts `ttl_seconds`. Returns the run's id too.
    fn leased_refresh_ctx(
        persistence: &Arc<crate::persistence_memory::InMemoryWorkflowPersistence>,
        ttl_seconds: i64,
        refresh_interval: Duration,
        retry_interval: Duration,
    ) -> (RefreshContext, String) {
        use crate::traits::persistence::prelude::*;
        let run_id = make_test_run(persistence).id;
        let now = chrono::Utc::now();
        persistence
            .acquire_lease(&run_id, "engine", ttl_seconds, now)
            .unwrap()
            .expect("the run is free");
        let ctx = RefreshContext {
            persistence: Arc::clone(persistence) as Arc<dyn WorkflowPersistence>,
            run_id: run_id.clone(),
            token: "engine".into(),
            ttl_seconds,
            refresh_interval,
            retry_interval,
            lease_renewed_at: now,
            stop: Arc::new(AtomicBool::new(false)),
            cancellation: CancellationToken::new(),
            registry: Arc::new(ActionRegistry::new(HashMap::new(), None)),
            exec_info: Arc::default(),
            places: None,
        };
        (ctx, run_id)
    }

    /// Wait up to 10 s for `done`.
    fn wait_until(what: &str, done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(std::time::Instant::now() < deadline, "timed out: {what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn a_renewal_that_fails_a_few_times_and_then_works_lets_the_run_complete() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::persistence::prelude::*;
        use std::thread;

        struct Latched {
            started: Arc<AtomicBool>,
            proceed: Arc<AtomicBool>,
        }
        impl ActionExecutor for Latched {
            fn name(&self) -> &str {
                "alpha"
            }
            fn execute(
                &self,
                _ctx: &dyn RunContext,
                _info: &StepInfo,
                _: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                self.started.store(true, Ordering::SeqCst);
                while !self.proceed.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(1));
                }
                Ok(ActionOutput::default())
            }
        }

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);
        let started = Arc::new(AtomicBool::new(false));
        let proceed = Arc::new(AtomicBool::new(false));

        // Side thread: once the step runs, the next 3 renewals fail. Wait until they have,
        // and until a renewal after them has worked, then let the step finish.
        let side = {
            let persistence = Arc::clone(&persistence);
            let started = Arc::clone(&started);
            let proceed = Arc::clone(&proceed);
            let run_id = run.id.clone();
            thread::spawn(move || {
                wait_until("the step starts", || started.load(Ordering::SeqCst));
                persistence.fail_next_acquire_leases(3);
                wait_until("3 renewals fail", || {
                    persistence.failed_acquire_leases() >= 3
                });
                let lease_until = |p: &InMemoryWorkflowPersistence| {
                    p.get_run(&run_id).unwrap().unwrap().lease_until
                };
                let failed_at = lease_until(&persistence);
                wait_until("a renewal works", || lease_until(&persistence) != failed_at);
                proceed.store(true, Ordering::SeqCst);
            })
        };

        let mut m = HashMap::new();
        m.insert(
            "alpha".to_string(),
            Box::new(Latched {
                started: Arc::clone(&started),
                proceed: Arc::clone(&proceed),
            }) as Box<dyn ActionExecutor>,
        );
        let mut state = make_bare_state("wf");
        state.persistence = Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>;
        state.action_registry = Arc::new(ActionRegistry::new(m, None));
        state.workflow_run_id = run.id.clone();
        // The default lease; a short interval, which the retries take too.
        state.exec_config.lease_refresh_interval = Duration::from_millis(15);

        let engine = FlowEngineBuilder::new().build().unwrap();
        let def = make_def("wf", vec![call_node("alpha")]);
        let result = engine.run(&def, &mut state);
        side.join().unwrap();

        assert!(
            matches!(&result, Ok(r) if r.all_succeeded),
            "the run completes: {result:?}"
        );
        assert_eq!(state.cancellation.reason(), None, "the run isn't cancelled");
        assert_eq!(persistence.failed_acquire_leases(), 3);
    }

    #[test]
    fn renewals_that_keep_failing_cancel_the_run_once_the_lease_has_run_out() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let fast = Duration::from_millis(15);
        let (ctx, _) = leased_refresh_ctx(&persistence, 1, fast, fast);
        let leased_at = std::time::Instant::now();
        let cancellation = ctx.cancellation.clone();
        persistence.set_fail_acquire_lease(true);
        let refresh = std::thread::spawn(move || refresh_lease_loop(ctx));

        // Halfway through the lease: renewals have failed, and the run goes on.
        std::thread::sleep(Duration::from_millis(500));
        assert!(
            persistence.failed_acquire_leases() > 1,
            "renewals are retried"
        );
        assert!(
            !cancellation.is_cancelled(),
            "the run must not be cancelled while its lease lasts"
        );

        let end = refresh.join().unwrap();
        assert!(
            leased_at.elapsed() >= Duration::from_secs(1),
            "cancelled only once the lease has run out"
        );
        assert!(matches!(
            cancellation.reason(),
            Some(CancellationReason::LeaseLost)
        ));
        let (failing_for, last_error) = match end {
            RefreshEnd::RanOut {
                failing_for,
                last_error,
            } => (failing_for, last_error),
            other => panic!("the lease ran out: {other:?}"),
        };
        assert!(
            failing_for >= Duration::from_millis(500),
            "failing since the first renewal: {failing_for:?}"
        );
        assert!(
            last_error.contains("simulated acquire_lease failure"),
            "{last_error}"
        );
        let message = ran_out_message("run-1", failing_for, &last_error);
        assert!(
            message.contains(&format!("{failing_for:?}")),
            "the message has the duration: {message}"
        );
        assert!(
            message.contains("simulated acquire_lease failure"),
            "the message has the last error: {message}"
        );
    }

    #[test]
    fn a_takeover_while_renewals_fail_cancels_the_run_at_the_first_renewal_that_works() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let fast = Duration::from_millis(15);
        let (ctx, run_id) = leased_refresh_ctx(&persistence, 60, fast, fast);
        let cancellation = ctx.cancellation.clone();
        persistence.set_fail_acquire_lease(true);
        let refresh = std::thread::spawn(move || refresh_lease_loop(ctx));

        wait_until("2 renewals fail", || {
            persistence.failed_acquire_leases() >= 2
        });
        assert!(!cancellation.is_cancelled());
        // Another engine takes the run over, and the store works again.
        persistence.expire_and_steal_lease(&run_id, "thief");
        let stolen_at = std::time::Instant::now();
        persistence.set_fail_acquire_lease(false);

        let end = refresh.join().unwrap();
        assert!(matches!(end, RefreshEnd::Reclaimed), "{end:?}");
        assert!(matches!(
            cancellation.reason(),
            Some(CancellationReason::LeaseLost)
        ));
        assert!(
            stolen_at.elapsed() < Duration::from_secs(5),
            "cancelled at once, not when the 60 s lease runs out"
        );
    }

    #[test]
    fn a_stop_during_the_wait_between_tries_ends_the_thread_at_once() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let (ctx, _) = leased_refresh_ctx(
            &persistence,
            60,
            Duration::from_millis(10),
            Duration::from_secs(30),
        );
        let cancellation = ctx.cancellation.clone();
        let stop = Arc::clone(&ctx.stop);
        persistence.set_fail_acquire_lease(true);
        let refresh = std::thread::spawn(move || refresh_lease_loop(ctx));

        // The first renewal fails; the thread now waits 30 s before the next try.
        wait_until("a renewal fails", || {
            persistence.failed_acquire_leases() >= 1
        });
        let stopped_at = std::time::Instant::now();
        stop_refresh_thread(&stop, Some(refresh.thread()));
        let end = refresh.join().unwrap();

        assert!(
            stopped_at.elapsed() < Duration::from_secs(2),
            "the stop doesn't wait for the next try: {:?}",
            stopped_at.elapsed()
        );
        assert!(matches!(end, RefreshEnd::Stopped), "{end:?}");
        assert_eq!(persistence.failed_acquire_leases(), 1, "no further try");
        assert!(!cancellation.is_cancelled());
    }

    #[test]
    fn a_renewal_that_works_after_failing_renews_the_pool_place() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::pools::{enter_step, PoolConfig, StepPool, DEFAULT_AGENT_POOL};

        // The run holds a place in the agent pool.
        let pool_store: Arc<dyn runkon_pool::PoolStore> = Arc::new(
            runkon_pool::InMemoryPoolStore::new(vec![runkon_pool::PoolSpec::new("agent", 1)])
                .expect("valid specs"),
        );
        let mut state = make_bare_state("wf");
        // A shorter lease than the default, so a renewal moves the place's end.
        state.exec_config.lease_ttl_secs = 60;
        state
            .pools
            .set_config(Arc::new(PoolConfig::new(pool_store, DEFAULT_AGENT_POOL)));
        enter_step(&mut state, "a", StepPool::DeclaredOrAgent(None)).expect("granted");
        let place_until = |state: &crate::engine::ExecutionState| {
            state.pools.current_place().expect("a place").lease_until
        };
        let before = place_until(&state);

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let fast = Duration::from_millis(15);
        let (mut ctx, _) = leased_refresh_ctx(&persistence, 60, fast, fast);
        ctx.places = state.pools.renewer(60);
        let stop = Arc::clone(&ctx.stop);
        let cancellation = ctx.cancellation.clone();
        // The first two renewals fail; the place can only be renewed by a retry that works.
        persistence.fail_next_acquire_leases(2);
        let refresh = std::thread::spawn(move || refresh_lease_loop(ctx));

        wait_until("the place is renewed", || place_until(&state) > before);
        stop_refresh_thread(&stop, Some(refresh.thread()));
        let end = refresh.join().unwrap();

        assert_eq!(
            persistence.failed_acquire_leases(),
            2,
            "renewed after the failures"
        );
        assert!(matches!(end, RefreshEnd::Stopped), "{end:?}");
        assert!(!cancellation.is_cancelled());
    }

    // AC: stale generation on step write — when another engine steals the lease mid-run,
    // the next executor step write sees a generation mismatch, returns LeaseLost, and
    // the engine aborts cleanly without duplicate side effects.
    #[test]
    fn stale_generation_on_step_write_aborts_with_lease_lost() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::action_executor::{ActionOutput, ActionParams};
        use crate::traits::persistence::prelude::*;
        use std::sync::atomic::Ordering;
        use std::thread;
        use std::time::Duration;

        // Executor that signals when started, waits for proceed, then returns Ok.
        // The stealer steals the lease between started and proceed so the step
        // write (persist_completed_step) sees a stale generation.
        struct LatchedExecutor {
            started: Arc<AtomicBool>,
            proceed: Arc<AtomicBool>,
        }
        impl ActionExecutor for LatchedExecutor {
            fn name(&self) -> &str {
                "alpha"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                self.started.store(true, Ordering::SeqCst);
                while !self.proceed.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Ok(ActionOutput::default())
            }
        }

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);
        let run_id = run.id.clone();

        let started = Arc::new(AtomicBool::new(false));
        let proceed = Arc::new(AtomicBool::new(false));
        let started_clone = Arc::clone(&started);
        let proceed_clone = Arc::clone(&proceed);
        let persistence_clone = Arc::clone(&persistence);

        // Side thread: waits for the executor to start, steals the lease (bumps
        // generation), then lets the executor proceed so it tries to write the step.
        let stealer = thread::spawn(move || {
            while !started_clone.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
            persistence_clone.expire_and_steal_lease(&run_id, "thief-token");
            proceed_clone.store(true, Ordering::SeqCst);
        });

        let mut m = HashMap::new();
        m.insert(
            "alpha".to_string(),
            Box::new(LatchedExecutor {
                started: Arc::clone(&started),
                proceed: Arc::clone(&proceed),
            }) as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );

        let mut state = make_bare_state("wf");
        state.persistence = Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>;
        state.action_registry = Arc::new(ActionRegistry::new(m, None));
        state.workflow_run_id = run.id.clone();
        // Short refresh interval so the refresh thread also detects the steal quickly.
        state.exec_config.lease_refresh_interval = Duration::from_millis(15);

        let engine = FlowEngineBuilder::new().build().unwrap();
        let def = make_def("wf", vec![call_node("alpha")]);

        let result = engine.run(&def, &mut state);
        stealer.join().unwrap();

        assert!(
            matches!(
                result,
                Err(EngineError::Cancelled(CancellationReason::LeaseLost))
            ),
            "stale generation on step write should abort with LeaseLost; got {result:?}"
        );
    }

    // AC: cross-process cancel — is_run_cancelled returns true for Cancelling status.
    #[test]
    fn cross_process_cancel_via_db_poll() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::status::WorkflowRunStatus;
        use crate::traits::persistence::prelude::*;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);

        // Simulate cross-process cancel by directly writing Cancelling to DB.
        assert_eq!(
            persistence
                .update_run_status(
                    &run.id,
                    WorkflowRunStatus::Cancelling,
                    None,
                    None,
                    chrono::Utc::now()
                )
                .unwrap(),
            crate::traits::persistence::RunStatusWrite::Applied
        );

        // is_run_cancelled must return true for Cancelling status.
        assert!(
            persistence.is_run_cancelled(&run.id).unwrap(),
            "is_run_cancelled should return true when status is Cancelling"
        );
    }

    // ---------------------------------------------------------------------------
    // run_workflow / run_child entry-point tests (#32)
    // ---------------------------------------------------------------------------

    fn make_alpha_registry() -> Arc<ActionRegistry> {
        let mut m = HashMap::new();
        m.insert(
            "alpha".to_string(),
            Box::new(AlphaExecutor) as Box<dyn crate::traits::action_executor::ActionExecutor>,
        );
        Arc::new(ActionRegistry::new(m, None))
    }

    fn make_run_workflow_input(
        persistence: Arc<dyn crate::traits::persistence::WorkflowPersistence>,
        run_id: String,
    ) -> RunInput {
        use crate::traits::run_context::NoopRunContext;
        use crate::traits::script_env_provider::NoOpScriptEnvProvider;
        RunInput::new(
            persistence,
            run_id,
            "wf".to_string(),
            make_alpha_registry(),
            Arc::new(ItemProviderRegistry::new()),
            Arc::new(NoOpScriptEnvProvider),
            Arc::new(NoopRunContext::default()),
            CancellationToken::new(),
        )
    }

    #[test]
    fn run_workflow_acquires_lease_and_runs_to_completion() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::status::WorkflowRunStatus;
        use crate::traits::persistence::prelude::*;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);

        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .build()
            .unwrap();
        let def = make_def("wf", vec![call_node("alpha")]);

        let result = engine
            .run_workflow(
                &def,
                make_run_workflow_input(
                    Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>,
                    run.id.clone(),
                ),
            )
            .unwrap();

        assert!(result.all_succeeded, "run_workflow should succeed");
        let row = persistence.get_run(&run.id).unwrap().unwrap();
        assert_eq!(
            row.status,
            WorkflowRunStatus::Completed,
            "run should be Completed in persistence"
        );
    }

    #[test]
    fn run_workflow_does_not_inherit_lease_generation_some_zero() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::persistence::prelude::*;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run1 = make_test_run(&persistence);
        let run2 = make_test_run(&persistence);

        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .build()
            .unwrap();
        let def = make_def("wf", vec![call_node("alpha")]);

        // Neither call should panic with "lease_generation must be set after
        // FlowEngine::run/resume entry" — run_workflow starts with None.
        engine
            .run_workflow(
                &def,
                make_run_workflow_input(
                    Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>,
                    run1.id,
                ),
            )
            .unwrap();
        engine
            .run_workflow(
                &def,
                make_run_workflow_input(
                    Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>,
                    run2.id,
                ),
            )
            .unwrap();
    }

    #[test]
    fn run_child_passes_parent_ctx_inputs_through_when_no_override() {
        use crate::engine::ChildWorkflowContext;
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::persistence::prelude::*;
        use crate::traits::run_context::NoopRunContext;
        use crate::traits::script_env_provider::NoOpScriptEnvProvider;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);

        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .build()
            .unwrap();
        let def = make_def("wf", vec![call_node("alpha")]);

        let mut parent_inputs = HashMap::new();
        parent_inputs.insert("key".to_string(), "parent_value".to_string());

        let parent_ctx = ChildWorkflowContext {
            run_ctx: Arc::new(NoopRunContext::default()),
            extra_plugin_dirs: vec![],
            workflow_run_id: "parent-run-id".to_string(),
            model: None,
            exec_config: crate::types::WorkflowExecConfig::default(),
            inputs: parent_inputs,
            event_sinks: Arc::from(vec![]),
            held_pools: Vec::new(),
            never_suspend: false,
            gate_hold: Default::default(),
        };

        let result = engine
            .run_child(
                &def,
                ChildRunInput {
                    workflow_run_id: run.id.clone(),
                    persistence: Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>,
                    action_registry: make_alpha_registry(),
                    item_provider_registry: Arc::new(ItemProviderRegistry::new()),
                    script_env_provider: Arc::new(NoOpScriptEnvProvider),
                    child_runner: None,
                    schema_resolver: None,
                    as_identity: None,
                    depth: 1,
                    cancellation: CancellationToken::new(),
                    target_label: None,
                    triggered_by_hook: false,
                    inputs_override: None, // parent inputs flow through
                },
                &parent_ctx,
            )
            .unwrap();

        assert!(
            result.all_succeeded,
            "run_child with no inputs_override should succeed"
        );
    }

    #[test]
    fn run_child_inputs_override_replaces_parent_ctx_inputs() {
        use crate::engine::ChildWorkflowContext;
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::persistence::prelude::*;
        use crate::traits::run_context::NoopRunContext;
        use crate::traits::script_env_provider::NoOpScriptEnvProvider;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = make_test_run(&persistence);

        let engine = FlowEngineBuilder::new()
            .action(Box::new(AlphaExecutor))
            .build()
            .unwrap();
        let def = make_def("wf", vec![call_node("alpha")]);

        let mut parent_inputs = HashMap::new();
        parent_inputs.insert("key".to_string(), "parent_value".to_string());

        let parent_ctx = ChildWorkflowContext {
            run_ctx: Arc::new(NoopRunContext::default()),
            extra_plugin_dirs: vec![],
            workflow_run_id: "parent-run-id".to_string(),
            model: None,
            exec_config: crate::types::WorkflowExecConfig::default(),
            inputs: parent_inputs,
            event_sinks: Arc::from(vec![]),
            held_pools: Vec::new(),
            never_suspend: false,
            gate_hold: Default::default(),
        };

        let mut override_inputs = HashMap::new();
        override_inputs.insert("key".to_string(), "override_value".to_string());

        let result = engine
            .run_child(
                &def,
                ChildRunInput {
                    workflow_run_id: run.id.clone(),
                    persistence: Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>,
                    action_registry: make_alpha_registry(),
                    item_provider_registry: Arc::new(ItemProviderRegistry::new()),
                    script_env_provider: Arc::new(NoOpScriptEnvProvider),
                    child_runner: None,
                    schema_resolver: None,
                    as_identity: None,
                    depth: 1,
                    cancellation: CancellationToken::new(),
                    target_label: None,
                    triggered_by_hook: false,
                    inputs_override: Some(override_inputs), // override replaces parent inputs
                },
                &parent_ctx,
            )
            .unwrap();

        assert!(
            result.all_succeeded,
            "run_child with inputs_override should succeed"
        );
    }

    #[test]
    fn child_run_input_new_sets_required_fields_and_zeros_optional() {
        use crate::cancellation::CancellationToken;
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::action_executor::ActionRegistry;
        use crate::traits::item_provider::ItemProviderRegistry;
        use crate::traits::script_env_provider::NoOpScriptEnvProvider;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let action_registry = Arc::new(ActionRegistry::new(HashMap::new(), None));
        let item_provider_registry = Arc::new(ItemProviderRegistry::new());
        let script_env_provider = Arc::new(NoOpScriptEnvProvider);
        let cancellation = CancellationToken::new();

        let input = ChildRunInput::new(
            "run-child-1".to_string(),
            Arc::clone(&persistence) as Arc<dyn crate::traits::persistence::WorkflowPersistence>,
            Arc::clone(&action_registry),
            Arc::clone(&item_provider_registry),
            Arc::clone(&script_env_provider)
                as Arc<dyn crate::traits::script_env_provider::ScriptEnvProvider>,
            2,
            cancellation,
        );

        assert_eq!(input.workflow_run_id, "run-child-1");
        assert_eq!(input.depth, 2);
        assert!(input.child_runner.is_none());
        assert!(input.schema_resolver.is_none());
        assert!(input.as_identity.is_none());
        assert!(input.target_label.is_none());
        assert!(!input.triggered_by_hook);
        assert!(input.inputs_override.is_none());
    }

    #[test]
    fn run_input_new_sets_required_fields_and_zeros_optional() {
        use crate::cancellation::CancellationToken;
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::action_executor::ActionRegistry;
        use crate::traits::item_provider::ItemProviderRegistry;
        use crate::traits::run_context::NoopRunContext;
        use crate::traits::script_env_provider::NoOpScriptEnvProvider;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let action_registry = Arc::new(ActionRegistry::new(HashMap::new(), None));
        let item_provider_registry = Arc::new(ItemProviderRegistry::new());
        let script_env_provider = Arc::new(NoOpScriptEnvProvider);
        let run_ctx = Arc::new(NoopRunContext::default());
        let cancellation = CancellationToken::new();

        let input = RunInput::new(
            Arc::clone(&persistence) as Arc<dyn crate::traits::persistence::WorkflowPersistence>,
            "run-top-1".to_string(),
            "my-workflow".to_string(),
            Arc::clone(&action_registry),
            Arc::clone(&item_provider_registry),
            Arc::clone(&script_env_provider)
                as Arc<dyn crate::traits::script_env_provider::ScriptEnvProvider>,
            run_ctx as Arc<dyn crate::traits::run_context::RunContext>,
            cancellation,
        );

        assert_eq!(input.workflow_run_id, "run-top-1");
        assert_eq!(input.workflow_name, "my-workflow");
        assert!(input.extra_plugin_dirs.is_empty());
        assert!(input.model.is_none());
        assert!(input.inputs.is_empty());
        assert_eq!(input.parent_run_id, "");
        assert_eq!(input.depth, 0);
        assert!(input.target_label.is_none());
        assert!(input.default_as_identity.is_none());
        assert!(!input.triggered_by_hook);
        assert!(input.schema_resolver.is_none());
        assert!(input.child_runner.is_none());
        assert!(input.event_sinks.is_empty());
    }
}
