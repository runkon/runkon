//! Pool places at step boundaries, and suspending a run whose next pool is full (#284).
//!
//! Every check runs with runkon-pool's `InMemoryPoolStore`, and those of a pool's size at the
//! step boundary (#386) with its `SqlitePoolStore` too. The checks that suspend and resume a
//! run also run against both workflow backends (in-memory and SQLite), and so do those of the
//! `external` wait a step on an external pool records (#416). Pausing a run tree at its
//! next step (#447) runs against both workflow backends too.

mod common;

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

use runkon_flow::cancellation::CancellationToken;
use runkon_flow::dsl::{
    AgentRef, CallNode, CallWorkflowNode, ForEachNode, GateKind, GateNode, OnChildFail,
    OnChildStop, OnCycle, OnFail, ParallelNode, ScriptNode, WorkflowDef, WorkflowNode,
};
use runkon_flow::engine::{
    ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner, ExecutionState,
};
use runkon_flow::engine_error::{EngineError, Result as EngineResult};
use runkon_flow::events::EngineEvent;
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::test_helpers::{CountingPersistence, WaitWriteFault};
use runkon_flow::traits::action_executor::{
    ActionExecutor, ActionOutput, ActionParams, ActionRegistry, StepInfo,
};
use runkon_flow::traits::gate_resolver::{GateParams, GatePoll, GateResolver};
use runkon_flow::traits::item_provider::{FanOutItem, ItemProvider, ProviderInfo};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::{GateAnswer, GateStepInfo, NewRun, NewStep, StepUpdate};
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::traits::script_env_provider::NoOpScriptEnvProvider;
use runkon_flow::types::{
    GatePlace, NewRunWait, RunWaitKind, RunWaitRow, WaitingOn, WorkflowResult, WorkflowRun,
    NO_AGENT_POOL,
};
use runkon_flow::{
    CancellationReason, ChildRunInput, FlowEngine, FlowEngineBuilder, ItemProviderRegistry,
    LongToolCalls, RunCancellationCause, ToolCallReporter,
};
use runkon_pool::{
    Holder, InMemoryPoolStore, Place, PoolKey, PoolSpec, PoolStore, SchemaStore, SqlitePoolStore,
};

use common::{gate_node, make_def, make_def_with_always, ForwardSink, VecSink};

// ---------------------------------------------------------------------------
// Backends
// ---------------------------------------------------------------------------

fn memory() -> Arc<dyn WorkflowPersistence> {
    Arc::new(InMemoryWorkflowPersistence::new())
}

#[cfg(feature = "sqlite")]
fn sqlite() -> Arc<dyn WorkflowPersistence> {
    use runkon_flow::{create_canonical_schema, SqliteWorkflowPersistence};
    let conn = runkon_test_support::sql::memory_conn();
    conn.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
    create_canonical_schema(&conn).unwrap();
    Arc::new(SqliteWorkflowPersistence::from_shared_connection(Arc::new(
        Mutex::new(conn),
    )))
}

/// Run the check `$name(persistence)` once per workflow backend.
macro_rules! against_both_backends {
    ($($name:ident),* $(,)?) => {
        $(
            mod $name {
                #[test]
                fn memory() {
                    super::$name(super::memory());
                }
                #[cfg(feature = "sqlite")]
                #[test]
                fn sqlite() {
                    super::$name(super::sqlite());
                }
            }
        )*
    };
}

against_both_backends!(
    a_suspended_run_resumes_from_its_waiting_step,
    a_child_that_suspends_suspends_its_parent_and_resumes_with_it,
    a_foreach_lets_running_children_finish_then_suspends,
    a_resumed_foreach_starts_its_pending_items,
    a_resuming_root_gives_back_its_childs_place_when_its_own_pool_is_full,
    a_run_whose_gate_place_is_gone_suspends_at_the_step_after_the_gate,
    a_tree_resumed_at_an_open_gate_waits_there_and_not_for_the_gate_place,
    a_run_without_an_agent_pool_resumed_for_a_resource_goes_on_past_the_full_agent_pool,
    a_resume_past_a_block_with_a_skipped_call_takes_no_place_for_it,
    a_child_after_a_block_with_a_skipped_call_goes_on_at_its_first_grant,
    a_suspending_root_gives_back_its_childs_place_when_the_host_cleared_its_wait,
    a_suspending_root_gives_back_its_grandchilds_place,
    a_suspending_root_gives_back_its_childs_place_when_it_last_waited_for_its_own,
    a_suspending_run_leaves_the_place_of_an_unrelated_waiting_run,
    a_step_on_an_external_pool_records_an_external_wait_of_its_own,
    cancelling_a_run_on_an_external_pool_closes_its_wait,
    a_run_start_closes_an_external_wait_a_dead_engine_left_open,
    a_pause_during_a_step_lets_it_finish_and_a_resume_goes_on_from_the_next,
    a_pause_at_a_gate_takes_effect_at_once_and_an_answer_given_while_paused_is_honoured,
    a_pause_while_waiting_for_a_pool_place_takes_effect_at_once,
    a_pause_during_parallel_lets_the_running_branches_finish,
    a_pause_during_foreach_starts_no_further_item,
    a_pause_during_a_call_workflow_pauses_the_child_and_its_parent,
    a_pause_when_a_retry_is_due_keeps_the_attempt_count,
    a_pause_taken_back_before_it_took_effect_lets_the_run_go_on,
    the_always_block_is_not_paused,
);

// ---------------------------------------------------------------------------
// Pools
// ---------------------------------------------------------------------------

type Pools = Arc<dyn PoolStore>;

/// Makes a pool store with these pools and sizes.
type MakePools = fn(&[(&str, u32)]) -> Pools;

fn pool_specs(specs: &[(&str, u32)]) -> Vec<PoolSpec> {
    specs.iter().map(|(k, c)| PoolSpec::new(*k, *c)).collect()
}

fn pool_store(specs: &[(&str, u32)]) -> Pools {
    Arc::new(InMemoryPoolStore::new(pool_specs(specs)).expect("valid specs"))
}

fn sqlite_pool_store(specs: &[(&str, u32)]) -> Pools {
    let conn = runkon_test_support::sql::file_shared(Path::new(":memory:"));
    let store = SqlitePoolStore::open_checked(conn, pool_specs(specs)).expect("open");
    store.migrate().expect("migrate");
    Arc::new(store)
}

/// Run the check `$name(make_pools)` once per pool store.
macro_rules! against_both_pool_stores {
    ($($name:ident),* $(,)?) => {
        $(
            mod $name {
                #[test]
                fn memory() {
                    super::$name(super::pool_store);
                }
                #[test]
                fn sqlite() {
                    super::$name(super::sqlite_pool_store);
                }
            }
        )*
    };
}

against_both_pool_stores!(
    a_pool_set_to_0_during_a_step_holds_the_runs_next_step,
    of_three_runs_in_a_pool_lowered_to_2_exactly_one_gives_way,
    a_kept_place_is_not_given_to_a_waiting_run,
    a_raise_that_ended_no_longer_counts_at_the_next_step,
    the_place_names_the_step_that_runs,
    a_child_goes_on_under_its_parents_place_in_a_pool_set_to_0,
    an_always_step_waits_in_process_in_a_pool_set_to_0,
    a_gate_place_in_a_pool_set_to_0_goes_back_at_the_next_step,
    a_gate_place_is_kept_in_a_pool_set_to_0_while_a_sibling_works,
);

/// Set `pool`'s size, as a person does, with no time limit.
fn set_size(store: &Pools, pool: &str, size: u32) {
    store
        .set_capacity(&PoolKey::new(pool), size, None, chrono::Utc::now())
        .expect("set_capacity");
}

/// Take a place in `pool` for a holder outside the workflow, as another run would.
fn occupy(store: &Pools, pool: &str, holder: &str) -> Place {
    store
        .acquire(
            &PoolKey::new(pool),
            &Holder::run(holder, "elsewhere"),
            0,
            chrono::Duration::minutes(5),
            chrono::Utc::now(),
        )
        .expect("acquire")
        .expect("the pool has room")
}

/// Grant `pool`'s free places to the holders next in line, as a host's scheduler does.
fn grant(store: &Pools, pool: &str) -> Vec<Holder> {
    let key = PoolKey::new(pool);
    let holders = store
        .grantable(&key, chrono::Utc::now())
        .expect("grantable");
    for h in &holders {
        store
            .acquire(&key, h, 0, chrono::Duration::minutes(5), chrono::Utc::now())
            .expect("acquire")
            .expect("granted");
    }
    holders
}

/// Every place in every pool, as `(pool, holder id)`.
fn places(store: &Pools) -> Vec<(String, String)> {
    store
        .status(chrono::Utc::now())
        .expect("status")
        .into_iter()
        .flat_map(|p| p.places)
        .map(|p| (p.pool.to_string(), p.holder.id().to_string()))
        .collect()
}

fn waiters(store: &Pools, pool: &str) -> Vec<runkon_pool::Waiter> {
    store
        .status(chrono::Utc::now())
        .expect("status")
        .into_iter()
        .filter(|p| p.pool.as_str() == pool)
        .flat_map(|p| p.waiters)
        .collect()
}

// ---------------------------------------------------------------------------
// The probe executor: every `call` step records the places held while it runs
// ---------------------------------------------------------------------------

/// What one `call` step saw: its name and every place in the store.
#[derive(Clone, Debug)]
struct Seen {
    name: String,
    places: Vec<Place>,
}

/// What a step does while it runs; it is given the step's `item.id` input, or `""`.
type Hook = Arc<dyn Fn(&str) + Send + Sync>;

#[derive(Clone)]
struct Probe {
    store: Pools,
    seen: Arc<Mutex<Vec<Seen>>>,
    /// A run the `cancel` step marks `cancelling`, as a host does.
    persistence: Arc<Mutex<Option<Arc<dyn WorkflowPersistence>>>>,
    cancel_run: Arc<Mutex<Option<String>>>,
    hooks: Arc<Mutex<HashMap<String, Hook>>>,
    /// The tool-call reporter each step was given, by step name.
    reporters: Arc<Mutex<HashMap<String, Option<ToolCallReporter>>>>,
}

impl Probe {
    fn new(store: &Pools) -> Self {
        Self {
            store: Arc::clone(store),
            seen: Arc::default(),
            persistence: Arc::default(),
            cancel_run: Arc::default(),
            hooks: Arc::default(),
            reporters: Arc::default(),
        }
    }

    /// The tool-call reporter the step `name` was given, once it ran.
    fn reporter(&self, name: &str) -> Option<ToolCallReporter> {
        self.reporters
            .lock()
            .unwrap()
            .get(name)
            .cloned()
            .expect("the step ran")
    }

    /// Call `hook` in each step `name`, after the step has noted the places.
    fn during(&self, name: &str, hook: impl Fn(&str) + Send + Sync + 'static) {
        let hook: Hook = Arc::new(hook);
        self.hooks.lock().unwrap().insert(name.to_string(), hook);
    }

    fn seen(&self, name: &str) -> Vec<Seen> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|s| s.name == name)
            .cloned()
            .collect()
    }

    fn snapshot(&self) -> Vec<Place> {
        self.store
            .status(chrono::Utc::now())
            .expect("status")
            .into_iter()
            .flat_map(|p| p.places)
            .collect()
    }
}

impl ActionExecutor for Probe {
    fn name(&self) -> &str {
        "probe"
    }

    fn execute(
        &self,
        _ctx: &dyn RunContext,
        _info: &StepInfo,
        params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        let reporter = params.extensions.get::<ToolCallReporter>();
        self.reporters
            .lock()
            .unwrap()
            .insert(params.name.clone(), reporter.map(|r| (*r).clone()));
        if params.name == "delay" && params.inputs.get("item.id").map(String::as_str) == Some("i2")
        {
            std::thread::sleep(Duration::from_millis(300));
        }
        if params.name == "slow" {
            self.seen.lock().unwrap().push(Seen {
                name: "slow:start".into(),
                places: self.snapshot(),
            });
            std::thread::sleep(Duration::from_millis(600));
        }
        self.seen.lock().unwrap().push(Seen {
            name: params.name.clone(),
            places: self.snapshot(),
        });
        let hook = self.hooks.lock().unwrap().get(&params.name).cloned();
        if let Some(hook) = hook {
            hook(params.inputs.get("item.id").map_or("", String::as_str));
        }
        if params.name == "reap" {
            // The run "dies" here as far as the pool knows: reaping after its lease would
            // have run out frees its place.
            let lease_until = self
                .snapshot()
                .iter()
                .map(|p| p.lease_until)
                .max()
                .expect("the step holds a place");
            let reaped = self
                .store
                .reap_expired(lease_until + chrono::Duration::seconds(1))
                .expect("reap");
            assert_eq!(
                reaped.len(),
                1,
                "the run's place is reaped once its lease runs out"
            );
        }
        if params.name == "outsider_joins" {
            // Another holder gets in the agent pool's line, ahead of this run's children.
            let place = self
                .store
                .acquire(
                    &PoolKey::new("agent"),
                    &Holder::run("outsider", "elsewhere"),
                    -1,
                    chrono::Duration::minutes(5),
                    chrono::Utc::now(),
                )
                .expect("acquire");
            assert!(place.is_none(), "the block holds the only place");
        }
        if params.name == "cancel" {
            let p = self
                .persistence
                .lock()
                .unwrap()
                .clone()
                .expect("persistence");
            let run = self
                .cancel_run
                .lock()
                .unwrap()
                .clone()
                .expect("run to cancel");
            let write = p
                .update_run_status(
                    &run,
                    WorkflowRunStatus::Cancelling,
                    None,
                    None,
                    chrono::Utc::now(),
                )
                .expect("mark cancelling");
            assert_eq!(
                write,
                runkon_flow::traits::persistence::RunStatusWrite::Applied
            );
        }
        if params.name == "fail_i1"
            && params.inputs.get("item.id").map(String::as_str) == Some("i1")
        {
            return Err(EngineError::Workflow("intentional failure".into()));
        }
        if params.name == "fail" {
            return Err(EngineError::Workflow("intentional failure".into()));
        }
        Ok(ActionOutput::default())
    }
}

// ---------------------------------------------------------------------------
// Workflows
// ---------------------------------------------------------------------------

fn call(name: &str, resource: Option<&str>) -> WorkflowNode {
    WorkflowNode::Call(CallNode {
        optional: false,
        agent: AgentRef::Name(name.to_string()),
        retries: 0,
        on_fail: None,
        output: None,
        with: vec![],
        as_identity: None,
        plugin_dirs: vec![],
        timeout: None,
        max_turns: None,
        require_output: None,
        resource: resource.map(str::to_string),
    })
}

fn script(name: &str, run: &str, resource: Option<&str>) -> WorkflowNode {
    WorkflowNode::Script(ScriptNode {
        name: name.to_string(),
        run: run.to_string(),
        env: HashMap::new(),
        timeout: None,
        retries: 0,
        on_fail: None,
        as_identity: None,
        resource: resource.map(str::to_string),
    })
}

/// A script that appends a line to `file`, to count how often it ran.
fn count_into(name: &str, file: &Path) -> WorkflowNode {
    script(name, &format!("echo ran >> '{}'", file.display()), None)
}

fn line_count(file: &Path) -> usize {
    std::fs::read_to_string(file)
        .map(|s| s.lines().count())
        .unwrap_or(0)
}

fn call_wf(name: &str, resource: Option<&str>) -> WorkflowNode {
    WorkflowNode::CallWorkflow(CallWorkflowNode {
        optional: false,
        workflow: name.to_string(),
        inputs: HashMap::new(),
        retries: 0,
        on_fail: None,
        as_identity: None,
        on_child_stop: OnChildStop::Stop,
        resource: resource.map(str::to_string),
    })
}

fn parallel(calls: &[&str], resource: Option<&str>) -> WorkflowNode {
    WorkflowNode::Parallel(ParallelNode {
        fail_fast: true,
        min_success: None,
        calls: calls
            .iter()
            .map(|c| AgentRef::Name(c.to_string()))
            .collect(),
        output: None,
        call_outputs: HashMap::new(),
        with: vec![],
        call_with: HashMap::new(),
        call_if: HashMap::new(),
        call_retries: HashMap::new(),
        call_require_output: HashMap::new(),
        resource: resource.map(str::to_string),
    })
}

/// [`parallel`] in the agent pool, where each call in `skipped` has an `if` that is never met.
fn parallel_skipping(calls: &[&str], skipped: &[&str]) -> WorkflowNode {
    let WorkflowNode::Parallel(mut node) = parallel(calls, None) else {
        unreachable!("parallel() builds a parallel node");
    };
    for (i, call) in calls.iter().enumerate() {
        if skipped.contains(call) {
            let unmet = ("no_such_step".to_string(), "marker".to_string());
            node.call_if.insert(i.to_string(), unmet);
        }
    }
    WorkflowNode::Parallel(node)
}

fn foreach(workflow: &str, max_parallel: u32, resource: Option<&str>) -> WorkflowNode {
    WorkflowNode::ForEach(ForEachNode {
        name: "items".to_string(),
        over: "items".to_string(),
        scope: None,
        filter: HashMap::new(),
        ordered: false,
        on_cycle: OnCycle::Fail,
        max_parallel,
        workflow: workflow.to_string(),
        inputs: HashMap::new(),
        on_child_fail: OnChildFail::Continue,
        resource: resource.map(str::to_string),
    })
}

/// Items `(item_id, item_ref)` for a `foreach`.
struct Items(Vec<(&'static str, &'static str)>);

impl ItemProvider for Items {
    fn name(&self) -> &str {
        "items"
    }

    fn items(
        &self,
        _ctx: &dyn RunContext,
        _info: &ProviderInfo,
        _scope: Option<&dyn std::any::Any>,
        _filter: &HashMap<String, String>,
    ) -> Result<Vec<FanOutItem>, EngineError> {
        Ok(self
            .0
            .iter()
            .map(|(id, r)| FanOutItem {
                item_type: "item".to_string(),
                item_id: id.to_string(),
                item_ref: r.to_string(),
                context: HashMap::new(),
            })
            .collect())
    }
}

/// Lets a `human_review` gate validate; only a manual decision releases it.
struct PendingReview;

impl GateResolver for PendingReview {
    fn gate_kind(&self) -> GateKind {
        GateKind::HumanReview
    }

    fn poll(
        &self,
        _run_id: &str,
        _params: &GateParams,
        _ctx: &dyn RunContext,
    ) -> Result<GatePoll, EngineError> {
        Ok(GatePoll::Pending)
    }
}

// ---------------------------------------------------------------------------
// Harness: an engine with a pool store, and a child runner that uses it
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Harness {
    engine: Arc<FlowEngine>,
    persistence: Arc<dyn WorkflowPersistence>,
    probe: Probe,
    events: Arc<VecSink>,
    defs: Arc<HashMap<String, WorkflowDef>>,
    items: Arc<Vec<(&'static str, &'static str)>>,
    exec: runkon_flow::types::WorkflowExecConfig,
    /// How many child runs `execute_child` created.
    child_starts: Arc<AtomicUsize>,
    /// Each child run's inputs: the store keeps none, so a host passes them on resume.
    child_inputs: Arc<Mutex<HashMap<String, HashMap<String, String>>>>,
}

impl Harness {
    fn new(persistence: Arc<dyn WorkflowPersistence>, store: &Pools, defs: &[WorkflowDef]) -> Self {
        let probe = Probe::new(store);
        *probe.persistence.lock().unwrap() = Some(Arc::clone(&persistence));
        let events = VecSink::new();
        Self {
            engine: Arc::new(
                FlowEngineBuilder::new()
                    .pool_store(Arc::clone(store))
                    .gate_resolver(PendingReview)
                    .event_sink(Box::new(ForwardSink(Arc::clone(&events))))
                    .build()
                    .expect("engine"),
            ),
            persistence,
            probe,
            events,
            defs: Arc::new(defs.iter().map(|d| (d.name.clone(), d.clone())).collect()),
            items: Arc::new(vec![]),
            exec: runkon_flow::types::WorkflowExecConfig {
                poll_interval: Duration::from_millis(20),
                ..Default::default()
            },
            child_starts: Arc::default(),
            child_inputs: Arc::default(),
        }
    }

    fn without_pools(mut self) -> Self {
        self.engine = Arc::new(FlowEngineBuilder::new().build().expect("engine"));
        self
    }

    fn with_items(mut self, items: Vec<(&'static str, &'static str)>) -> Self {
        self.items = Arc::new(items);
        self
    }

    fn actions(&self) -> Arc<ActionRegistry> {
        Arc::new(ActionRegistry::from_executors(
            HashMap::new(),
            // The engine's fallback executor, so any `call` name runs the probe.
            Some(Box::new(self.probe.clone())),
        ))
    }

    fn providers(&self) -> Arc<ItemProviderRegistry> {
        let mut reg = ItemProviderRegistry::new();
        reg.register(Items(self.items.as_ref().clone()));
        Arc::new(reg)
    }

    fn new_run(&self, workflow_name: &str, parent: Option<&str>) -> WorkflowRun {
        self.persistence
            .create_run(
                NewRun {
                    workflow_name: workflow_name.to_string(),
                    parent_run_id: parent.unwrap_or_default().to_string(),
                    parent_workflow_run_id: parent.map(str::to_string),
                    dry_run: false,
                    trigger: "test".to_string(),
                    definition_snapshot: None,
                },
                chrono::Utc::now(),
            )
            .expect("create_run")
    }

    fn state(&self, run_id: &str, workflow_name: &str) -> ExecutionState {
        let mut state = runkon_flow::test_helpers::make_test_execution_state(
            Arc::clone(&self.persistence),
            run_id.to_string(),
        );
        state.action_registry = self.actions();
        state.registry = self.providers();
        state.workflow_name = workflow_name.to_string();
        state.exec_config = self.exec.clone();
        state.child_runner = Some(Arc::new(self.clone()));
        state
    }

    /// Start `def` as a new top-level run.
    fn start(&self, def: &WorkflowDef) -> (String, WorkflowResult) {
        let run = self.new_run(&def.name, None);
        let mut state = self.state(&run.id, &def.name);
        let result = self
            .engine
            .run(def, &mut state)
            .expect("run returns a result");
        (run.id, result)
    }

    /// Resume the top-level run `run_id` of `def`.
    fn resume(&self, def: &WorkflowDef, run_id: &str) -> WorkflowResult {
        let mut state = self.state(run_id, &def.name);
        self.engine
            .resume(def, &mut state)
            .expect("resume returns a result")
    }

    fn run(&self, run_id: &str) -> WorkflowRun {
        self.persistence
            .get_run(run_id)
            .expect("get_run")
            .expect("run exists")
    }

    /// Every `RunSuspended` event, as `(run id, pool, step)`.
    fn suspended_events(&self) -> Vec<(String, String, String)> {
        self.events
            .collected()
            .into_iter()
            .filter_map(|e| match e.event {
                EngineEvent::RunSuspended { run_id, pool, step } => {
                    Some((run_id, pool.to_string(), step))
                }
                _ => None,
            })
            .collect()
    }

    fn steps(&self, run_id: &str) -> Vec<runkon_flow::types::WorkflowRunStep> {
        self.persistence.get_steps(run_id).expect("steps")
    }
}

impl ChildWorkflowRunner for Harness {
    fn execute_child(
        &self,
        workflow_name: &str,
        parent_ctx: &ChildWorkflowContext,
        params: ChildWorkflowInput,
    ) -> EngineResult<WorkflowResult> {
        let def = self.defs.get(workflow_name).expect("unknown child def");
        self.child_starts.fetch_add(1, Ordering::SeqCst);
        let child = self.new_run(workflow_name, Some(&parent_ctx.workflow_run_id));
        let mut input = ChildRunInput::new(
            child.id,
            Arc::clone(&self.persistence),
            self.actions(),
            self.providers(),
            Arc::new(NoOpScriptEnvProvider),
            params.depth,
            params.cancellation,
        );
        input.child_runner = Some(Arc::new(self.clone()));
        self.child_inputs
            .lock()
            .unwrap()
            .insert(input.workflow_run_id.clone(), params.inputs.clone());
        input.inputs_override = Some(params.inputs);
        self.engine.run_child(def, input, parent_ctx)
    }

    fn resume_child(
        &self,
        workflow_run_id: &str,
        _model: Option<&str>,
        parent_ctx: &ChildWorkflowContext,
    ) -> EngineResult<WorkflowResult> {
        let run = self.run(workflow_run_id);
        let def = self
            .defs
            .get(&run.workflow_name)
            .expect("unknown child def");
        let mut state = self.state(workflow_run_id, &run.workflow_name);
        state.parent_run_id = parent_ctx.workflow_run_id.clone();
        state.inputs = self
            .child_inputs
            .lock()
            .unwrap()
            .get(workflow_run_id)
            .cloned()
            .unwrap_or_default();
        state.exec_config = parent_ctx.exec_config.clone();
        self.engine.resume_child(def, &mut state, parent_ctx)
    }

    fn find_resumable_child(
        &self,
        parent_run_id: &str,
        workflow_name: &str,
    ) -> EngineResult<Option<WorkflowRun>> {
        let step_name = format!("workflow:{workflow_name}");
        let latest = self
            .persistence
            .get_steps(parent_run_id)?
            .into_iter()
            .filter(|s| s.step_name == step_name)
            .filter_map(|s| s.child_run_id)
            .next_back();
        match latest {
            Some(id) => self.persistence.get_run(&id),
            None => Ok(None),
        }
    }
}

fn holders_of(seen: &Seen, pool: &str) -> Vec<String> {
    seen.places
        .iter()
        .filter(|p| p.pool.as_str() == pool)
        .map(|p| p.holder.id().to_string())
        .collect()
}

// ---------------------------------------------------------------------------
// The step boundary
// ---------------------------------------------------------------------------

#[test]
fn the_boundary_keeps_releases_and_swaps_the_runs_place() {
    let store = pool_store(&[("agent", 1), ("x", 1), ("y", 1)]);
    let def = make_def(
        "wf",
        vec![
            call("a", Some("x")),
            call("b", Some("x")),
            script("s", "true", None),
            call("c", Some("y")),
            call("d", None),
        ],
    );
    let h = Harness::new(memory(), &store, &[]);
    let (run_id, result) = h.start(&def);
    assert!(result.all_succeeded && result.suspended.is_none());

    let a = &h.probe.seen("a")[0];
    let b = &h.probe.seen("b")[0];
    assert_eq!(holders_of(a, "x"), vec![run_id.clone()]);
    // Consecutive steps on one pool share one place: the same token.
    let token = |s: &Seen| {
        s.places
            .iter()
            .find(|p| p.pool.as_str() == "x")
            .map(|p| p.token.clone())
    };
    assert_eq!(token(a), token(b), "b keeps a's place");
    // The script (no resource) released x; c took y.
    let c = &h.probe.seen("c")[0];
    assert!(holders_of(c, "x").is_empty());
    assert_eq!(holders_of(c, "y"), vec![run_id.clone()]);
    // A call with no resource takes the agent pool, after releasing y.
    let d = &h.probe.seen("d")[0];
    assert!(holders_of(d, "y").is_empty());
    assert_eq!(holders_of(d, "agent"), vec![run_id]);
    // The run released its place when it ended.
    assert!(places(&store).is_empty());
}

#[test]
fn a_script_with_no_resource_takes_no_place() {
    // The agent pool has no room at all, and the script still runs.
    let store = pool_store(&[("agent", 0)]);
    let def = make_def("wf", vec![script("s", "true", None)]);
    let h = Harness::new(memory(), &store, &[]);
    let (_, result) = h.start(&def);
    assert!(result.all_succeeded && result.suspended.is_none());
    assert!(waiters(&store, "agent").is_empty());
}

#[test]
fn a_templated_resource_uses_the_runs_inputs() {
    let store = pool_store(&[("agent", 1), ("merge:*", 1)]);
    let def = make_def("wf", vec![call("m", Some("merge:{{repo}}"))]);
    let h = Harness::new(memory(), &store, &[]);
    let run = h.new_run("wf", None);
    let mut state = h.state(&run.id, "wf");
    state.inputs.insert("repo".into(), "r1".into());
    let result = h.engine.run(&def, &mut state).expect("run");
    assert!(result.all_succeeded);
    assert_eq!(holders_of(&h.probe.seen("m")[0], "merge:r1"), vec![run.id]);
}

// ---------------------------------------------------------------------------
// Suspending and resuming
// ---------------------------------------------------------------------------

fn a_suspended_run_resumes_from_its_waiting_step(p: Arc<dyn WorkflowPersistence>) {
    let dir = tempfile::tempdir().unwrap();
    let before = dir.path().join("before");
    let after = dir.path().join("after");
    let always = dir.path().join("always");
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    let blocker = occupy(&store, "x", "other-run");
    let def = make_def_with_always(
        "wf",
        vec![
            count_into("before", &before),
            call("a", Some("x")),
            count_into("after", &after),
        ],
        vec![count_into("always", &always)],
    );
    let h = Harness::new(p, &store, &[]);
    let (run_id, result) = h.start(&def);

    // Suspended, not ended.
    let suspension = result.suspended.clone().expect("the run suspended");
    assert!(!result.all_succeeded);
    assert_eq!(suspension.run_id, run_id);
    assert_eq!(suspension.pool().expect("a pool suspension").as_str(), "x");
    assert_eq!(suspension.step, "a");
    let run = h.run(&run_id);
    assert_eq!(run.status, WorkflowRunStatus::Waiting);
    match run.waiting_on.expect("waiting on the pool") {
        WaitingOn::Resource {
            run_id: waiter,
            pool,
            step,
            ..
        } => {
            assert_eq!(waiter, run_id);
            assert_eq!(pool.as_str(), "x");
            assert_eq!(step, "a");
        }
        other => panic!("expected a Resource wait, got {other:?}"),
    }
    assert!(run.owner_token.is_none(), "the lease is released");
    assert_eq!(line_count(&always), 0, "always does not run on suspend");
    assert_eq!(line_count(&after), 0);
    let w = waiters(&store, "x");
    assert_eq!(w.len(), 1);
    assert_eq!(w[0].holder.id(), run_id);
    assert_eq!(w[0].priority, 0, "priority defaults to 0");
    assert!(h.probe.seen("a").is_empty());

    // The scheduler grants the place, and the host resumes the run.
    assert!(store.release(&blocker).unwrap().is_applied());
    assert_eq!(grant(&store, "x"), vec![Holder::run(run_id.clone(), "a")]);
    let resumed = h.resume(&def, &run_id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(h.run(&run_id).status, WorkflowRunStatus::Completed);
    assert_eq!(line_count(&before), 1, "a completed step is not run again");
    assert_eq!(line_count(&after), 1);
    assert_eq!(line_count(&always), 1);
    assert_eq!(holders_of(&h.probe.seen("a")[0], "x"), vec![run_id]);
    assert!(places(&store).is_empty());
}

#[test]
fn a_run_with_room_goes_on_in_the_same_process() {
    let store = pool_store(&[("agent", 1), ("x", 2)]);
    occupy(&store, "x", "other-run");
    let def = make_def("wf", vec![call("a", Some("x"))]);
    let h = Harness::new(memory(), &store, &[]);
    let (_, result) = h.start(&def);
    assert!(result.all_succeeded && result.suspended.is_none());
}

#[test]
fn the_runs_priority_goes_to_acquire() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    occupy(&store, "x", "other-run");
    let def = make_def("wf", vec![call("a", Some("x"))]);
    let mut h = Harness::new(memory(), &store, &[]);
    h.exec.pool_priority = 5;
    let (_, result) = h.start(&def);
    assert!(result.suspended.is_some());
    assert_eq!(waiters(&store, "x")[0].priority, 5);
}

// ---------------------------------------------------------------------------
// Places are renewed and released on every ending
// ---------------------------------------------------------------------------

#[test]
fn places_are_released_on_every_ending() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);

    // Failed.
    let h = Harness::new(memory(), &store, &[]);
    let (run_id, result) = h.start(&make_def("wf", vec![call("fail", Some("x"))]));
    assert!(!result.all_succeeded && result.suspended.is_none());
    assert_eq!(h.run(&run_id).status, WorkflowRunStatus::Failed);
    assert!(places(&store).is_empty());

    // Stopped.
    let h = Harness::new(memory(), &store, &[]);
    let stop = script("stop", "echo 'FLOW_STOP: not ready' >&2; exit 1", None);
    let (run_id, _) = h.start(&make_def("wf", vec![call("a", Some("x")), stop]));
    assert_eq!(h.run(&run_id).status, WorkflowRunStatus::Stopped);
    assert!(places(&store).is_empty());

    // Stopped while holding the place (the stop runs in a script on the same pool).
    let h = Harness::new(memory(), &store, &[]);
    let stop = script("stop", "echo 'FLOW_STOP: not ready' >&2; exit 1", Some("x"));
    let (run_id, _) = h.start(&make_def("wf", vec![stop]));
    assert_eq!(h.run(&run_id).status, WorkflowRunStatus::Stopped);
    assert!(places(&store).is_empty());

    // Cancelled: a host marks the run cancelling while a step holds the place.
    let h = Harness::new(memory(), &store, &[]);
    let def = make_def("wf", vec![call("cancel", Some("x"))]);
    let run = h.new_run("wf", None);
    *h.probe.cancel_run.lock().unwrap() = Some(run.id.clone());
    let mut state = h.state(&run.id, "wf");
    let _ = h.engine.run(&def, &mut state);
    assert_eq!(h.run(&run.id).status, WorkflowRunStatus::Cancelled);
    assert_eq!(holders_of(&h.probe.seen("cancel")[0], "x"), vec![run.id]);
    assert!(places(&store).is_empty());
}

#[test]
fn the_place_is_renewed_with_the_run_lease() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    let mut h = Harness::new(memory(), &store, &[]);
    h.exec.lease_ttl_secs = 30;
    h.exec.lease_refresh_interval = Duration::from_millis(100);
    let (_, result) = h.start(&make_def("wf", vec![call("slow", Some("x"))]));
    assert!(result.all_succeeded);
    let lease = |name: &str| {
        h.probe.seen(name)[0]
            .places
            .iter()
            .find(|p| p.pool.as_str() == "x")
            .expect("x is held")
            .lease_until
    };
    assert!(
        lease("slow") > lease("slow:start"),
        "the refresh renewed the place"
    );
}

#[test]
fn a_dead_runs_place_is_reaped_after_its_lease() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    let mut h = Harness::new(memory(), &store, &[]);
    h.exec.lease_ttl_secs = 30;
    let (_, result) = h.start(&make_def("wf", vec![call("reap", Some("x"))]));
    // The probe asserted the place was reaped; the run's own release then finds it gone.
    assert!(result.all_succeeded);
    let seen = &h.probe.seen("reap")[0];
    let place = seen.places.iter().find(|p| p.pool.as_str() == "x").unwrap();
    let ttl = place.lease_until - chrono::Utc::now();
    assert!(
        ttl <= chrono::Duration::seconds(31),
        "the place lease is the run's lease TTL"
    );
    assert!(places(&store).is_empty());
}

// ---------------------------------------------------------------------------
// Blocks
// ---------------------------------------------------------------------------

#[test]
fn a_parallel_block_holds_one_place_in_its_pool_or_the_agent_pool() {
    let store = pool_store(&[("agent", 1), ("sim", 1)]);
    let h = Harness::new(memory(), &store, &[]);
    let (run_id, result) = h.start(&make_def("wf", vec![parallel(&["p1", "p2"], Some("sim"))]));
    assert!(result.all_succeeded);
    for name in ["p1", "p2"] {
        let seen = &h.probe.seen(name)[0];
        assert_eq!(holders_of(seen, "sim"), vec![run_id.clone()], "{name}");
        assert!(holders_of(seen, "agent").is_empty(), "{name}");
    }

    let h = Harness::new(memory(), &store, &[]);
    let (run_id, result) = h.start(&make_def("wf", vec![parallel(&["q1", "q2"], None)]));
    assert!(result.all_succeeded);
    for name in ["q1", "q2"] {
        assert_eq!(
            holders_of(&h.probe.seen(name)[0], "agent"),
            vec![run_id.clone()]
        );
    }
    assert!(places(&store).is_empty());
}

#[test]
fn a_parallel_block_whose_calls_are_all_skipped_takes_no_place() {
    let store = pool_store(&[("agent", 1)]);
    occupy(&store, "agent", "other-run");
    let h = Harness::new(memory(), &store, &[]);
    let def = make_def("wf", vec![parallel_skipping(&["s1", "s2"], &["s1", "s2"])]);
    let (run_id, result) = h.start(&def);

    assert!(result.all_succeeded && result.suspended.is_none());
    assert!(waiters(&store, "agent").is_empty(), "it never asked");
    assert_eq!(
        places(&store),
        vec![("agent".to_string(), "other-run".to_string())]
    );
    let rows: Vec<_> = h
        .steps(&run_id)
        .into_iter()
        .map(|s| (s.step_name, s.status))
        .collect();
    assert_eq!(
        rows,
        vec![
            ("s1".to_string(), WorkflowStepStatus::Skipped),
            ("s2".to_string(), WorkflowStepStatus::Skipped),
        ]
    );
}

#[test]
fn a_parallel_block_with_one_call_to_run_takes_one_place() {
    let store = pool_store(&[("agent", 2)]);
    let h = Harness::new(memory(), &store, &[]);
    let (run_id, result) = h.start(&make_def(
        "wf",
        vec![parallel_skipping(&["skipped", "p1"], &["skipped"])],
    ));
    assert!(result.all_succeeded);
    assert_eq!(holders_of(&h.probe.seen("p1")[0], "agent"), vec![run_id]);
    assert!(h.probe.seen("skipped").is_empty());
    assert!(places(&store).is_empty());
}

fn a_resume_past_a_block_with_a_skipped_call_takes_no_place_for_it(
    p: Arc<dyn WorkflowPersistence>,
) {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    let x_blocker = occupy(&store, "x", "other-x");
    let h = Harness::new(p, &store, &[]);
    let def = make_def(
        "wf",
        vec![
            parallel_skipping(&["p1", "skipped"], &["skipped"]),
            call("b", Some("x")),
        ],
    );
    let (run_id, result) = h.start(&def);
    assert_eq!(result.suspended.expect("suspended at b").step, "b");

    // The agent pool is full when the run resumes past the block.
    occupy(&store, "agent", "other-agent");
    assert!(store.release(&x_blocker).unwrap().is_applied());
    assert_eq!(grant(&store, "x"), vec![Holder::run(run_id.clone(), "b")]);
    let resumed = h.resume(&def, &run_id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert!(waiters(&store, "agent").is_empty(), "the block never asked");
    assert_eq!(h.probe.seen("p1").len(), 1, "p1 is not run again");
    assert_eq!(h.probe.seen("b").len(), 1);
    assert_eq!(
        places(&store),
        vec![("agent".to_string(), "other-agent".to_string())]
    );
}

fn a_child_after_a_block_with_a_skipped_call_goes_on_at_its_first_grant(
    p: Arc<dyn WorkflowPersistence>,
) {
    let store = pool_store(&[("agent", 1)]);
    let child = make_def("child", vec![call("a", None)]);
    let parent = make_def(
        "wf",
        vec![
            parallel_skipping(&["outsider_joins", "skipped"], &["skipped"]),
            call_wf("child", None),
        ],
    );
    let h = Harness::new(p, &store, &[child]);
    // The outsider joins the line while the block runs, so the child has to wait.
    let (run_id, result) = h.start(&parent);
    let child_id = result.suspended.expect("the child suspended").run_id;
    assert_ne!(child_id, run_id);

    assert_eq!(
        grant(&store, "agent"),
        vec![Holder::run("outsider", "elsewhere")]
    );
    let outsider = h.probe.snapshot().remove(0);
    assert!(store.release(&outsider).unwrap().is_applied());
    assert_eq!(
        grant(&store, "agent"),
        vec![Holder::run(child_id.clone(), "a")]
    );

    let resumed = h.resume(&parent, &run_id);
    assert!(
        resumed.all_succeeded && resumed.suspended.is_none(),
        "the finished block doesn't ask for the child's place"
    );
    assert_eq!(holders_of(&h.probe.seen("a")[0], "agent"), vec![child_id]);
    assert!(places(&store).is_empty());
    assert!(waiters(&store, "agent").is_empty());
}

#[test]
fn a_foreach_with_a_resource_shares_its_place_with_its_children() {
    let store = pool_store(&[("agent", 4), ("lane", 1)]);
    let child = make_def("child", vec![call("work", Some("lane"))]);
    let h = Harness::new(memory(), &store, &[child]).with_items(vec![("i1", "a"), ("i2", "b")]);
    let (run_id, result) = h.start(&make_def("wf", vec![foreach("child", 2, Some("lane"))]));
    assert!(
        result.all_succeeded,
        "a capacity-1 pool held by the parent never blocks a child"
    );
    let seen = h.probe.seen("work");
    assert_eq!(seen.len(), 2);
    for s in &seen {
        assert_eq!(holders_of(s, "lane"), vec![run_id.clone()]);
    }
}

#[test]
fn a_foreach_with_no_resource_takes_no_place_and_its_children_take_their_own() {
    let store = pool_store(&[("agent", 4)]);
    let child = make_def("child", vec![call("work", None)]);
    let h = Harness::new(memory(), &store, &[child]).with_items(vec![("i1", "a")]);
    let (run_id, result) = h.start(&make_def("wf", vec![foreach("child", 1, None)]));
    assert!(result.all_succeeded);
    let seen = &h.probe.seen("work")[0];
    let agent = holders_of(seen, "agent");
    assert_eq!(agent.len(), 1);
    assert_ne!(agent[0], run_id, "the child holds its own agent place");
}

#[test]
fn a_child_uses_the_place_its_parent_holds() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    let child = make_def("child", vec![call("a", Some("x"))]);
    let h = Harness::new(memory(), &store, &[child]);
    let (run_id, result) = h.start(&make_def("wf", vec![call_wf("child", Some("x"))]));
    assert!(result.all_succeeded && result.suspended.is_none());
    assert_eq!(holders_of(&h.probe.seen("a")[0], "x"), vec![run_id]);
    assert!(places(&store).is_empty());
}

// ---------------------------------------------------------------------------
// Run trees
// ---------------------------------------------------------------------------

fn a_child_that_suspends_suspends_its_parent_and_resumes_with_it(p: Arc<dyn WorkflowPersistence>) {
    let dir = tempfile::tempdir().unwrap();
    let parent_before = dir.path().join("p1");
    let child_before = dir.path().join("c1");
    let child_after = dir.path().join("c2");
    let store = pool_store(&[("agent", 1), ("y", 1)]);
    let blocker = occupy(&store, "y", "other-run");
    let child = make_def(
        "child",
        vec![
            count_into("c1", &child_before),
            call("a", Some("y")),
            count_into("c2", &child_after),
        ],
    );
    let parent = make_def(
        "wf",
        vec![count_into("p1", &parent_before), call_wf("child", None)],
    );
    let h = Harness::new(p, &store, &[child]);
    let (run_id, result) = h.start(&parent);

    let suspension = result.suspended.clone().expect("the parent suspended");
    let child_id = suspension.run_id.clone();
    assert_ne!(child_id, run_id, "the child is the run that waits");
    assert_eq!(suspension.pool().expect("a pool suspension").as_str(), "y");
    for id in [&run_id, &child_id] {
        let run = h.run(id);
        assert_eq!(run.status, WorkflowRunStatus::Waiting, "{id}");
        assert!(run.owner_token.is_none(), "{id}: lease released");
        assert!(
            matches!(
                run.waiting_on,
                Some(WaitingOn::Resource { ref run_id, .. }) if *run_id == child_id
            ),
            "{id}: waits on the child's pool: {:?}",
            run.waiting_on
        );
    }
    assert_eq!(
        places(&store),
        vec![("y".to_string(), "other-run".to_string())]
    );
    let wf_rows = |h: &Harness| {
        h.steps(&run_id)
            .into_iter()
            .filter(|s| s.step_name == "workflow:child")
            .collect::<Vec<_>>()
    };
    assert_eq!(wf_rows(&h)[0].status, WorkflowStepStatus::Waiting);
    // The child and its parent both report the run that waits: the child. (A child run
    // sends an event to an engine-wide sink once per merge of the sinks, so the count is
    // not exact.)
    let event = (child_id.clone(), "y".to_string(), "a".to_string());
    let events = h.suspended_events();
    assert!(
        events.len() >= 2 && events.iter().all(|e| *e == event),
        "{events:?}"
    );

    // Grant y to the child and resume the root, which resumes the child.
    assert!(store.release(&blocker).unwrap().is_applied());
    assert_eq!(grant(&store, "y"), vec![Holder::run(child_id.clone(), "a")]);
    let resumed = h.resume(&parent, &run_id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(h.run(&run_id).status, WorkflowRunStatus::Completed);
    assert_eq!(h.run(&child_id).status, WorkflowRunStatus::Completed);
    assert_eq!(line_count(&parent_before), 1);
    assert_eq!(
        line_count(&child_before),
        1,
        "the child resumes from its waiting step"
    );
    assert_eq!(line_count(&child_after), 1);
    assert_eq!(
        h.child_starts.load(Ordering::SeqCst),
        1,
        "the child is resumed, not restarted"
    );
    let rows = wf_rows(&h);
    assert_eq!(rows.len(), 1, "the waiting row is reused");
    assert_eq!(rows[0].status, WorkflowStepStatus::Completed);
    assert!(places(&store).is_empty());
}

fn a_foreach_lets_running_children_finish_then_suspends(p: Arc<dyn WorkflowPersistence>) {
    // i1 needs the full pool y at once; i2 is still working (300 ms) when i1 suspends.
    let store = pool_store(&[("agent", 4), ("y", 1), ("free:*", 1)]);
    let blocker = occupy(&store, "y", "other-run");
    let child = make_def(
        "child",
        vec![call("delay", None), call("a", Some("{{item.ref}}"))],
    );
    let h = Harness::new(p, &store, &[child]).with_items(vec![("i1", "y"), ("i2", "free:2")]);
    let def = make_def("wf", vec![foreach("child", 2, None)]);
    let (run_id, result) = h.start(&def);

    let suspension = result.suspended.clone().expect("the foreach suspended");
    assert_eq!(suspension.pool().expect("a pool suspension").as_str(), "y");
    let row = h
        .steps(&run_id)
        .into_iter()
        .find(|s| s.step_name == "foreach:items")
        .expect("foreach row");
    assert_eq!(row.status, WorkflowStepStatus::Waiting);
    let items = h.persistence.get_fan_out_items(&row.id, None).unwrap();
    let status = |id: &str| {
        items
            .iter()
            .find(|i| i.item_id == id)
            .map(|i| i.status.clone())
            .unwrap()
    };
    assert_eq!(
        status("i2"),
        "completed",
        "the running child finished first"
    );
    assert_eq!(status("i1"), "running", "the suspended child waits");
    assert_eq!(h.run(&run_id).status, WorkflowRunStatus::Waiting);

    assert!(store.release(&blocker).unwrap().is_applied());
    grant(&store, "y");
    let resumed = h.resume(&def, &run_id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(
        h.child_starts.load(Ordering::SeqCst),
        2,
        "i1 is resumed, not restarted"
    );
    let items = h.persistence.get_fan_out_items(&row.id, None).unwrap();
    assert!(items.iter().all(|i| i.status == "completed"), "{items:?}");
    let rows: Vec<_> = h
        .steps(&run_id)
        .into_iter()
        .filter(|s| s.step_name == "foreach:items")
        .collect();
    assert_eq!(rows.len(), 1, "the waiting row is reused");
    assert!(places(&store).is_empty());
}

fn a_resumed_foreach_starts_its_pending_items(p: Arc<dyn WorkflowPersistence>) {
    // y is full, so both dispatched children suspend and the third item is never started.
    // Every item needs y, so this holds whatever order the backend lists the items in.
    let store = pool_store(&[("agent", 4), ("y", 3)]);
    let blockers = ["other-1", "other-2", "other-3"].map(|h| occupy(&store, "y", h));
    let child = make_def("child", vec![call("a", Some("y"))]);
    let h =
        Harness::new(p, &store, &[child]).with_items(vec![("i1", "a"), ("i2", "b"), ("i3", "c")]);
    let def = make_def("wf", vec![foreach("child", 2, None)]);
    let (run_id, result) = h.start(&def);

    assert!(result.suspended.is_some(), "the foreach suspended");
    let row = h
        .steps(&run_id)
        .into_iter()
        .find(|s| s.step_name == "foreach:items")
        .expect("foreach row");
    let items = h.persistence.get_fan_out_items(&row.id, None).unwrap();
    let pending: Vec<_> = items.iter().filter(|i| i.status == "pending").collect();
    assert_eq!(pending.len(), 1, "{items:?}");
    assert!(pending[0].child_run_id.is_none());
    assert_eq!(items.iter().filter(|i| i.status == "running").count(), 2);
    assert_eq!(h.child_starts.load(Ordering::SeqCst), 2);

    for blocker in &blockers {
        assert!(store.release(blocker).unwrap().is_applied());
    }
    assert_eq!(grant(&store, "y").len(), 2, "both suspended children");
    let resumed = h.resume(&def, &run_id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(
        h.child_starts.load(Ordering::SeqCst),
        3,
        "only the pending item starts a new child"
    );
    assert_eq!(h.probe.seen("a").len(), 3);
    let items = h.persistence.get_fan_out_items(&row.id, None).unwrap();
    assert!(items.iter().all(|i| i.status == "completed"), "{items:?}");
    assert!(places(&store).is_empty());
}

#[test]
fn a_foreach_whose_children_suspend_on_different_pools_reports_the_first() {
    // i1 suspends on y at once; i2 waits 300 ms and then suspends on w.
    let store = pool_store(&[("agent", 4), ("y", 1), ("w", 1)]);
    occupy(&store, "y", "other-1");
    occupy(&store, "w", "other-2");
    let child = make_def(
        "child",
        vec![call("delay", None), call("a", Some("{{item.ref}}"))],
    );
    let h = Harness::new(memory(), &store, &[child]).with_items(vec![("i1", "y"), ("i2", "w")]);
    let (_, result) = h.start(&make_def("wf", vec![foreach("child", 2, None)]));
    let suspension = result.suspended.expect("suspended");
    assert_eq!(
        suspension.pool().expect("a pool suspension").as_str(),
        "y",
        "the first child that suspended"
    );
    assert_eq!(waiters(&store, "w").len(), 1, "the second child waits too");
}

fn a_resuming_root_gives_back_its_childs_place_when_its_own_pool_is_full(
    p: Arc<dyn WorkflowPersistence>,
) {
    let store = pool_store(&[("agent", 1), ("x", 1), ("y", 1)]);
    let y_blocker = occupy(&store, "y", "other-y");
    let child = make_def("child", vec![call("a", Some("y"))]);
    let parent = make_def("wf", vec![call_wf("child", Some("x"))]);
    let h = Harness::new(p, &store, &[child]);
    let (run_id, result) = h.start(&parent);
    let child_id = result
        .suspended
        .expect("suspended on the child's pool")
        .run_id;
    assert!(
        places(&store).iter().all(|(pool, _)| pool != "x"),
        "x was released"
    );

    // While the tree waits, another run takes x; then y is granted to the child.
    occupy(&store, "x", "other-x");
    assert!(store.release(&y_blocker).unwrap().is_applied());
    assert_eq!(grant(&store, "y"), vec![Holder::run(child_id.clone(), "a")]);

    let resumed = h.resume(&parent, &run_id);
    let suspension = resumed.suspended.expect("the root suspends again");
    assert_eq!(suspension.run_id, run_id);
    assert_eq!(suspension.pool().expect("a pool suspension").as_str(), "x");
    assert_eq!(
        places(&store),
        vec![("x".to_string(), "other-x".to_string())],
        "the child's y place was given back and the tree holds nothing"
    );
    let root = h.run(&run_id);
    assert_eq!(root.status, WorkflowRunStatus::Waiting);
    assert!(
        matches!(
            root.waiting_on,
            Some(WaitingOn::Resource { run_id: ref waiter, ref pool, .. })
                if *waiter == run_id && pool.as_str() == "x"
        ),
        "the root waits on its own pool: {:?}",
        root.waiting_on
    );
}

/// A run tree whose root needs `x` (full) to get to a descendant, which was granted `y`.
struct GrantedChild {
    store: Pools,
    h: Harness,
    parent: WorkflowDef,
    run_id: String,
    child_id: String,
}

impl GrantedChild {
    /// The descendant granted `y` is the root's child.
    fn new(p: Arc<dyn WorkflowPersistence>) -> Self {
        Self::with_children(p, &[make_def("child", vec![call("a", Some("y"))])])
    }

    /// `children` are the workflows under the root: it calls `child`, and the one that
    /// needs `y` is the descendant `child_id` names.
    fn with_children(p: Arc<dyn WorkflowPersistence>, children: &[WorkflowDef]) -> Self {
        let store = pool_store(&[("agent", 1), ("x", 1), ("y", 1)]);
        let y_blocker = occupy(&store, "y", "other-y");
        let parent = make_def("wf", vec![call_wf("child", Some("x"))]);
        let h = Harness::new(p, &store, children);
        let (run_id, result) = h.start(&parent);
        let child_id = result
            .suspended
            .expect("suspended on the child's pool")
            .run_id;
        occupy(&store, "x", "other-x");
        assert!(store.release(&y_blocker).unwrap().is_applied());
        assert_eq!(grant(&store, "y"), vec![Holder::run(child_id.clone(), "a")]);
        Self {
            store,
            h,
            parent,
            run_id,
            child_id,
        }
    }

    /// Resume the root, which suspends on `x`, and check that the child's place is free.
    fn resume_gives_the_childs_place_back(&self) {
        let resumed = self.h.resume(&self.parent, &self.run_id);
        let suspension = resumed.suspended.expect("the root suspends again");
        assert_eq!(suspension.run_id, self.run_id);
        assert_eq!(suspension.pool().expect("a pool suspension").as_str(), "x");
        assert_eq!(
            places(&self.store),
            vec![("x".to_string(), "other-x".to_string())],
            "the child's y place was given back and the tree holds nothing"
        );
    }
}

fn a_suspending_root_gives_back_its_childs_place_when_the_host_cleared_its_wait(
    p: Arc<dyn WorkflowPersistence>,
) {
    assert_cleared_root_gives_the_place_to_the_next_waiter(&GrantedChild::new(p));
}

fn a_suspending_root_gives_back_its_grandchilds_place(p: Arc<dyn WorkflowPersistence>) {
    let tree = GrantedChild::with_children(
        p,
        &[
            make_def("child", vec![call_wf("leaf", None)]),
            make_def("leaf", vec![call("a", Some("y"))]),
        ],
    );
    let middle = tree
        .h
        .run(&tree.child_id)
        .parent_workflow_run_id
        .expect("the granted run is nested");
    assert_eq!(
        tree.h.run(&middle).parent_workflow_run_id.as_deref(),
        Some(tree.run_id.as_str()),
        "the granted run is the root's grandchild"
    );
    assert_cleared_root_gives_the_place_to_the_next_waiter(&tree);
}

/// Queue another run for `y`, mark the root running, and check that its resume hands the
/// descendant's place to that run.
fn assert_cleared_root_gives_the_place_to_the_next_waiter(tree: &GrantedChild) {
    let next = Holder::run("next-run", "elsewhere");
    let lease = chrono::Duration::minutes(5);
    let place = tree
        .store
        .acquire(&PoolKey::new("y"), &next, 0, lease, chrono::Utc::now())
        .expect("acquire");
    assert!(place.is_none(), "the descendant holds y");

    // A host may mark the run running before it resumes it, which clears its wait.
    let marked = tree
        .h
        .persistence
        .update_run_status(
            &tree.run_id,
            WorkflowRunStatus::Running,
            None,
            None,
            chrono::Utc::now(),
        )
        .expect("mark running");
    assert_eq!(
        marked,
        runkon_flow::traits::persistence::RunStatusWrite::Applied
    );
    assert!(tree.h.run(&tree.run_id).waiting_on.is_none());

    tree.resume_gives_the_childs_place_back();
    assert_eq!(
        grant(&tree.store, "y"),
        vec![next],
        "the next waiter gets y without waiting for a lease to run out"
    );
}

fn a_suspending_root_gives_back_its_childs_place_when_it_last_waited_for_its_own(
    p: Arc<dyn WorkflowPersistence>,
) {
    let tree = GrantedChild::new(p);
    tree.resume_gives_the_childs_place_back();
    let root = tree.h.run(&tree.run_id);
    assert_eq!(
        root.waiting_on.as_ref().map(WaitingOn::run_id),
        Some(tree.run_id.as_str()),
        "the root waits for its own place now"
    );

    // The child is granted y again before the root gets x.
    occupy(&tree.store, "y", &tree.child_id);
    tree.resume_gives_the_childs_place_back();
}

fn a_suspending_run_leaves_the_place_of_an_unrelated_waiting_run(p: Arc<dyn WorkflowPersistence>) {
    let store = pool_store(&[("agent", 1), ("x", 1), ("y", 1)]);
    let y_blocker = occupy(&store, "y", "other-y");
    occupy(&store, "x", "other-x");
    let h = Harness::new(p, &store, &[]);
    let (unrelated, result) = h.start(&make_def("unrelated", vec![call("b", Some("y"))]));
    assert!(result.suspended.is_some());
    assert!(store.release(&y_blocker).unwrap().is_applied());
    assert_eq!(
        grant(&store, "y"),
        vec![Holder::run(unrelated.clone(), "b")]
    );

    let (_, result) = h.start(&make_def("wf", vec![call("a", Some("x"))]));
    assert_eq!(
        result
            .suspended
            .expect("x is full")
            .pool()
            .expect("a pool suspension")
            .as_str(),
        "x"
    );
    assert!(
        places(&store).contains(&("y".to_string(), unrelated)),
        "a place granted to a run outside the tree stays"
    );
}

// ---------------------------------------------------------------------------
// always
// ---------------------------------------------------------------------------

#[test]
fn an_always_step_waits_in_process_for_a_full_pool() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    let blocker = occupy(&store, "x", "other-run");
    let def = make_def_with_always(
        "wf",
        vec![script("s", "true", None)],
        vec![call("a", Some("x"))],
    );
    let h = Harness::new(memory(), &store, &[]);
    let freer = {
        let store = Arc::clone(&store);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            assert!(store.release(&blocker).unwrap().is_applied());
        })
    };
    let (run_id, result) = h.start(&def);
    freer.join().unwrap();
    assert!(result.suspended.is_none(), "always never suspends");
    assert!(result.all_succeeded);
    assert_eq!(h.run(&run_id).status, WorkflowRunStatus::Completed);
    assert_eq!(holders_of(&h.probe.seen("a")[0], "x"), vec![run_id]);
}

#[test]
fn cancelling_a_run_waiting_in_always_ends_it_cancelled() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    occupy(&store, "x", "other-run");
    let def = make_def_with_always(
        "wf",
        vec![script("s", "true", None)],
        vec![call("a", Some("x"))],
    );
    let h = Harness::new(memory(), &store, &[]);
    let run = h.new_run("wf", None);
    let canceller = {
        let engine = Arc::clone(&h.engine);
        let id = run.id.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            engine
                .cancel_run(&id, CancellationReason::UserRequested(None))
                .expect("the run is active");
        })
    };
    let mut state = h.state(&run.id, "wf");
    state.cancellation = CancellationToken::new();
    let result = h.engine.run(&def, &mut state).expect("run");
    canceller.join().unwrap();
    assert!(result.suspended.is_none());
    assert_eq!(h.run(&run.id).status, WorkflowRunStatus::Cancelled);
    assert!(
        waiters(&store, "x").is_empty(),
        "the cancelled wait left the waiters"
    );
    assert!(h.probe.seen("a").is_empty());
}

#[test]
fn a_child_workflow_in_always_waits_in_process_for_a_full_pool() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    let blocker = occupy(&store, "x", "other-run");
    let child = make_def("child", vec![call("a", Some("x"))]);
    let def = make_def_with_always(
        "wf",
        vec![script("s", "true", None)],
        vec![call_wf("child", None)],
    );
    let h = Harness::new(memory(), &store, &[child]);
    let freer = {
        let store = Arc::clone(&store);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            assert!(store.release(&blocker).unwrap().is_applied());
        })
    };
    let (run_id, result) = h.start(&def);
    freer.join().unwrap();
    assert!(result.suspended.is_none(), "always never suspends");
    assert!(result.all_succeeded);
    assert_eq!(h.run(&run_id).status, WorkflowRunStatus::Completed);
    assert!(h.suspended_events().is_empty(), "the child never suspended");
    assert_eq!(h.probe.seen("a").len(), 1);
}

// ---------------------------------------------------------------------------
// on_fail, foreach halt, an unresumable child and gates
// ---------------------------------------------------------------------------

#[test]
fn an_on_fail_agent_that_needs_a_full_pool_suspends_the_run() {
    let store = pool_store(&[("agent", 1)]);
    let blocker = occupy(&store, "agent", "other-run");
    let WorkflowNode::Script(mut failing) = script("s", "false", None) else {
        unreachable!()
    };
    failing.on_fail = Some(OnFail::Agent(AgentRef::Name("rescue".to_string())));
    let def = make_def("wf", vec![WorkflowNode::Script(failing)]);
    let h = Harness::new(memory(), &store, &[]);
    let (run_id, result) = h.start(&def);

    let suspension = result
        .suspended
        .expect("the on_fail agent suspended the run");
    assert_eq!(
        suspension.pool().expect("a pool suspension").as_str(),
        "agent"
    );
    assert_eq!(h.run(&run_id).status, WorkflowRunStatus::Waiting);
    assert!(h.probe.seen("rescue").is_empty());

    assert!(store.release(&blocker).unwrap().is_applied());
    assert_eq!(grant(&store, "agent").len(), 1);
    let resumed = h.resume(&def, &run_id);
    assert!(resumed.suspended.is_none());
    assert_eq!(h.probe.seen("rescue").len(), 1, "the on_fail agent ran");
    assert_eq!(h.run(&run_id).status, WorkflowRunStatus::Failed);
    assert!(places(&store).is_empty());
}

#[test]
fn a_resumed_halting_foreach_only_resumes_its_suspended_children() {
    // i1 fails, i2 suspends on y, and i3 is never dispatched. The in-memory backend
    // lists items in insertion order.
    let store = pool_store(&[("agent", 4), ("y", 1), ("free:*", 1)]);
    let blocker = occupy(&store, "y", "other-run");
    let child = make_def(
        "child",
        vec![call("a", Some("{{item.ref}}")), call("fail_i1", None)],
    );
    let h = Harness::new(memory(), &store, &[child]).with_items(vec![
        ("i1", "free:1"),
        ("i2", "y"),
        ("i3", "free:3"),
    ]);
    let WorkflowNode::ForEach(mut node) = foreach("child", 2, None) else {
        unreachable!()
    };
    node.on_child_fail = OnChildFail::Halt;
    let def = make_def("wf", vec![WorkflowNode::ForEach(node)]);
    let (run_id, result) = h.start(&def);
    assert!(result.suspended.is_some(), "the foreach suspended");

    assert!(store.release(&blocker).unwrap().is_applied());
    assert_eq!(grant(&store, "y").len(), 1);
    let resumed = h.resume(&def, &run_id);
    assert!(resumed.suspended.is_none() && !resumed.all_succeeded);
    assert_eq!(
        h.child_starts.load(Ordering::SeqCst),
        2,
        "i2 is resumed and i3 never starts"
    );
    let row = h
        .steps(&run_id)
        .into_iter()
        .find(|s| s.step_name == "foreach:items")
        .expect("foreach row");
    assert_eq!(row.status, WorkflowStepStatus::Failed);
    let items = h.persistence.get_fan_out_items(&row.id, None).unwrap();
    let item = |id: &str| items.iter().find(|i| i.item_id == id).unwrap();
    assert_eq!(item("i1").status, "failed");
    assert_eq!(item("i2").status, "completed");
    assert!(item("i3").child_run_id.is_none(), "{items:?}");
}

#[test]
fn a_suspended_child_that_cannot_be_resumed_is_replaced_by_a_new_one() {
    let store = pool_store(&[("agent", 1), ("y", 1)]);
    let blocker = occupy(&store, "y", "other-run");
    let child = make_def("child", vec![call("a", Some("y"))]);
    let parent = make_def("wf", vec![call_wf("child", None)]);
    let h = Harness::new(memory(), &store, &[child]);
    let (run_id, result) = h.start(&parent);
    let child_id = result.suspended.expect("suspended").run_id;

    let write = h
        .persistence
        .update_run_status(
            &child_id,
            WorkflowRunStatus::Cancelled,
            None,
            None,
            chrono::Utc::now(),
        )
        .expect("cancel the child");
    assert_eq!(
        write,
        runkon_flow::traits::persistence::RunStatusWrite::Applied
    );
    store
        .cancel_wait(&PoolKey::new("y"), &Holder::run(child_id.clone(), "a"))
        .expect("cancel_wait");
    assert!(store.release(&blocker).unwrap().is_applied());

    let resumed = h.resume(&parent, &run_id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(h.run(&run_id).status, WorkflowRunStatus::Completed);
    assert_eq!(h.child_starts.load(Ordering::SeqCst), 2);
    // Both rows have the same position, so the backend does not order them.
    let rows: Vec<_> = h
        .steps(&run_id)
        .into_iter()
        .filter(|s| s.step_name == "workflow:child")
        .map(|s| (s.child_run_id.as_ref() == Some(&child_id), s.status))
        .collect();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(
        rows.contains(&(true, WorkflowStepStatus::Failed)),
        "{rows:?}"
    );
    assert!(
        rows.contains(&(false, WorkflowStepStatus::Completed)),
        "{rows:?}"
    );
    assert!(places(&store).is_empty());
}

#[test]
fn a_gate_gives_the_runs_place_back_while_it_waits() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    let WorkflowNode::Gate(gate) = gate_node("review") else {
        unreachable!()
    };
    let gate = GateNode {
        gate_type: GateKind::HumanReview,
        timeout_secs: Some(10),
        ..gate
    };
    let def = make_def("wf", vec![call("a", Some("x")), WorkflowNode::Gate(gate)]);
    let h = Harness::new(memory(), &store, &[]);
    let run = h.new_run("wf", None);
    let approver = {
        let (store, p, id) = (
            Arc::clone(&store),
            Arc::clone(&h.persistence),
            run.id.clone(),
        );
        std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                let waiting =
                    p.get_steps(&id).expect("steps").into_iter().find(|s| {
                        s.step_name == "review" && s.status == WorkflowStepStatus::Waiting
                    });
                if let Some(step) = waiting {
                    let held = places(&store);
                    let answer = p
                        .approve_gate(&id, &step.id, "tester", None, None, chrono::Utc::now())
                        .expect("approve");
                    assert_eq!(
                        answer,
                        runkon_flow::traits::persistence::GateAnswer::Recorded
                    );
                    return held;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "the gate never waited"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
        })
    };
    let mut state = h.state(&run.id, "wf");
    let result = h.engine.run(&def, &mut state).expect("run");
    let held = approver.join().unwrap();
    assert!(result.all_succeeded);
    assert_eq!(holders_of(&h.probe.seen("a")[0], "x"), vec![run.id]);
    assert!(held.is_empty(), "no place is held at the gate: {held:?}");
}

// ---------------------------------------------------------------------------
// A suspension that cannot be written
// ---------------------------------------------------------------------------

/// Run a workflow whose only step needs a full pool, with the wait write failing as
/// `fault` says. Nothing may report the run as suspended.
fn run_with_wait_write_fault(
    fault: WaitWriteFault,
) -> (Harness, String, EngineResult<WorkflowResult>) {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    occupy(&store, "x", "other-run");
    let persistence = Arc::new(CountingPersistence::new());
    persistence.set_wait_write_fault(fault);
    let def = make_def("wf", vec![call("a", Some("x"))]);
    let h = Harness::new(persistence, &store, &[]);
    let run = h.new_run("wf", None);
    let mut state = h.state(&run.id, "wf");
    let result = h.engine.run(&def, &mut state);
    assert!(h.suspended_events().is_empty());
    assert_eq!(
        places(&store),
        vec![("x".to_string(), "other-run".to_string())]
    );
    (h, run.id, result)
}

#[test]
fn a_failed_wait_write_is_an_error_not_a_suspension() {
    let (_, _, result) = run_with_wait_write_fault(WaitWriteFault::Error);
    let message = result.expect_err("the write failed").to_string();
    assert!(
        message.contains("waiting for pool x) at step 'a'")
            && message.contains("injected wait write failure"),
        "{message}"
    );
}

#[test]
fn a_wait_write_refused_by_a_cancel_ends_the_run_cancelled() {
    let (h, run_id, result) = run_with_wait_write_fault(WaitWriteFault::Cancelled);
    assert!(result.expect("the run ends").suspended.is_none());
    assert_eq!(h.run(&run_id).status, WorkflowRunStatus::Cancelled);
}

#[test]
fn a_wait_write_refused_for_a_lost_lease_reports_the_loss() {
    let (_, _, result) = run_with_wait_write_fault(WaitWriteFault::Refused);
    assert!(
        matches!(
            result,
            Err(EngineError::Cancelled(CancellationReason::LeaseLost))
        ),
        "{result:?}"
    );
}

// ---------------------------------------------------------------------------
// No pool store
// ---------------------------------------------------------------------------

#[test]
fn without_a_pool_store_resource_keys_are_ignored() {
    let store = pool_store(&[]);
    let child = make_def("child", vec![call("a", Some("nowhere"))]);
    let h = Harness::new(memory(), &store, &[child]).without_pools();
    let (_, result) = h.start(&make_def(
        "wf",
        vec![
            call("b", Some("unknown")),
            script("s", "true", Some("also-unknown")),
            call_wf("child", Some("nope")),
        ],
    ));
    assert!(result.all_succeeded && result.suspended.is_none());
    assert_eq!(h.probe.seen("a").len(), 1);
    assert!(store.status(chrono::Utc::now()).unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// Starting with a place, and the run's agent pool (#287)
// ---------------------------------------------------------------------------

/// A place a queue item holds, as the queue's runner takes it before starting the run.
fn item_place(store: &Pools, pool: &str, item: &str) -> Place {
    store
        .acquire(
            &PoolKey::new(pool),
            &Holder::queue_item(item, "run"),
            0,
            chrono::Duration::minutes(5),
            chrono::Utc::now(),
        )
        .expect("acquire")
        .expect("the pool has room")
}

#[test]
fn a_run_started_with_a_place_takes_it_over_before_its_first_step() {
    let store = pool_store(&[("agent", 1)]);
    let place = item_place(&store, "agent", "item-1");
    let mut h = Harness::new(memory(), &store, &[]);
    h.exec.start_place = Some(place);
    let (run_id, result) = h.start(&make_def("wf", vec![call("a", None), call("b", None)]));
    assert!(
        result.all_succeeded && result.suspended.is_none(),
        "the run's first agent step keeps the place it was given"
    );
    for name in ["a", "b"] {
        let seen = &h.probe.seen(name)[0];
        assert_eq!(holders_of(seen, "agent"), vec![run_id.clone()], "{name}");
        assert!(
            seen.places
                .iter()
                .all(|p| matches!(p.holder, Holder::Run { .. })),
            "the item's place became the run's: {:?}",
            seen.places
        );
    }
    assert!(places(&store).is_empty(), "released when the run ends");
}

#[test]
fn a_stale_start_place_is_ignored_and_the_run_takes_places_as_usual() {
    let store = pool_store(&[("agent", 1)]);
    let place = item_place(&store, "agent", "item-1");
    assert!(store.release(&place).expect("release").is_applied());
    let mut h = Harness::new(memory(), &store, &[]);
    h.exec.start_place = Some(place);
    let (run_id, result) = h.start(&make_def("wf", vec![call("a", None)]));
    assert!(result.all_succeeded && result.suspended.is_none());
    assert_eq!(holders_of(&h.probe.seen("a")[0], "agent"), vec![run_id]);
    assert!(places(&store).is_empty());
}

#[test]
fn a_start_place_is_never_adopted_by_a_child() {
    let store = pool_store(&[("agent", 2)]);
    let place = item_place(&store, "agent", "item-1");
    let child = make_def("child", vec![call("c", None)]);
    let mut h = Harness::new(memory(), &store, &[child]);
    h.exec.start_place = Some(place);
    // The parent's first step needs no place, so it releases the adopted place before
    // the child starts; the child then takes its own.
    let (run_id, result) = h.start(&make_def("wf", vec![call_wf("child", None)]));
    assert!(result.all_succeeded && result.suspended.is_none());
    let agent = holders_of(&h.probe.seen("c")[0], "agent");
    assert_eq!(agent.len(), 1);
    assert_ne!(agent[0], run_id);
    assert!(places(&store).is_empty());
}

#[test]
fn the_runs_agent_pool_overrides_the_engines_for_it_and_its_children() {
    let store = pool_store(&[("agent", 1), ("check", 1)]);
    occupy(&store, "agent", "a-ticket-run");
    let child = make_def("child", vec![call("c", None)]);
    let mut h = Harness::new(memory(), &store, &[child]);
    h.exec.agent_pool = Some(PoolKey::new("check"));
    let (run_id, result) = h.start(&make_def(
        "wf",
        vec![call("a", None), call_wf("child", None)],
    ));
    assert!(
        result.all_succeeded && result.suspended.is_none(),
        "a check run never waits for the agent pool"
    );
    assert_eq!(
        holders_of(&h.probe.seen("a")[0], "check"),
        vec![run_id.clone()]
    );
    let c = &h.probe.seen("c")[0];
    let check = holders_of(c, "check");
    assert_eq!(check.len(), 1, "the child's agent step used the check pool");
    assert_ne!(check[0], run_id);
    assert_eq!(holders_of(c, "agent"), vec!["a-ticket-run".to_string()]);
}

#[test]
fn a_check_run_started_with_a_check_place_keeps_it() {
    let store = pool_store(&[("agent", 1), ("check", 1)]);
    occupy(&store, "agent", "a-ticket-run");
    let place = item_place(&store, "check", "item-1");
    let mut h = Harness::new(memory(), &store, &[]);
    h.exec.start_place = Some(place);
    h.exec.agent_pool = Some(PoolKey::new("check"));
    let (run_id, result) = h.start(&make_def("wf", vec![call("a", None)]));
    assert!(result.all_succeeded && result.suspended.is_none());
    assert_eq!(holders_of(&h.probe.seen("a")[0], "check"), vec![run_id]);
}

// ---------------------------------------------------------------------------
// No agent pool (#361)
// ---------------------------------------------------------------------------

/// A harness whose runs have no agent pool, with the engine's (capacity 1) taken.
fn without_agent_pool(
    p: Arc<dyn WorkflowPersistence>,
    store: &Pools,
    defs: &[WorkflowDef],
) -> Harness {
    occupy(store, "agent", "a-ticket-run");
    let mut h = Harness::new(p, store, defs);
    h.exec.agent_pool = Some(PoolKey::new(NO_AGENT_POOL));
    h
}

/// `step` ran once, while only the ticket run had an agent place.
fn assert_took_no_agent_place(h: &Harness, step: &str) {
    let seen = h.probe.seen(step);
    assert_eq!(seen.len(), 1, "{step}");
    assert_eq!(
        holders_of(&seen[0], "agent"),
        vec!["a-ticket-run".to_string()],
        "{step}"
    );
}

#[test]
fn a_run_without_an_agent_pool_and_its_children_take_no_place_for_agent_steps() {
    let store = pool_store(&[("agent", 1)]);
    let body = vec![call("c", None), parallel(&["d", "e"], None)];
    let child = make_def("child", body);
    let h = without_agent_pool(memory(), &store, &[child]);
    let body = vec![
        call("a", None),
        parallel(&["p", "q"], None),
        call_wf("child", None),
    ];
    let (_, result) = h.start(&make_def("wf", body));
    assert!(result.all_succeeded && result.suspended.is_none());
    for step in ["a", "p", "q", "c", "d", "e"] {
        assert_took_no_agent_place(&h, step);
        assert_eq!(h.probe.seen(step)[0].places.len(), 1, "{step}");
    }
    assert!(waiters(&store, "agent").is_empty());
    assert!(h.suspended_events().is_empty());
}

#[test]
fn a_run_without_an_agent_pool_still_gives_its_gate_place_back_at_a_persons_gate() {
    let store = pool_store(&[("agent", 1), ("merge", 1)]);
    item_place(&store, "merge", "item-1");
    let mut h = without_agent_pool(memory(), &store, &[]);
    h.exec.gate_place = Some(gate_place("merge"));
    let body = vec![
        call("a", None),
        review(),
        call("b", None),
        parallel(&["p", "q"], None),
    ];
    let (run_id, engine) = h.start_on_thread(&make_def("wf", body));
    eventually("the place is free at the gate", || {
        (h.review_row(&run_id).is_some() && holding(&store, "merge").is_empty()).then_some(())
    });
    h.approve_review(&run_id);
    let result = engine.join().expect("the engine's thread");
    assert!(result.all_succeeded && result.suspended.is_none());
    for step in ["a", "b", "p", "q"] {
        assert_took_no_agent_place(&h, step);
        assert_eq!(
            holders_of(&h.probe.seen(step)[0], "merge"),
            vec!["item-1".to_string()],
            "{step}"
        );
    }
    assert!(waiters(&store, "agent").is_empty());
}

#[test]
fn a_step_with_a_resource_takes_its_place_in_a_run_without_an_agent_pool() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    let h = without_agent_pool(memory(), &store, &[]);
    let def = make_def("wf", vec![call("a", Some("x")), call("b", None)]);
    let (run_id, result) = h.start(&def);
    assert!(result.all_succeeded && result.suspended.is_none());
    assert_eq!(holders_of(&h.probe.seen("a")[0], "x"), vec![run_id]);
    assert!(
        holders_of(&h.probe.seen("b")[0], "x").is_empty(),
        "given back before the next step"
    );
    assert_took_no_agent_place(&h, "a");
    assert_took_no_agent_place(&h, "b");
}

fn a_run_without_an_agent_pool_resumed_for_a_resource_goes_on_past_the_full_agent_pool(
    p: Arc<dyn WorkflowPersistence>,
) {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    let h = without_agent_pool(p, &store, &[]);
    let other = occupy(&store, "x", "another-run");
    let def = make_def("wf", vec![call("a", Some("x")), call("b", None)]);
    let (run_id, result) = h.start(&def);
    assert_eq!(
        result
            .suspended
            .expect("suspended")
            .pool()
            .expect("a pool suspension")
            .as_str(),
        "x"
    );

    assert!(store.release(&other).unwrap().is_applied());
    assert_eq!(grant(&store, "x").len(), 1);
    let resumed = h.resume(&def, &run_id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(holders_of(&h.probe.seen("a")[0], "x"), vec![run_id]);
    assert_took_no_agent_place(&h, "a");
    assert_took_no_agent_place(&h, "b");
    assert!(waiters(&store, "agent").is_empty());
}

// ---------------------------------------------------------------------------
// The gate place: a place held for the run tree, given back at a person's gate (#335)
// ---------------------------------------------------------------------------

/// The place `item_place(store, pool, "item-1")` takes, as a run's gate place.
fn gate_place(pool: &str) -> GatePlace {
    GatePlace {
        pool: PoolKey::new(pool),
        holder: Holder::queue_item("item-1", "run"),
        priority: -7,
    }
}

/// A gate a person answers.
fn review() -> WorkflowNode {
    let WorkflowNode::Gate(gate) = gate_node("review") else {
        unreachable!()
    };
    WorkflowNode::Gate(GateNode {
        gate_type: GateKind::HumanReview,
        timeout_secs: Some(10),
        ..gate
    })
}

/// Poll `check` until it gives a value.
fn eventually<T>(what: &str, check: impl Fn() -> Option<T>) -> T {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(value) = check() {
            return value;
        }
        assert!(std::time::Instant::now() < deadline, "never: {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The holders of `pool`'s places now.
fn holding(store: &Pools, pool: &str) -> Vec<String> {
    places(store)
        .into_iter()
        .filter(|(p, _)| p == pool)
        .map(|(_, holder)| holder)
        .collect()
}

impl Harness {
    /// Start `def` as a new top-level run on a thread of its own.
    fn start_on_thread(
        &self,
        def: &WorkflowDef,
    ) -> (String, std::thread::JoinHandle<WorkflowResult>) {
        let run = self.new_run(&def.name, None);
        let (h, def, id) = (self.clone(), def.clone(), run.id.clone());
        let engine = std::thread::spawn(move || {
            let mut state = h.state(&id, &def.name);
            h.engine.run(&def, &mut state).expect("run")
        });
        (run.id, engine)
    }

    /// The waiting `review` row of `run_id`, if it is at its gate.
    fn review_row(&self, run_id: &str) -> Option<String> {
        self.steps(run_id)
            .into_iter()
            .find(|s| s.step_name == "review" && s.status == WorkflowStepStatus::Waiting)
            .map(|s| s.id)
    }

    /// Approve the `review` gate of `run_id`, once it waits there.
    fn approve_review(&self, run_id: &str) {
        let step = eventually("the run waits at its gate", || self.review_row(run_id));
        let answer = self
            .persistence
            .approve_gate(run_id, &step, "tester", None, None, chrono::Utc::now())
            .expect("approve");
        assert_eq!(answer, GateAnswer::Recorded);
    }

    /// A step row of `run_id` as its engine left it when it died.
    fn left_row(&self, run_id: &str, step: &str, child: Option<&str>) {
        let p = &self.persistence;
        let now = chrono::Utc::now();
        let generation = p
            .acquire_lease(run_id, "dead", 60, now)
            .expect("acquire_lease")
            .expect("the lease is free");
        let gate = child.is_none().then(|| GateStepInfo {
            gate_type: GateKind::HumanReview,
            prompt: None,
            timeout_secs: Some(10),
            options: vec![],
        });
        let new = NewStep {
            generation,
            workflow_run_id: run_id.to_string(),
            step_name: step.to_string(),
            role: if child.is_some() { "workflow" } else { "gate" }.to_string(),
            can_commit: false,
            position: 0,
            iteration: 0,
            retry_count: None,
            gate,
            script: None,
        };
        let row = p.insert_step(new, now).expect("insert_step");
        let update = StepUpdate {
            generation,
            status: match child {
                Some(_) => WorkflowStepStatus::Running,
                None => WorkflowStepStatus::Waiting,
            },
            child_run_id: child.map(str::to_string),
            result_text: None,
            context_out: None,
            markers_out: None,
            retry_count: None,
            structured_output: None,
            step_error: None,
            output_file: None,
            failure_cause: None,
        };
        p.update_step(&row, update, now).expect("update_step");
        assert!(p
            .release_lease(run_id, "dead", generation)
            .expect("release_lease"));
    }
}

#[test]
fn the_gate_place_is_free_at_a_persons_gate_and_taken_again_for_the_next_step() {
    let store = pool_store(&[("agent", 1), ("merge", 1)]);
    item_place(&store, "merge", "item-1");
    let mut h = Harness::new(memory(), &store, &[]);
    h.exec.gate_place = Some(gate_place("merge"));
    let def = make_def("wf", vec![call("a", None), review(), call("b", None)]);
    let (run_id, engine) = h.start_on_thread(&def);

    eventually("the place is free at the gate", || {
        (h.review_row(&run_id).is_some() && holding(&store, "merge").is_empty()).then_some(())
    });
    assert!(
        waiters(&store, "merge").is_empty(),
        "nobody waits for a place the run doesn't need yet"
    );
    h.approve_review(&run_id);
    let result = engine.join().expect("the engine's thread");
    assert!(result.all_succeeded && result.suspended.is_none());

    for step in ["a", "b"] {
        assert_eq!(
            holders_of(&h.probe.seen(step)[0], "merge"),
            vec!["item-1".to_string()],
            "{step}"
        );
    }
    assert_eq!(
        holding(&store, "merge"),
        vec!["item-1".to_string()],
        "the run's end leaves the place to its owner"
    );
}

/// A `pr_checks` gate that passes at its third poll, and notes who holds `merge` at each.
struct SlowChecks {
    store: Pools,
    held: Arc<Mutex<Vec<Vec<String>>>>,
}

impl GateResolver for SlowChecks {
    fn gate_kind(&self) -> GateKind {
        GateKind::PrChecks
    }

    fn poll(
        &self,
        _run_id: &str,
        _params: &GateParams,
        _ctx: &dyn RunContext,
    ) -> Result<GatePoll, EngineError> {
        let mut held = self.held.lock().unwrap();
        held.push(holding(&self.store, "merge"));
        Ok(if held.len() < 3 {
            GatePoll::Pending
        } else {
            GatePoll::Approved(None)
        })
    }
}

#[test]
fn an_automatic_gate_keeps_the_gate_place() {
    let store = pool_store(&[("agent", 1), ("merge", 1)]);
    item_place(&store, "merge", "item-1");
    let held = Arc::default();
    let mut h = Harness::new(memory(), &store, &[]);
    h.engine = Arc::new(
        FlowEngineBuilder::new()
            .pool_store(Arc::clone(&store))
            .gate_resolver(SlowChecks {
                store: Arc::clone(&store),
                held: Arc::clone(&held),
            })
            .build()
            .expect("engine"),
    );
    h.exec.gate_place = Some(gate_place("merge"));
    let WorkflowNode::Gate(gate) = review() else {
        unreachable!()
    };
    let checks = WorkflowNode::Gate(GateNode {
        gate_type: GateKind::PrChecks,
        ..gate
    });
    let (_, result) = h.start(&make_def("wf", vec![checks, call("b", None)]));
    assert!(result.all_succeeded && result.suspended.is_none());
    assert_eq!(
        *held.lock().unwrap(),
        vec![vec!["item-1".to_string()]; 3],
        "the item has the place at every poll"
    );
}

fn a_run_whose_gate_place_is_gone_suspends_at_the_step_after_the_gate(
    p: Arc<dyn WorkflowPersistence>,
) {
    let store = pool_store(&[("agent", 1), ("merge", 1)]);
    item_place(&store, "merge", "item-1");
    let mut h = Harness::new(p, &store, &[]);
    h.exec.gate_place = Some(gate_place("merge"));
    let def = make_def("wf", vec![call("a", None), review(), call("b", None)]);
    let (run_id, engine) = h.start_on_thread(&def);
    eventually("the place is free at the gate", || {
        holding(&store, "merge").is_empty().then_some(())
    });
    let other = occupy(&store, "merge", "other-item");
    h.approve_review(&run_id);

    let suspension = engine
        .join()
        .expect("the engine's thread")
        .suspended
        .expect("the run suspended");
    assert_eq!(
        suspension.pool().expect("a pool suspension").as_str(),
        "merge"
    );
    assert_eq!(suspension.step, "b");
    assert!(h.probe.seen("b").is_empty(), "nothing ran after the gate");
    let run = h.run(&run_id);
    assert_eq!(run.status, WorkflowRunStatus::Waiting);
    assert!(run.owner_token.is_none(), "the lease is released");
    let line = waiters(&store, "merge");
    assert_eq!(line.len(), 1);
    assert_eq!(line[0].holder, Holder::queue_item("item-1", "run"));
    assert_eq!(line[0].priority, -7, "the gate place's own priority");

    assert!(store.release(&other).unwrap().is_applied());
    assert_eq!(grant(&store, "merge").len(), 1);
    let resumed = h.resume(&def, &run_id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(h.probe.seen("a").len(), 1);
    assert_eq!(h.probe.seen("b").len(), 1);
    assert_eq!(
        holders_of(&h.probe.seen("b")[0], "merge"),
        vec!["item-1".to_string()]
    );
}

#[test]
fn an_always_step_waits_in_process_for_the_gate_place() {
    let store = pool_store(&[("agent", 1), ("merge", 1)]);
    item_place(&store, "merge", "item-1");
    let mut h = Harness::new(memory(), &store, &[]);
    h.exec.gate_place = Some(gate_place("merge"));
    let def = make_def_with_always("wf", vec![review()], vec![call("cleanup", None)]);
    let (run_id, engine) = h.start_on_thread(&def);
    eventually("the place is free at the gate", || {
        let at_gate = h.review_row(&run_id).is_some();
        (at_gate && holding(&store, "merge").is_empty()).then_some(())
    });
    let other = occupy(&store, "merge", "other-item");
    h.approve_review(&run_id);
    eventually("the item waits in line", || {
        (waiters(&store, "merge").len() == 1).then_some(())
    });
    assert!(h.probe.seen("cleanup").is_empty());
    assert!(store.release(&other).unwrap().is_applied());

    let result = engine.join().expect("the engine's thread");
    assert!(result.suspended.is_none(), "always never suspends");
    assert!(result.all_succeeded);
    assert_eq!(
        holders_of(&h.probe.seen("cleanup")[0], "merge"),
        vec!["item-1".to_string()]
    );
}

#[test]
fn a_parallel_foreach_keeps_the_gate_place_while_a_sibling_works() {
    let store = pool_store(&[("agent", 2), ("merge", 1)]);
    item_place(&store, "merge", "item-1");
    let child = make_def("child", vec![call("delay", None), review()]);
    let mut h =
        Harness::new(memory(), &store, &[child]).with_items(vec![("i1", "one"), ("i2", "two")]);
    h.exec.gate_place = Some(gate_place("merge"));
    let (_, engine) = h.start_on_thread(&make_def("wf", vec![foreach("child", 2, None)]));

    eventually("both children wait, and the place is free", || {
        let children: Vec<String> = h.child_inputs.lock().unwrap().keys().cloned().collect();
        let waiting = children
            .iter()
            .filter(|id| h.review_row(id).is_some())
            .count();
        (waiting == 2 && holding(&store, "merge").is_empty()).then_some(())
    });
    let worked = h.probe.seen("delay");
    assert_eq!(worked.len(), 2);
    for seen in &worked {
        assert_eq!(
            holders_of(seen, "merge"),
            vec!["item-1".to_string()],
            "kept for the second child while the first was at its gate"
        );
    }
    let children: Vec<String> = h.child_inputs.lock().unwrap().keys().cloned().collect();
    for child in &children {
        h.approve_review(child);
    }
    let result = engine.join().expect("the engine's thread");
    assert!(result.all_succeeded && result.suspended.is_none());
}

fn a_tree_resumed_at_an_open_gate_waits_there_and_not_for_the_gate_place(
    p: Arc<dyn WorkflowPersistence>,
) {
    // The tree's engine died while the child waited at its gate, and another item has the
    // place since.
    let store = pool_store(&[("agent", 1), ("merge", 1)]);
    let other = occupy(&store, "merge", "other-item");
    let child_def = make_def("child", vec![review(), call("b", None)]);
    let def = make_def("wf", vec![call_wf("child", None)]);
    let mut h = Harness::new(p, &store, &[child_def]);
    h.exec.gate_place = Some(gate_place("merge"));
    let root = h.new_run("wf", None).id;
    let child = h.new_run("child", Some(&root)).id;
    h.left_row(&root, "workflow:child", Some(&child));
    h.left_row(&child, "review", None);

    let engine = {
        let (h, def, root) = (h.clone(), def.clone(), root.clone());
        std::thread::spawn(move || h.resume(&def, &root))
    };
    eventually("the tree shows its gate again", || {
        matches!(h.run(&root).waiting_on, Some(WaitingOn::Person(_))).then_some(())
    });
    assert!(
        waiters(&store, "merge").is_empty(),
        "the tree waits for a person, not for the pool"
    );
    assert_eq!(h.child_starts.load(Ordering::SeqCst), 0);

    h.approve_review(&child);
    let result = engine.join().expect("the engine's thread");
    let suspension = result.suspended.expect("the pool is full");
    assert_eq!(
        suspension.pool().expect("a pool suspension").as_str(),
        "merge"
    );
    assert!(h.probe.seen("b").is_empty());

    assert!(store.release(&other).unwrap().is_applied());
    assert_eq!(grant(&store, "merge").len(), 1);
    let resumed = h.resume(&def, &root);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(h.probe.seen("b").len(), 1);
}

#[test]
fn a_step_on_the_gate_places_own_pool_uses_that_place() {
    let store = pool_store(&[("agent", 1), ("merge", 1)]);
    item_place(&store, "merge", "item-1");
    let mut h = Harness::new(memory(), &store, &[]);
    h.exec.gate_place = Some(gate_place("merge"));
    let (_, result) = h.start(&make_def("wf", vec![call("a", Some("merge"))]));
    assert!(
        result.all_succeeded && result.suspended.is_none(),
        "the run doesn't wait behind the place held for it"
    );
    assert_eq!(
        holders_of(&h.probe.seen("a")[0], "merge"),
        vec!["item-1".to_string()]
    );
}

// ---------------------------------------------------------------------------
// The pool's size at the step boundary (#386)
// ---------------------------------------------------------------------------

/// The one place in `pool` while the step ran.
fn place_in(seen: &Seen, pool: &str) -> Place {
    let held: Vec<&Place> = seen
        .places
        .iter()
        .filter(|p| p.pool.as_str() == pool)
        .collect();
    assert_eq!(held.len(), 1, "{}: {held:?}", seen.name);
    held[0].clone()
}

/// Two steps on `x`, one after the other.
fn two_steps_on_x() -> WorkflowDef {
    make_def("wf", vec![call("a", Some("x")), call("b", Some("x"))])
}

fn a_pool_set_to_0_during_a_step_holds_the_runs_next_step(make_pools: MakePools) {
    let store = make_pools(&[("agent", 1), ("x", 1)]);
    let h = Harness::new(memory(), &store, &[]);
    let pools = Arc::clone(&store);
    h.probe.during("a", move |_| set_size(&pools, "x", 0));
    let def = two_steps_on_x();
    let (run_id, result) = h.start(&def);

    let suspension = result.suspended.expect("the pool holds nobody new");
    assert_eq!(suspension.pool().expect("a pool suspension").as_str(), "x");
    assert_eq!(suspension.step, "b");
    assert!(h.probe.seen("b").is_empty());
    assert!(places(&store).is_empty());
    assert!(grant(&store, "x").is_empty());
    let line = waiters(&store, "x");
    assert_eq!(line.len(), 1);
    assert_eq!(line[0].holder, Holder::run(run_id.clone(), "b"));

    set_size(&store, "x", 1);
    assert_eq!(grant(&store, "x"), vec![Holder::run(run_id.clone(), "b")]);
    let resumed = h.resume(&def, &run_id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(h.probe.seen("a").len(), 1);
    assert_eq!(h.probe.seen("b").len(), 1);
    assert!(places(&store).is_empty());
}

fn of_three_runs_in_a_pool_lowered_to_2_exactly_one_gives_way(make_pools: MakePools) {
    let store = make_pools(&[("agent", 1), ("x", 3)]);
    let h = Harness::new(memory(), &store, &[]);
    let pools = Arc::clone(&store);
    let barrier = Barrier::new(3);
    h.probe.during("a", move |_| {
        // All three hold a place; one of them lowers the size, and they end the step together.
        if barrier.wait().is_leader() {
            set_size(&pools, "x", 2);
        }
        barrier.wait();
    });
    let def = two_steps_on_x();
    let runs: Vec<_> = (0..3).map(|_| h.start_on_thread(&def)).collect();
    let mut gave_way = Vec::new();
    for (run_id, engine) in runs {
        let result = engine.join().expect("the engine's thread");
        if result.suspended.is_some() {
            gave_way.push(run_id);
        } else {
            assert!(result.all_succeeded);
        }
    }
    assert_eq!(gave_way.len(), 1, "one place was over the size");
    assert_eq!(h.probe.seen("b").len(), 2);

    let run_id = &gave_way[0];
    assert_eq!(grant(&store, "x"), vec![Holder::run(run_id.clone(), "b")]);
    assert!(h.resume(&def, run_id).all_succeeded);
    assert_eq!(h.probe.seen("b").len(), 3);
}

fn a_kept_place_is_not_given_to_a_waiting_run(make_pools: MakePools) {
    let store = make_pools(&[("agent", 1), ("x", 1)]);
    let h = Harness::new(memory(), &store, &[]);
    let pools = Arc::clone(&store);
    h.probe.during("a", move |_| {
        let other = Holder::run("other-run", "elsewhere");
        let lease = chrono::Duration::minutes(5);
        let place = pools
            .acquire(&PoolKey::new("x"), &other, -1, lease, chrono::Utc::now())
            .expect("acquire");
        assert!(place.is_none(), "the run holds the only place");
    });
    let (run_id, result) = h.start(&two_steps_on_x());
    assert!(result.all_succeeded && result.suspended.is_none());
    let a = place_in(&h.probe.seen("a")[0], "x");
    let b = place_in(&h.probe.seen("b")[0], "x");
    assert_eq!(b.holder.id(), run_id);
    assert_eq!(b.token, a.token, "the same place");
    assert_eq!(b.granted_at, a.granted_at);
    let line = waiters(&store, "x");
    assert_eq!(line.len(), 1, "the other run still waits");
    assert_eq!(line[0].holder.id(), "other-run");
}

fn a_raise_that_ended_no_longer_counts_at_the_next_step(make_pools: MakePools) {
    let store = make_pools(&[("agent", 1), ("x", 1)]);
    let h = Harness::new(memory(), &store, &[]);
    let pools = Arc::clone(&store);
    h.probe.during("a", move |_| {
        let now = chrono::Utc::now();
        let until = now + chrono::Duration::seconds(1);
        pools
            .set_capacity(&PoolKey::new("x"), 2, Some(until), now)
            .expect("set_capacity");
        occupy(&pools, "x", "other-run");
        while chrono::Utc::now() <= until {
            std::thread::sleep(Duration::from_millis(20));
        }
    });
    let def = two_steps_on_x();
    let (run_id, result) = h.start(&def);
    let suspension = result.suspended.expect("two holders, and one place again");
    assert_eq!(suspension.step, "b");
    assert_eq!(
        places(&store),
        vec![("x".to_string(), "other-run".to_string())]
    );

    set_size(&store, "x", 2);
    assert_eq!(grant(&store, "x").len(), 1);
    assert!(h.resume(&def, &run_id).all_succeeded);
    assert_eq!(h.probe.seen("b").len(), 1);
}

fn the_place_names_the_step_that_runs(make_pools: MakePools) {
    let def = make_def("wf", vec![call("a", None), call("b", None)]);
    for with_start_place in [false, true] {
        let store = make_pools(&[("agent", 1)]);
        let mut h = Harness::new(memory(), &store, &[]);
        if with_start_place {
            h.exec.start_place = Some(item_place(&store, "agent", "item-1"));
        }
        let (run_id, result) = h.start(&def);
        assert!(result.all_succeeded && result.suspended.is_none());
        for step in ["a", "b"] {
            assert_eq!(
                place_in(&h.probe.seen(step)[0], "agent").holder,
                Holder::run(run_id.clone(), step),
                "with a start place: {with_start_place}"
            );
        }
    }
}

fn a_child_goes_on_under_its_parents_place_in_a_pool_set_to_0(make_pools: MakePools) {
    let store = make_pools(&[("agent", 1), ("x", 1)]);
    let child = make_def("child", vec![call("c", Some("x")), call("d", Some("x"))]);
    let h = Harness::new(memory(), &store, &[child]);
    let pools = Arc::clone(&store);
    h.probe.during("c", move |_| set_size(&pools, "x", 0));
    let def = make_def(
        "wf",
        vec![call_wf("child", Some("x")), call("b", Some("x"))],
    );
    let (run_id, result) = h.start(&def);

    let d = h.probe.seen("d");
    assert_eq!(
        d.len(),
        1,
        "the parent holds the place until the child ends"
    );
    assert_eq!(holders_of(&d[0], "x"), vec![run_id.clone()]);
    let suspension = result.suspended.expect("the parent gives way now");
    assert_eq!(suspension.run_id, run_id);
    assert_eq!(suspension.step, "b");
    assert!(h.probe.seen("b").is_empty());

    set_size(&store, "x", 1);
    assert_eq!(grant(&store, "x").len(), 1);
    assert!(h.resume(&def, &run_id).all_succeeded);
    assert_eq!(h.probe.seen("b").len(), 1);
    assert_eq!(h.child_starts.load(Ordering::SeqCst), 1);
}

fn an_always_step_waits_in_process_in_a_pool_set_to_0(make_pools: MakePools) {
    let store = make_pools(&[("agent", 1), ("x", 1)]);
    let h = Harness::new(memory(), &store, &[]);
    let pools = Arc::clone(&store);
    h.probe.during("a", move |_| set_size(&pools, "x", 0));
    let def = make_def_with_always(
        "wf",
        vec![script("s", "true", None)],
        vec![call("a", Some("x")), call("b", Some("x"))],
    );
    let (run_id, engine) = h.start_on_thread(&def);
    eventually("the run waits in line", || {
        (waiters(&store, "x").len() == 1).then_some(())
    });
    assert!(h.probe.seen("b").is_empty());
    assert!(holding(&store, "x").is_empty());

    set_size(&store, "x", 1);
    let result = engine.join().expect("the engine's thread");
    assert!(result.suspended.is_none(), "always never suspends");
    assert!(result.all_succeeded);
    assert_eq!(holders_of(&h.probe.seen("b")[0], "x"), vec![run_id]);
}

fn a_gate_place_in_a_pool_set_to_0_goes_back_at_the_next_step(make_pools: MakePools) {
    let store = make_pools(&[("agent", 1), ("merge", 1)]);
    item_place(&store, "merge", "item-1");
    let mut h = Harness::new(memory(), &store, &[]);
    h.exec.gate_place = Some(gate_place("merge"));
    let pools = Arc::clone(&store);
    h.probe.during("a", move |_| set_size(&pools, "merge", 0));
    let def = make_def("wf", vec![call("a", None), call("b", None)]);
    let (run_id, result) = h.start(&def);

    let suspension = result.suspended.expect("the run suspends");
    assert_eq!(
        suspension.pool().expect("a pool suspension").as_str(),
        "merge"
    );
    assert_eq!(suspension.step, "b");
    assert!(h.probe.seen("b").is_empty());
    assert!(
        places(&store).is_empty(),
        "the run's agent place is free too"
    );
    let line = waiters(&store, "merge");
    assert_eq!(line.len(), 1);
    assert_eq!(line[0].holder, Holder::queue_item("item-1", "run"));
    assert_eq!(line[0].priority, -7);

    set_size(&store, "merge", 1);
    assert_eq!(grant(&store, "merge").len(), 1);
    let resumed = h.resume(&def, &run_id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    let b = h.probe.seen("b");
    assert_eq!(b.len(), 1);
    assert_eq!(holders_of(&b[0], "merge"), vec!["item-1".to_string()]);
}

fn a_gate_place_is_kept_in_a_pool_set_to_0_while_a_sibling_works(make_pools: MakePools) {
    let store = make_pools(&[("agent", 2), ("merge", 1)]);
    item_place(&store, "merge", "item-1");
    let child = make_def("child", vec![call("one", None), call("two", None)]);
    let mut h =
        Harness::new(memory(), &store, &[child]).with_items(vec![("i1", "one"), ("i2", "two")]);
    h.exec.gate_place = Some(gate_place("merge"));
    let (pools, probe) = (Arc::clone(&store), h.probe.clone());
    let barrier = Barrier::new(2);
    h.probe.during("one", move |item| {
        barrier.wait();
        if item == "i1" {
            set_size(&pools, "merge", 0);
            return;
        }
        // i2 works until i1 is in its next step, and then the pool has its size again.
        eventually("the other child goes on", || {
            (!probe.seen("two").is_empty()).then_some(())
        });
        set_size(&pools, "merge", 1);
    });
    let (_, result) = h.start(&make_def("wf", vec![foreach("child", 2, None)]));
    assert!(result.all_succeeded && result.suspended.is_none());
    let two = h.probe.seen("two");
    assert_eq!(two.len(), 2);
    for seen in &two {
        assert_eq!(holders_of(seen, "merge"), vec!["item-1".to_string()]);
    }
}

// ---------------------------------------------------------------------------
// The host's shutdown flag ends a wait in the process (#391)
// ---------------------------------------------------------------------------

/// Give `h`'s runs a shutdown flag, and a poll interval far longer than the tests allow, so
/// only a check between polls can end a wait in time.
fn with_shutdown_flag(h: &mut Harness) -> Arc<AtomicBool> {
    let flag = Arc::new(AtomicBool::new(false));
    h.exec.shutdown = Some(Arc::clone(&flag));
    h.exec.poll_interval = Duration::from_secs(30);
    flag
}

/// The result of the run on `engine`, which must end within `limit`. Never a bare `join`: a
/// wait that doesn't end must fail the test, not hang it.
fn ends_within(limit: Duration, engine: std::thread::JoinHandle<WorkflowResult>) -> WorkflowResult {
    let deadline = std::time::Instant::now() + limit;
    while !engine.is_finished() {
        assert!(
            std::time::Instant::now() < deadline,
            "the run still waits after {limit:?}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    engine.join().expect("the engine's thread")
}

fn cancel_reason(result: &WorkflowResult) -> Option<CancellationReason> {
    result
        .extensions
        .get::<RunCancellationCause>()
        .map(|cause| cause.reason.clone())
}

fn in_line(store: &Pools, pool: &str) {
    eventually("the run is in the pool's line", || {
        (waiters(store, pool).len() == 1).then_some(())
    });
}

/// `result` and the stored status of `run_id` say an engine shutdown cancelled it.
fn assert_shut_down(h: &Harness, run_id: &str, result: &WorkflowResult) {
    assert!(result.suspended.is_none());
    assert!(!result.all_succeeded);
    assert_eq!(
        cancel_reason(result),
        Some(CancellationReason::EngineShutdown)
    );
    assert_eq!(h.run(run_id).status, WorkflowRunStatus::Cancelled);
}

/// A run whose `always` step `a` needs pool `x`.
fn always_on_x() -> WorkflowDef {
    make_def_with_always(
        "wf",
        vec![script("s", "true", None)],
        vec![call("a", Some("x"))],
    )
}

impl Harness {
    /// Start the child `name` on a thread of its own as a run that never suspends, cancelled
    /// through `cancellation`.
    fn start_never_suspending(
        &self,
        name: &str,
        cancellation: CancellationToken,
    ) -> std::thread::JoinHandle<WorkflowResult> {
        let parent = self.new_run("parent", None);
        let (h, name) = (self.clone(), name.to_string());
        std::thread::spawn(move || {
            let ctx = h
                .state(&parent.id, "parent")
                .child_workflow_context()
                .with_never_suspend(true);
            let input = ChildWorkflowInput {
                inputs: HashMap::new(),
                iteration: 0,
                as_identity: None,
                depth: 1,
                parent_step_id: None,
                cancellation,
            };
            h.execute_child(&name, &ctx, input).expect("run_child")
        })
    }

    /// The only child run started so far.
    fn only_child(&self) -> String {
        let children: Vec<String> = self.child_inputs.lock().unwrap().keys().cloned().collect();
        assert_eq!(children.len(), 1);
        children[0].clone()
    }
}

#[test]
fn the_shutdown_flag_ends_a_wait_in_always() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    occupy(&store, "x", "other-run");
    let mut h = Harness::new(memory(), &store, &[]);
    let flag = with_shutdown_flag(&mut h);
    let (run_id, engine) = h.start_on_thread(&always_on_x());
    in_line(&store, "x");

    flag.store(true, Ordering::SeqCst);
    let result = ends_within(Duration::from_secs(1), engine);
    assert_shut_down(&h, &run_id, &result);
    assert!(waiters(&store, "x").is_empty());
    assert!(h.probe.seen("a").is_empty());
}

#[test]
fn the_shutdown_flag_ends_the_wait_of_a_run_that_never_suspends() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    occupy(&store, "x", "other-run");
    let child = make_def("child", vec![call("a", Some("x"))]);
    let mut h = Harness::new(memory(), &store, &[child]);
    let flag = with_shutdown_flag(&mut h);
    let engine = h.start_never_suspending("child", CancellationToken::new());
    in_line(&store, "x");

    flag.store(true, Ordering::SeqCst);
    let result = ends_within(Duration::from_secs(1), engine);
    assert_shut_down(&h, &h.only_child(), &result);
    assert!(waiters(&store, "x").is_empty());
    assert!(h.probe.seen("a").is_empty());
}

#[test]
fn the_shutdown_flag_ends_a_waiting_child_and_its_parent_without_a_retry() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    occupy(&store, "x", "other-run");
    let child = make_def("child", vec![call("a", Some("x"))]);
    let WorkflowNode::CallWorkflow(node) = call_wf("child", None) else {
        unreachable!("call_wf() builds a call workflow node");
    };
    let def = make_def_with_always(
        "wf",
        vec![script("s", "true", None)],
        vec![WorkflowNode::CallWorkflow(CallWorkflowNode {
            retries: 2,
            ..node
        })],
    );
    let mut h = Harness::new(memory(), &store, &[child]);
    let flag = with_shutdown_flag(&mut h);
    let (run_id, engine) = h.start_on_thread(&def);
    in_line(&store, "x");

    flag.store(true, Ordering::SeqCst);
    let result = ends_within(Duration::from_secs(1), engine);
    assert_shut_down(&h, &run_id, &result);
    assert_eq!(h.child_starts.load(Ordering::SeqCst), 1, "no retry");
    assert_eq!(
        h.run(&h.only_child()).status,
        WorkflowRunStatus::Cancelled,
        "the child"
    );
    assert!(waiters(&store, "x").is_empty());
    assert!(h.probe.seen("a").is_empty());
}

#[test]
fn the_shutdown_flag_ends_a_waiting_foreach_child_and_its_parent() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    occupy(&store, "x", "other-run");
    let child = make_def("child", vec![call("a", Some("x"))]);
    let def = make_def_with_always(
        "wf",
        vec![script("s", "true", None)],
        vec![foreach("child", 1, None)],
    );
    let mut h = Harness::new(memory(), &store, &[child]).with_items(vec![("i1", "one")]);
    let flag = with_shutdown_flag(&mut h);
    let (run_id, engine) = h.start_on_thread(&def);
    in_line(&store, "x");

    flag.store(true, Ordering::SeqCst);
    let result = ends_within(Duration::from_secs(1), engine);
    assert_shut_down(&h, &run_id, &result);
    assert_eq!(h.run(&h.only_child()).status, WorkflowRunStatus::Cancelled);
    assert!(waiters(&store, "x").is_empty());
    assert!(h.probe.seen("a").is_empty());
}

#[test]
fn the_shutdown_flag_ends_the_wait_for_the_gate_place() {
    let store = pool_store(&[("agent", 1), ("merge", 1)]);
    item_place(&store, "merge", "item-1");
    let mut h = Harness::new(memory(), &store, &[]);
    h.exec.gate_place = Some(gate_place("merge"));
    let flag = with_shutdown_flag(&mut h);
    // The gate must see its answer soon, so this test polls often.
    h.exec.poll_interval = Duration::from_millis(20);
    let def = make_def_with_always("wf", vec![review()], vec![call("cleanup", None)]);
    let (run_id, engine) = h.start_on_thread(&def);
    eventually("the place is free at the gate", || {
        let at_gate = h.review_row(&run_id).is_some();
        (at_gate && holding(&store, "merge").is_empty()).then_some(())
    });
    occupy(&store, "merge", "other-item");
    h.approve_review(&run_id);
    in_line(&store, "merge");

    flag.store(true, Ordering::SeqCst);
    let result = ends_within(Duration::from_secs(1), engine);
    assert_shut_down(&h, &run_id, &result);
    assert!(waiters(&store, "merge").is_empty());
    assert!(h.probe.seen("cleanup").is_empty());
}

#[test]
fn a_run_whose_shutdown_flag_is_set_before_it_starts_does_not_wait() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    occupy(&store, "x", "other-run");
    let mut h = Harness::new(memory(), &store, &[]);
    with_shutdown_flag(&mut h).store(true, Ordering::SeqCst);
    let (run_id, engine) = h.start_on_thread(&always_on_x());
    // More than a second: the run's script step, which doesn't see the flag, runs first.
    let result = ends_within(Duration::from_secs(5), engine);
    assert_shut_down(&h, &run_id, &result);
    assert!(waiters(&store, "x").is_empty());
    assert!(h.probe.seen("a").is_empty());
}

#[test]
fn cancel_run_during_a_wait_keeps_its_reason_and_leaves_the_shutdown_flag_unset() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    occupy(&store, "x", "other-run");
    let mut h = Harness::new(memory(), &store, &[]);
    let flag = with_shutdown_flag(&mut h);
    let (run_id, engine) = h.start_on_thread(&always_on_x());
    in_line(&store, "x");

    let reason = CancellationReason::UserRequested(Some("stop".to_string()));
    h.engine
        .cancel_run(&run_id, reason.clone())
        .expect("the run is active");
    let result = ends_within(Duration::from_secs(1), engine);
    assert!(!flag.load(Ordering::SeqCst));
    assert_eq!(cancel_reason(&result), Some(reason));
    assert_eq!(h.run(&run_id).status, WorkflowRunStatus::Cancelled);
    assert!(waiters(&store, "x").is_empty());
}

#[test]
fn a_cancelled_token_alone_ends_a_wait() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    occupy(&store, "x", "other-run");
    let child = make_def("child", vec![call("a", Some("x"))]);
    let mut h = Harness::new(memory(), &store, &[child]);
    let flag = with_shutdown_flag(&mut h);
    let token = CancellationToken::new();
    let engine = h.start_never_suspending("child", token.clone());
    in_line(&store, "x");

    token.cancel(CancellationReason::Timeout);
    let result = ends_within(Duration::from_secs(1), engine);
    assert!(!flag.load(Ordering::SeqCst));
    assert_eq!(cancel_reason(&result), Some(CancellationReason::Timeout));
    assert_eq!(h.run(&h.only_child()).status, WorkflowRunStatus::Cancelled);
    assert!(waiters(&store, "x").is_empty());
    assert!(h.probe.seen("a").is_empty());
}

#[test]
fn a_cancel_written_to_the_store_alone_ends_a_wait() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    occupy(&store, "x", "other-run");
    let mut h = Harness::new(memory(), &store, &[]);
    let flag = with_shutdown_flag(&mut h);
    // The store is read between polls.
    h.exec.poll_interval = Duration::from_millis(20);
    let run = h.new_run("wf", None);
    let heartbeat = Arc::new(AtomicI64::new(0));
    let engine = {
        let (h, id, heartbeat) = (h.clone(), run.id.clone(), Arc::clone(&heartbeat));
        std::thread::spawn(move || {
            let mut state = h.state(&id, "wf");
            state.last_heartbeat_at = heartbeat;
            h.engine.run(&always_on_x(), &mut state).expect("run")
        })
    };
    in_line(&store, "x");

    let write = h
        .persistence
        .update_run_status(
            &run.id,
            WorkflowRunStatus::Cancelling,
            None,
            None,
            chrono::Utc::now(),
        )
        .expect("mark cancelling");
    assert_eq!(
        write,
        runkon_flow::traits::persistence::RunStatusWrite::Applied
    );
    // The engine reads the store at most every 5 seconds; make the next read due now.
    heartbeat.store(0, Ordering::SeqCst);
    let result = ends_within(Duration::from_secs(1), engine);
    assert!(!flag.load(Ordering::SeqCst));
    assert_eq!(
        cancel_reason(&result),
        Some(CancellationReason::UserRequested(None))
    );
    assert_eq!(h.run(&run.id).status, WorkflowRunStatus::Cancelled);
    assert!(waiters(&store, "x").is_empty());
    assert!(h.probe.seen("a").is_empty());
}

#[test]
fn cancelling_one_run_leaves_another_with_the_same_shutdown_flag_waiting() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    let place = occupy(&store, "x", "other-run");
    let mut h = Harness::new(memory(), &store, &[]);
    let flag = with_shutdown_flag(&mut h);
    h.exec.poll_interval = Duration::from_millis(20);
    let (first, first_engine) = h.start_on_thread(&always_on_x());
    let (second, second_engine) = h.start_on_thread(&always_on_x());
    eventually("both runs are in the pool's line", || {
        (waiters(&store, "x").len() == 2).then_some(())
    });

    h.engine
        .cancel_run(&first, CancellationReason::UserRequested(None))
        .expect("the run is active");
    ends_within(Duration::from_secs(1), first_engine);
    std::thread::sleep(Duration::from_millis(200));
    assert!(!flag.load(Ordering::SeqCst));
    assert!(!second_engine.is_finished());
    assert_eq!(waiters(&store, "x").len(), 1);

    assert!(store.release(&place).expect("release").is_applied());
    let result = ends_within(Duration::from_secs(5), second_engine);
    assert_eq!(cancel_reason(&result), None);
    assert_eq!(h.run(&second).status, WorkflowRunStatus::Completed);
}

#[test]
fn a_foreach_child_that_loses_its_lease_leaves_its_sibling_waiting() {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    let place = occupy(&store, "x", "other-run");
    let child = make_def("child", vec![call("a", Some("x"))]);
    let def = make_def_with_always(
        "wf",
        vec![script("s", "true", None)],
        vec![foreach("child", 2, None)],
    );
    let mut h =
        Harness::new(memory(), &store, &[child]).with_items(vec![("i1", "one"), ("i2", "two")]);
    let flag = with_shutdown_flag(&mut h);
    h.exec.poll_interval = Duration::from_millis(20);
    let (run_id, engine) = h.start_on_thread(&def);
    eventually("both children are in the pool's line", || {
        (waiters(&store, "x").len() == 2).then_some(())
    });

    let child_id = h.child_inputs.lock().unwrap().keys().next().cloned();
    h.engine
        .cancel_run(&child_id.expect("a child"), CancellationReason::LeaseLost)
        .expect("the child is active");
    eventually("the child left the line", || {
        (waiters(&store, "x").len() == 1).then_some(())
    });
    std::thread::sleep(Duration::from_millis(200));
    assert!(!flag.load(Ordering::SeqCst));
    assert!(!engine.is_finished());
    assert_eq!(waiters(&store, "x").len(), 1);

    assert!(store.release(&place).expect("release").is_applied());
    let result = ends_within(Duration::from_secs(5), engine);
    assert_eq!(cancel_reason(&result), None);
    assert_eq!(h.probe.seen("a").len(), 1, "the sibling ran its step");
    assert_ne!(h.run(&run_id).status, WorkflowRunStatus::Cancelled);
}

// ---------------------------------------------------------------------------
// Long tool calls: an agent step gives its place back while its agent waits (#378)
// ---------------------------------------------------------------------------

against_both_pool_stores!(
    a_long_tool_call_lends_the_place_to_another_run,
    short_subagent_and_overlapping_calls_keep_the_place,
    nothing_changes_with_the_setting_off_or_without_reports,
    a_step_that_completes_while_its_place_is_away_leaves_none,
    a_step_that_fails_while_its_place_is_away_leaves_none_and_its_retry_asks_again,
    a_step_cancelled_while_its_place_is_away_leaves_none,
    a_step_that_times_out_while_its_place_is_away_leaves_none,
    a_run_whose_step_ended_with_its_place_away_waits_for_one_and_resumes,
    the_runs_setting_overrides_the_engines,
);

const LONG_CALL: Duration = Duration::from_millis(50);
const GIVE_BACK: LongToolCalls = LongToolCalls::GiveBackAfter(LONG_CALL);

enum Tool {
    Start(&'static str, bool),
    End(&'static str),
    Finish,
}

/// Drives the agent of the `call` step of a name: it reports the tool calls it is told to,
/// in order, and returns once told to finish (each attempt of the step once).
struct Agent(std::sync::mpsc::Sender<Tool>);

impl Agent {
    fn of(h: &Harness, step: &str) -> Self {
        let (tx, rx) = std::sync::mpsc::channel();
        let rx = Mutex::new(rx);
        let probe = h.probe.clone();
        let name = step.to_string();
        h.probe.during(step, move |_| {
            let reporter = probe.reporter(&name);
            let rx = rx.lock().unwrap();
            while let Ok(tool) = rx.recv() {
                match (tool, &reporter) {
                    (Tool::Finish, _) => return,
                    (Tool::Start(id, runs_agent), Some(r)) => r.started(id, runs_agent),
                    (Tool::End(id), Some(r)) => r.ended(id),
                    _ => {}
                }
            }
        });
        Self(tx)
    }

    fn start(&self, id: &'static str) {
        self.0.send(Tool::Start(id, false)).expect("the agent");
    }

    fn start_subagent(&self, id: &'static str) {
        self.0.send(Tool::Start(id, true)).expect("the agent");
    }

    fn end(&self, id: &'static str) {
        self.0.send(Tool::End(id)).expect("the agent");
    }

    fn finish(&self) {
        self.0.send(Tool::Finish).expect("the agent");
    }
}

impl Harness {
    /// The same harness with an engine whose agent steps give places back as `setting` says.
    fn long_tool_calls(mut self, store: &Pools, setting: LongToolCalls) -> Self {
        self.engine = Arc::new(
            FlowEngineBuilder::new()
                .pool_store(Arc::clone(store))
                .gate_resolver(PendingReview)
                .event_sink(Box::new(ForwardSink(Arc::clone(&self.events))))
                .long_tool_calls(setting)
                .build()
                .expect("engine"),
        );
        self
    }
}

/// Whether `pool` is held by exactly `runs`, in any order.
fn held_by(store: &Pools, pool: &str, runs: &[&String]) -> bool {
    let mut held = holding(store, pool);
    held.sort();
    let mut want: Vec<String> = runs.iter().map(|r| r.to_string()).collect();
    want.sort();
    held == want
}

/// Check, over `span`, that `pool` stays held by `runs` exactly.
fn stays_held(store: &Pools, pool: &str, runs: &[&String], span: Duration) {
    let end = std::time::Instant::now() + span;
    while std::time::Instant::now() < end {
        assert!(
            held_by(store, pool, runs),
            "pool {pool} held by {:?}, not {runs:?}",
            holding(store, pool)
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Start `def`, whose step `step` takes a place in the agent pool, and have the step's agent
/// start a long tool call `t`, until the run has given its place back.
fn lend(
    h: &Harness,
    store: &Pools,
    def: &WorkflowDef,
    step: &str,
) -> (String, std::thread::JoinHandle<WorkflowResult>, Agent) {
    let agent = Agent::of(h, step);
    let (run, engine) = h.start_on_thread(def);
    eventually("the step holds its place", || {
        held_by(store, "agent", &[&run]).then_some(())
    });
    agent.start("t");
    eventually("the place is given back during the long call", || {
        holding(store, "agent").is_empty().then_some(())
    });
    (run, engine, agent)
}

/// `call(name, None)`, with `retries` and `timeout`.
fn call_with(name: &str, retries: u32, timeout: Option<&str>) -> WorkflowNode {
    let WorkflowNode::Call(node) = call(name, None) else {
        unreachable!("call() builds a call node");
    };
    WorkflowNode::Call(CallNode {
        retries,
        timeout: timeout.map(str::to_string),
        ..node
    })
}

fn a_long_tool_call_lends_the_place_to_another_run(make_pools: MakePools) {
    let store = make_pools(&[("agent", 1)]);
    let h = Harness::new(memory(), &store, &[]).long_tool_calls(&store, GIVE_BACK);
    let (a, a_engine, first) = lend(&h, &store, &make_def("wa", vec![call("a", None)]), "a");

    // Another run's agent step starts meanwhile.
    let second = Agent::of(&h, "b");
    let (b, b_engine) = h.start_on_thread(&make_def("wb", vec![call("b", None)]));
    eventually("the second run's agent step starts", || {
        held_by(&store, "agent", &[&b]).then_some(())
    });
    assert_eq!(holders_of(&h.probe.seen("b")[0], "agent"), vec![b.clone()]);

    // The call ends: the first run has its place back at once, over the size.
    first.end("t");
    eventually("the first run takes its place back", || {
        held_by(&store, "agent", &[&a, &b]).then_some(())
    });
    // Its agent goes on: a new call is reported, and the run holds the place throughout.
    first.start("t2");
    first.end("t2");
    stays_held(&store, "agent", &[&a, &b], LONG_CALL);

    // While the pool is over its size, nobody new is granted.
    let (c, result) = h.start(&make_def("wc", vec![call("c", None)]));
    let suspension = result.suspended.expect("the pool is over its size");
    assert_eq!(
        suspension.pool().expect("a pool suspension").as_str(),
        "agent"
    );
    assert!(h.probe.seen("c").is_empty());
    assert!(grant(&store, "agent").is_empty());

    first.finish();
    second.finish();
    assert!(a_engine.join().expect("the engine's thread").all_succeeded);
    assert!(b_engine.join().expect("the engine's thread").all_succeeded);
    assert!(holding(&store, "agent").is_empty());
    let line = waiters(&store, "agent");
    assert_eq!(line.len(), 1);
    assert_eq!(line[0].holder.id(), c);
}

fn short_subagent_and_overlapping_calls_keep_the_place(make_pools: MakePools) {
    const SHORT: [&str; 8] = ["s0", "s1", "s2", "s3", "s4", "s5", "s6", "s7"];
    let threshold = Duration::from_millis(300);
    let store = make_pools(&[("agent", 1)]);
    let h = Harness::new(memory(), &store, &[])
        .long_tool_calls(&store, LongToolCalls::GiveBackAfter(threshold));
    let agent = Agent::of(&h, "a");
    let (a, engine) = h.start_on_thread(&make_def("wf", vec![call("a", None)]));
    eventually("the step holds its place", || {
        held_by(&store, "agent", &[&a]).then_some(())
    });

    // A short call.
    agent.start("short");
    agent.end("short");
    stays_held(&store, "agent", &[&a], threshold * 2);

    // A call that runs a subagent.
    agent.start_subagent("task");
    stays_held(&store, "agent", &[&a], threshold * 2);
    agent.end("task");

    // A long call next to short ones that keep starting.
    agent.start("long");
    let mut previous = None;
    for short in SHORT {
        agent.start(short);
        if let Some(previous) = previous {
            agent.end(previous);
        }
        previous = Some(short);
        stays_held(&store, "agent", &[&a], threshold / 5);
    }
    // Only the long call is left: the place goes back, and a new call takes it back at once.
    agent.end(previous.expect("a short call"));
    eventually("the place is given back", || {
        holding(&store, "agent").is_empty().then_some(())
    });
    agent.start("next");
    eventually("a new call takes the place back", || {
        held_by(&store, "agent", &[&a]).then_some(())
    });

    agent.finish();
    assert!(engine.join().expect("the engine's thread").all_succeeded);
    assert!(holding(&store, "agent").is_empty());
}

fn nothing_changes_with_the_setting_off_or_without_reports(make_pools: MakePools) {
    let store = make_pools(&[("agent", 1)]);

    // The setting off (the default): the step gets no reporter and keeps its place.
    let h = Harness::new(memory(), &store, &[]);
    let agent = Agent::of(&h, "a");
    let (a, engine) = h.start_on_thread(&make_def("wf", vec![call("a", None)]));
    eventually("the step holds its place", || {
        held_by(&store, "agent", &[&a]).then_some(())
    });
    agent.start("t");
    stays_held(&store, "agent", &[&a], LONG_CALL * 4);
    assert!(h.probe.reporter("a").is_none());
    agent.finish();
    assert!(engine.join().expect("the engine's thread").all_succeeded);

    // The setting on, and an agent that reports no tool calls.
    let h = Harness::new(memory(), &store, &[]).long_tool_calls(&store, GIVE_BACK);
    let agent = Agent::of(&h, "a");
    let (a, engine) = h.start_on_thread(&make_def("wf", vec![call("a", None)]));
    eventually("the step holds its place", || {
        held_by(&store, "agent", &[&a]).then_some(())
    });
    stays_held(&store, "agent", &[&a], LONG_CALL * 4);
    assert!(h.probe.reporter("a").is_some());
    agent.finish();
    assert!(engine.join().expect("the engine's thread").all_succeeded);
    assert!(holding(&store, "agent").is_empty());
}

fn a_step_that_completes_while_its_place_is_away_leaves_none(make_pools: MakePools) {
    let store = make_pools(&[("agent", 1)]);
    let h = Harness::new(memory(), &store, &[]).long_tool_calls(&store, GIVE_BACK);
    let def = make_def("wf", vec![call("a", None), call("b", None)]);
    let (run, engine, agent) = lend(&h, &store, &def, "a");
    agent.finish();
    let result = engine.join().expect("the engine's thread");
    assert!(result.all_succeeded && result.suspended.is_none());
    // The next step took a place at its boundary.
    assert_eq!(holders_of(&h.probe.seen("b")[0], "agent"), vec![run]);
    assert!(holding(&store, "agent").is_empty());
    // The call ends late: nothing is taken back.
    h.probe.reporter("a").expect("a reporter").ended("t");
    assert!(holding(&store, "agent").is_empty());
}

fn a_step_that_fails_while_its_place_is_away_leaves_none_and_its_retry_asks_again(
    make_pools: MakePools,
) {
    let store = make_pools(&[("agent", 1)]);
    let h = Harness::new(memory(), &store, &[]).long_tool_calls(&store, GIVE_BACK);
    let def = make_def("wf", vec![call_with("fail", 1, None)]);
    let (run, engine, agent) = lend(&h, &store, &def, "fail");
    let reporter = h.probe.reporter("fail").expect("a reporter");
    agent.finish();
    // The retry asks for the place again before its agent starts.
    eventually("the retry holds the place", || {
        (h.probe.seen("fail").len() == 2).then_some(())
    });
    assert_eq!(holders_of(&h.probe.seen("fail")[1], "agent"), vec![run]);
    agent.finish();
    let result = engine.join().expect("the engine's thread");
    assert!(!result.all_succeeded);
    assert!(holding(&store, "agent").is_empty());
    // The first attempt's call ends late: nothing is taken back.
    reporter.ended("t");
    assert!(holding(&store, "agent").is_empty());
}

fn a_step_cancelled_while_its_place_is_away_leaves_none(make_pools: MakePools) {
    let store = make_pools(&[("agent", 1)]);
    let h = Harness::new(memory(), &store, &[]).long_tool_calls(&store, GIVE_BACK);
    let def = make_def("wf", vec![call("a", None)]);
    let (run, engine, agent) = lend(&h, &store, &def, "a");
    h.engine
        .cancel_run(&run, CancellationReason::UserRequested(None))
        .expect("cancel_run");
    // The call ends after the cancel: the place isn't taken back.
    agent.end("t");
    stays_held(&store, "agent", &[], LONG_CALL * 2);
    agent.finish();
    engine.join().expect("the engine's thread");
    assert_eq!(h.run(&run).status, WorkflowRunStatus::Cancelled);
    assert!(holding(&store, "agent").is_empty());
}

fn a_step_that_times_out_while_its_place_is_away_leaves_none(make_pools: MakePools) {
    let store = make_pools(&[("agent", 1)]);
    let h = Harness::new(memory(), &store, &[]).long_tool_calls(&store, GIVE_BACK);
    let def = make_def("wf", vec![call_with("a", 0, Some("300ms"))]);
    let (run, engine, agent) = lend(&h, &store, &def, "a");
    std::thread::sleep(Duration::from_millis(400));
    // The call ends after the timeout: the place isn't taken back.
    agent.end("t");
    stays_held(&store, "agent", &[], LONG_CALL * 2);
    agent.finish();
    let result = engine.join().expect("the engine's thread");
    assert!(!result.all_succeeded);
    let step = h
        .steps(&run)
        .into_iter()
        .find(|s| s.step_name == "a")
        .expect("the step's row");
    assert_eq!(step.status, WorkflowStepStatus::TimedOut);
    assert!(holding(&store, "agent").is_empty());
}

fn a_run_whose_step_ended_with_its_place_away_waits_for_one_and_resumes(make_pools: MakePools) {
    let store = make_pools(&[("agent", 1)]);
    let h = Harness::new(memory(), &store, &[]).long_tool_calls(&store, GIVE_BACK);
    let def = make_def("wa", vec![call("a", None), call("a2", None)]);
    let (a, a_engine, first) = lend(&h, &store, &def, "a");

    let second = Agent::of(&h, "b");
    let (b, b_engine) = h.start_on_thread(&make_def("wb", vec![call("b", None)]));
    eventually("the second run holds the place", || {
        held_by(&store, "agent", &[&b]).then_some(())
    });

    // The first run's step ends while its place is away: its next step asks for one.
    first.finish();
    let result = a_engine.join().expect("the engine's thread");
    let suspension = result.suspended.expect("the pool is full");
    assert_eq!(suspension.step, "a2");
    assert!(held_by(&store, "agent", &[&b]), "the first run holds none");

    second.finish();
    assert!(b_engine.join().expect("the engine's thread").all_succeeded);
    assert_eq!(grant(&store, "agent"), vec![Holder::run(a.clone(), "a2")]);
    let resumed = h.resume(&def, &a);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(holders_of(&h.probe.seen("a2")[0], "agent"), vec![a]);
    assert!(places(&store).is_empty());
}

fn the_runs_setting_overrides_the_engines(make_pools: MakePools) {
    let store = make_pools(&[("agent", 1)]);

    // The engine holds; the run gives back.
    let mut h = Harness::new(memory(), &store, &[]);
    h.exec.long_tool_calls = Some(GIVE_BACK);
    let def = make_def("wf", vec![call("a", None)]);
    let (_, engine, agent) = lend(&h, &store, &def, "a");
    agent.finish();
    assert!(engine.join().expect("the engine's thread").all_succeeded);
    assert!(holding(&store, "agent").is_empty());

    // The engine gives back; the run holds.
    let mut h = Harness::new(memory(), &store, &[]).long_tool_calls(&store, GIVE_BACK);
    h.exec.long_tool_calls = Some(LongToolCalls::Hold);
    let agent = Agent::of(&h, "a");
    let (a, engine) = h.start_on_thread(&def);
    eventually("the step holds its place", || {
        held_by(&store, "agent", &[&a]).then_some(())
    });
    agent.start("t");
    stays_held(&store, "agent", &[&a], LONG_CALL * 4);
    assert!(h.probe.reporter("a").is_none());
    agent.finish();
    assert!(engine.join().expect("the engine's thread").all_succeeded);
    assert!(holding(&store, "agent").is_empty());
}

#[test]
fn no_reporter_for_a_parallel_block_a_parents_place_or_the_gate_place() {
    let store = pool_store(&[("agent", 1), ("merge", 1)]);
    let child = make_def("child", vec![call("c", None)]);
    let h = Harness::new(memory(), &store, &[child]).long_tool_calls(&store, GIVE_BACK);

    // A parallel block: one place for several agents.
    let (_, result) = h.start(&make_def("wf", vec![parallel(&["p1", "p2"], None)]));
    assert!(result.all_succeeded);
    assert!(h.probe.reporter("p1").is_none());
    assert!(h.probe.reporter("p2").is_none());

    // A child under its parent's place.
    let (_, result) = h.start(&make_def("wf", vec![call_wf("child", Some("agent"))]));
    assert!(result.all_succeeded);
    assert!(h.probe.reporter("c").is_none());

    // A step in the gate place's pool, next to one with a place of its own.
    item_place(&store, "merge", "item-1");
    let mut h = h;
    h.exec.gate_place = Some(gate_place("merge"));
    let def = make_def("wf", vec![call("g", Some("merge")), call("own", None)]);
    let (_, result) = h.start(&def);
    assert!(result.all_succeeded);
    assert!(h.probe.reporter("g").is_none());
    assert!(h.probe.reporter("own").is_some());
    assert!(holding(&store, "agent").is_empty());
}

// ---------------------------------------------------------------------------
// A cancel stops a running script step and frees its place (#429)
// ---------------------------------------------------------------------------

/// Writes each script attempt's log to `<dir>/<step id>.log`.
#[cfg(unix)]
struct LogsIn(std::path::PathBuf);

#[cfg(unix)]
impl runkon_flow::traits::script_env_provider::ScriptEnvProvider for LogsIn {
    fn env(&self, _ctx: &dyn RunContext, _as_identity: Option<&str>) -> HashMap<String, String> {
        HashMap::new()
    }

    fn script_log_path(
        &self,
        _ctx: &dyn RunContext,
        step_id: &str,
        _step_name: &str,
        _iteration: u32,
    ) -> Option<std::path::PathBuf> {
        Some(self.0.join(format!("{step_id}.log")))
    }
}

#[cfg(unix)]
use runkon_test_support::process::{gone_soon, read_pid as pid_in};

/// A run whose script step holds the only place in `x` is cancelled in the store, as a host
/// does, while the script and a process it started sleep. Both are killed with the script's
/// process group, the step is recorded cancelled with what it printed, and the place is free.
#[cfg(unix)]
fn a_cancelled_script_step_is_killed_and_frees_its_place_on(
    persistence: Arc<dyn WorkflowPersistence>,
    make_pools: MakePools,
) {
    let store = make_pools(&[("agent", 1), ("x", 1)]);
    let dir = tempfile::tempdir().unwrap();
    let (sh_pid, bg_pid) = (dir.path().join("sh.pid"), dir.path().join("bg.pid"));
    let run = format!(
        "echo started; echo $$ > '{}'; sleep 600 & echo $! > '{}'; sleep 600",
        sh_pid.display(),
        bg_pid.display()
    );
    let def = make_def("wf", vec![script("ui", &run, Some("x"))]);
    let h = Harness::new(persistence, &store, &[]);
    let run_id = h.new_run("wf", None).id;
    let engine = {
        let (h, id, def) = (h.clone(), run_id.clone(), def.clone());
        let logs = dir.path().join("logs");
        std::thread::spawn(move || {
            let mut state = h.state(&id, "wf");
            state.script_env_provider = Arc::new(LogsIn(logs));
            h.engine.run(&def, &mut state).expect("run")
        })
    };
    let (sh, bg) = eventually("the script wrote both pids", || {
        Some((pid_in(&sh_pid)?, pid_in(&bg_pid)?))
    });
    assert_eq!(holding(&store, "x").len(), 1, "the script holds the place");

    let write = h
        .persistence
        .update_run_status(
            &run_id,
            WorkflowRunStatus::Cancelling,
            None,
            None,
            chrono::Utc::now(),
        )
        .expect("mark cancelling");
    assert_eq!(
        write,
        runkon_flow::traits::persistence::RunStatusWrite::Applied
    );
    // The store is read about once a second, and `sleep` ends on the SIGTERM, well inside
    // the 10 s grace period.
    let result = ends_within(Duration::from_secs(5), engine);

    assert_eq!(
        cancel_reason(&result),
        Some(CancellationReason::UserRequested(None))
    );
    assert_eq!(h.run(&run_id).status, WorkflowRunStatus::Cancelled);
    let steps = h.steps(&run_id);
    let ui: Vec<_> = steps.iter().filter(|s| s.step_name == "ui").collect();
    assert_eq!(ui.len(), 1, "no retry: {steps:?}");
    assert_eq!(ui[0].status, WorkflowStepStatus::Failed);
    assert_eq!(ui[0].step_error.as_deref(), Some("cancelled"));
    assert_eq!(
        ui[0].result_text.as_deref(),
        Some("Script 'ui' was stopped by the run cancel")
    );
    let log = std::fs::read_to_string(ui[0].output_file.as_deref().expect("a log"))
        .expect("read the log");
    assert!(log.contains("started"), "{log}");
    assert!(gone_soon(sh), "the script's shell is gone");
    assert!(gone_soon(bg), "the background sleep is gone");
    assert!(gone_soon(-sh), "the script's process group is gone");
    assert!(places(&store).is_empty(), "{:?}", places(&store));
}

#[cfg(unix)]
fn a_cancelled_script_step_is_killed_and_frees_its_place(make_pools: MakePools) {
    a_cancelled_script_step_is_killed_and_frees_its_place_on(memory(), make_pools);
}

#[cfg(unix)]
against_both_pool_stores!(a_cancelled_script_step_is_killed_and_frees_its_place);

#[cfg(all(unix, feature = "sqlite"))]
#[test]
fn a_cancelled_script_step_is_killed_and_frees_its_place_in_sqlite() {
    a_cancelled_script_step_is_killed_and_frees_its_place_on(sqlite(), pool_store);
}

// ---------------------------------------------------------------------------
// External pools (#416)
// ---------------------------------------------------------------------------

/// The agent pool with one place, and the external pool `ci`.
fn external_pool_store() -> Pools {
    let specs = vec![PoolSpec::new("agent", 1), PoolSpec::new("ci", 0).external()];
    Arc::new(InMemoryPoolStore::new(specs).expect("valid specs"))
}

/// The run's `external` waits, in the order they were opened.
fn external_waits(p: &Arc<dyn WorkflowPersistence>, run_id: &str) -> Vec<RunWaitRow> {
    let mut waits: Vec<RunWaitRow> = p
        .run_waits(&[run_id.to_string()])
        .expect("run_waits")
        .into_iter()
        .filter(|w| w.kind == RunWaitKind::External)
        .collect();
    waits.sort_by(|a, b| a.started_at.cmp(&b.started_at).then(a.id.cmp(&b.id)));
    waits
}

/// The id of the run's row of `step`.
fn step_id(h: &Harness, run_id: &str, step: &str) -> String {
    h.steps(run_id)
        .into_iter()
        .find(|s| s.step_name == step)
        .map(|s| s.id)
        .expect("the step has a row")
}

/// Each step on the external pool gets an `external` wait with its own row and the pool's key,
/// open while it runs and closed at the next boundary (also when the next step keeps the
/// place) or at the run's end. A step on a limited pool, or with none, records nothing.
fn a_step_on_an_external_pool_records_an_external_wait_of_its_own(p: Arc<dyn WorkflowPersistence>) {
    let store = external_pool_store();
    let def = make_def(
        "wf",
        vec![
            call("a", Some("ci")),
            call("b", Some("ci")),
            call("c", None),
            script("s", "true", None),
            call("d", Some("ci")),
        ],
    );
    let h = Harness::new(Arc::clone(&p), &store, &[]);
    let run = h.new_run("wf", None);
    // What each step saw of the run's open external waits, as `(step row, pool)`.
    type OpenWaits = Arc<Mutex<HashMap<String, Vec<(Option<String>, String)>>>>;
    let open: OpenWaits = Arc::default();
    for step in ["a", "b", "c", "d"] {
        let (open, p, run_id) = (Arc::clone(&open), Arc::clone(&p), run.id.clone());
        h.probe.during(step, move |_| {
            let seen = external_waits(&p, &run_id)
                .into_iter()
                .filter(|w| w.ended_at.is_none())
                .map(|w| (w.step_id, w.detail))
                .collect();
            open.lock().unwrap().insert(step.to_string(), seen);
        });
    }
    let mut state = h.state(&run.id, "wf");
    let result = h.engine.run(&def, &mut state).expect("run");
    assert!(result.all_succeeded, "{result:?}");

    let row = |step: &str| Some(step_id(&h, &run.id, step));
    let open = open.lock().unwrap();
    for step in ["a", "b", "d"] {
        assert_eq!(open[step], [(row(step), "ci".to_string())], "{step}");
    }
    assert!(open["c"].is_empty(), "the agent pool is limited");

    let waits = external_waits(&p, &run.id);
    let recorded: Vec<(Option<String>, &str, bool)> = waits
        .iter()
        .map(|w| (w.step_id.clone(), w.detail.as_str(), w.ended_at.is_some()))
        .collect();
    assert_eq!(
        recorded,
        [
            (row("a"), "ci", true),
            (row("b"), "ci", true),
            (row("d"), "ci", true),
        ],
        "one wait per step, each closed"
    );
    assert!(places(&store).is_empty());
}

/// A run cancelled while a step holds an external place closes the step's wait.
fn cancelling_a_run_on_an_external_pool_closes_its_wait(p: Arc<dyn WorkflowPersistence>) {
    let store = external_pool_store();
    let h = Harness::new(Arc::clone(&p), &store, &[]);
    let def = make_def("wf", vec![call("cancel", Some("ci"))]);
    let run = h.new_run("wf", None);
    *h.probe.cancel_run.lock().unwrap() = Some(run.id.clone());
    let mut state = h.state(&run.id, "wf");
    let _ = h.engine.run(&def, &mut state);
    assert_eq!(h.run(&run.id).status, WorkflowRunStatus::Cancelled);
    let waits = external_waits(&p, &run.id);
    assert_eq!(waits.len(), 1, "{waits:?}");
    assert_eq!(waits[0].step_id, Some(step_id(&h, &run.id, "cancel")));
    assert!(waits[0].ended_at.is_some(), "the cancel closed it");
    assert!(places(&store).is_empty());
}

/// An `external` wait left open by an engine that died is closed when the run starts again.
fn a_run_start_closes_an_external_wait_a_dead_engine_left_open(p: Arc<dyn WorkflowPersistence>) {
    let store = external_pool_store();
    let h = Harness::new(Arc::clone(&p), &store, &[]);
    let run = h.new_run("wf", None);
    let stale = NewRunWait {
        run_id: run.id.clone(),
        step_id: None,
        kind: RunWaitKind::External,
        detail: "ci".to_string(),
        started_at: chrono::Utc::now(),
    };
    p.open_run_wait(stale)
        .expect("open_run_wait")
        .expect("the store records waits");
    let mut state = h.state(&run.id, "wf");
    let def = make_def("wf", vec![call("a", None)]);
    let result = h.engine.run(&def, &mut state).expect("run");
    assert!(result.all_succeeded);
    let waits = external_waits(&p, &run.id);
    assert_eq!(waits.len(), 1);
    assert!(waits[0].ended_at.is_some(), "closed at the run's start");
}

/// The external pool works on the SQLite pool store too: one wait per step, each closed.
#[test]
fn an_external_pool_on_the_sqlite_pool_store_records_its_waits() {
    let store = SqlitePoolStore::open_checked(
        runkon_test_support::sql::file_shared(Path::new(":memory:")),
        vec![PoolSpec::new("agent", 1), PoolSpec::new("ci", 0).external()],
    )
    .expect("open");
    store.migrate().expect("migrate");
    let store: Pools = Arc::new(store);
    let p = memory();
    let h = Harness::new(Arc::clone(&p), &store, &[]);
    let (run_id, result) = h.start(&make_def(
        "wf",
        vec![call("a", Some("ci")), call("b", Some("ci"))],
    ));
    assert!(result.all_succeeded);
    let steps: Vec<Option<String>> = external_waits(&p, &run_id)
        .into_iter()
        .inspect(|w| assert!(w.ended_at.is_some() && w.detail == "ci"))
        .map(|w| w.step_id)
        .collect();
    assert_eq!(
        steps,
        [
            Some(step_id(&h, &run_id, "a")),
            Some(step_id(&h, &run_id, "b"))
        ]
    );
}

// ---------------------------------------------------------------------------
// Pausing a run tree at its next step (#447)
// ---------------------------------------------------------------------------

fn pause_request(by: &str) -> runkon_flow::types::PauseRequest {
    runkon_flow::types::PauseRequest {
        by: by.to_string(),
        reason: Some("upgrade the host".to_string()),
        requested_at: chrono::Utc::now().to_rfc3339(),
    }
}

/// Ask, as a person does, for a pause of the tree `root` is the root of.
fn ask_pause(p: &Arc<dyn WorkflowPersistence>, root: &str) {
    let write = p
        .request_pause(root, &pause_request("ann"))
        .expect("request_pause");
    assert_eq!(
        write,
        runkon_flow::traits::persistence::PauseWrite::Requested
    );
}

/// Ask for a pause of `root`'s tree while the step `step` runs, the first time it runs.
fn pause_during(h: &Harness, step: &str, root: &str) {
    let p = Arc::clone(&h.persistence);
    let root = root.to_string();
    let once = AtomicBool::new(false);
    h.probe.during(step, move |_| {
        if !once.swap(true, Ordering::SeqCst) {
            ask_pause(&p, &root);
        }
    });
}

/// Run `def` as the new top-level run `run_id`.
fn run_new(h: &Harness, def: &WorkflowDef, run_id: &str) -> WorkflowResult {
    let mut state = h.state(run_id, &def.name);
    h.engine.run(def, &mut state).expect("run returns a result")
}

/// `result` and the stored run `run_id` say the run paused, before `step` when given: it is
/// `waiting` on `Paused`, by ann, holds no lease, and no place is held or waited for.
fn assert_paused(
    h: &Harness,
    store: &Pools,
    run_id: &str,
    result: &WorkflowResult,
    step: Option<&str>,
) {
    let suspension = result.suspended.as_ref().expect("the run paused");
    assert!(suspension.is_paused(), "{suspension:?}");
    assert!(suspension.pool().is_none());
    assert!(!result.all_succeeded);
    let run = h.run(run_id);
    assert_eq!(run.status, WorkflowRunStatus::Waiting);
    match run.waiting_on.as_ref().expect("waiting") {
        WaitingOn::Paused { by, step: at, .. } => {
            assert_eq!(by, "ann");
            if let Some(step) = step {
                assert_eq!(at, step);
                assert_eq!(suspension.step, step);
            }
        }
        other => panic!("expected a Paused wait, got {other:?}"),
    }
    assert!(run.owner_token.is_none(), "the lease is released");
    assert!(
        places(store).is_empty(),
        "a paused run holds no place: {:?}",
        places(store)
    );
    for pool in ["agent", "x"] {
        assert!(waiters(store, pool).is_empty(), "no line in {pool}");
    }
}

impl Harness {
    /// Every `RunPaused` event, as `(run id, by, step)`.
    fn paused_events(&self) -> Vec<(String, String, String)> {
        self.events
            .collected()
            .into_iter()
            .filter_map(|e| match e.event {
                EngineEvent::RunPaused {
                    run_id, by, step, ..
                } => Some((run_id, by, step)),
                _ => None,
            })
            .collect()
    }

    /// Every `RunUnpaused` event's `by`.
    fn unpaused_events(&self) -> Vec<String> {
        self.events
            .collected()
            .into_iter()
            .filter_map(|e| match e.event {
                EngineEvent::RunUnpaused { by } => Some(by),
                _ => None,
            })
            .collect()
    }
}

fn a_pause_during_a_step_lets_it_finish_and_a_resume_goes_on_from_the_next(
    p: Arc<dyn WorkflowPersistence>,
) {
    let dir = tempfile::tempdir().unwrap();
    let b = dir.path().join("b");
    let store = pool_store(&[("agent", 1)]);
    let def = make_def(
        "wf",
        vec![call("a", None), count_into("b", &b), call("c", None)],
    );
    let h = Harness::new(p, &store, &[]);
    let run = h.new_run("wf", None);
    pause_during(&h, "a", &run.id);

    let result = run_new(&h, &def, &run.id);
    // `a` finished; nothing after it started.
    assert_eq!(h.probe.seen("a").len(), 1);
    assert_paused(&h, &store, &run.id, &result, Some("b"));
    assert_eq!(line_count(&b), 0);
    assert!(h.probe.seen("c").is_empty());
    let steps = h.steps(&run.id);
    assert!(steps
        .iter()
        .any(|s| s.step_name == "a" && s.status == WorkflowStepStatus::Completed));
    assert!(
        h.run(&run.id).pause.is_some(),
        "the request stays until the resume"
    );
    assert_eq!(
        h.paused_events(),
        [(run.id.clone(), "ann".to_string(), "b".to_string())]
    );
    assert!(h.unpaused_events().is_empty());

    let resumed = h.resume(&def, &run.id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    let after = h.run(&run.id);
    assert_eq!(after.status, WorkflowRunStatus::Completed);
    assert!(after.pause.is_none(), "the resume ends the pause");
    assert_eq!(
        h.probe.seen("a").len(),
        1,
        "a finished step is not run again"
    );
    assert_eq!(line_count(&b), 1);
    assert_eq!(h.probe.seen("c").len(), 1);
    assert_eq!(h.unpaused_events(), ["ann"]);
    assert!(places(&store).is_empty());
}

/// A `human_review` gate, the kind the harness registers a resolver for.
fn review_gate(name: &str) -> WorkflowNode {
    let WorkflowNode::Gate(gate) = gate_node(name) else {
        unreachable!("gate_node() builds a gate node")
    };
    WorkflowNode::Gate(GateNode {
        gate_type: GateKind::HumanReview,
        timeout_secs: Some(60),
        ..gate
    })
}

fn a_pause_at_a_gate_takes_effect_at_once_and_an_answer_given_while_paused_is_honoured(
    p: Arc<dyn WorkflowPersistence>,
) {
    let store = pool_store(&[("agent", 1)]);
    let def = make_def(
        "wf",
        vec![call("a", None), review_gate("review"), call("after", None)],
    );
    let h = Harness::new(p, &store, &[]);
    let run = h.new_run("wf", None);
    let pauser = {
        let (h, id) = (h.clone(), run.id.clone());
        std::thread::spawn(move || {
            let row = eventually("the run waits at its gate", || {
                h.steps(&id)
                    .into_iter()
                    .find(|s| s.step_name == "review" && s.status == WorkflowStepStatus::Waiting)
                    .map(|s| s.id)
            });
            ask_pause(&h.persistence, &id);
            row
        })
    };
    let result = run_new(&h, &def, &run.id);
    let row = pauser.join().unwrap();
    assert_paused(&h, &store, &run.id, &result, Some("review"));
    // The gate is still open, and can be answered while the run is paused.
    let gate = h
        .steps(&run.id)
        .into_iter()
        .find(|s| s.id == row)
        .expect("the gate row");
    assert_eq!(gate.status, WorkflowStepStatus::Waiting);
    let answer = h
        .persistence
        .approve_gate(&run.id, &row, "tester", None, None, chrono::Utc::now())
        .expect("approve");
    assert_eq!(answer, GateAnswer::Recorded);
    assert!(h.probe.seen("after").is_empty());

    let resumed = h.resume(&def, &run.id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(h.run(&run.id).status, WorkflowRunStatus::Completed);
    assert_eq!(h.probe.seen("a").len(), 1);
    assert_eq!(h.probe.seen("after").len(), 1, "the answer was honoured");
    let reviews: Vec<_> = h
        .steps(&run.id)
        .into_iter()
        .filter(|s| s.step_name == "review")
        .collect();
    assert_eq!(reviews.len(), 1, "the gate reused its row: {reviews:?}");
    assert_eq!(reviews[0].gate_approved_by.as_deref(), Some("tester"));
}

fn a_pause_while_waiting_for_a_pool_place_takes_effect_at_once(p: Arc<dyn WorkflowPersistence>) {
    let store = pool_store(&[("agent", 1), ("x", 1)]);
    let blocker = occupy(&store, "x", "other-run");
    let def = make_def("wf", vec![call("a", Some("x")), call("b", None)]);
    let h = Harness::new(Arc::clone(&p), &store, &[]);
    let (run_id, result) = h.start(&def);
    assert!(result
        .suspended
        .as_ref()
        .is_some_and(|s| s.pool().is_some()));
    assert_eq!(waiters(&store, "x").len(), 1);

    // No engine holds the run: the pause takes effect at once, and it leaves the line.
    ask_pause(&p, &run_id);
    let now = chrono::Utc::now();
    assert!(
        runkon_flow::pause::pause_now(p.as_ref(), Some(store.as_ref()), &run_id, now)
            .expect("pause_now")
    );
    let run = h.run(&run_id);
    assert_eq!(run.status, WorkflowRunStatus::Waiting);
    assert!(
        matches!(&run.waiting_on, Some(WaitingOn::Paused { step, by, .. }) if step == "a" && by == "ann"),
        "{:?}",
        run.waiting_on
    );
    assert!(run.owner_token.is_none());
    assert!(
        waiters(&store, "x").is_empty(),
        "a paused run waits in no line"
    );
    assert_eq!(places(&store), [("x".to_string(), "other-run".to_string())]);

    // Resumed, it asks the pool again.
    assert!(store.release(&blocker).unwrap().is_applied());
    let resumed = h.resume(&def, &run_id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(holders_of(&h.probe.seen("a")[0], "x"), vec![run_id.clone()]);
    assert_eq!(h.probe.seen("b").len(), 1);
    assert!(h.run(&run_id).pause.is_none());
    assert_eq!(h.unpaused_events(), ["ann"]);
}

fn a_pause_during_parallel_lets_the_running_branches_finish(p: Arc<dyn WorkflowPersistence>) {
    let store = pool_store(&[("agent", 1)]);
    let WorkflowNode::Parallel(mut block) = parallel(&["p1", "p2"], None) else {
        unreachable!("parallel() builds a parallel node")
    };
    block.fail_fast = false;
    let def = make_def(
        "wf",
        vec![WorkflowNode::Parallel(block), call("after", None)],
    );
    let h = Harness::new(p, &store, &[]);
    let run = h.new_run("wf", None);
    pause_during(&h, "p1", &run.id);

    let result = run_new(&h, &def, &run.id);
    assert_paused(&h, &store, &run.id, &result, None);
    // Both branches finished; nothing after the block started.
    assert_eq!(h.probe.seen("p1").len(), 1);
    assert_eq!(h.probe.seen("p2").len(), 1);
    assert!(h.probe.seen("after").is_empty());
    assert!(!h
        .steps(&run.id)
        .iter()
        .any(|s| s.status == WorkflowStepStatus::Failed));

    let resumed = h.resume(&def, &run.id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(
        h.probe.seen("p1").len(),
        1,
        "a finished branch is not run again"
    );
    assert_eq!(
        h.probe.seen("p2").len(),
        1,
        "a finished branch is not run again"
    );
    assert_eq!(h.probe.seen("after").len(), 1);
}

fn a_pause_during_foreach_starts_no_further_item(p: Arc<dyn WorkflowPersistence>) {
    let store = pool_store(&[("agent", 1)]);
    let child = make_def("child", vec![call("work", None)]);
    let def = make_def("wf", vec![foreach("child", 1, None), call("after", None)]);
    let h = Harness::new(p, &store, &[child]).with_items(vec![
        ("i1", "r1"),
        ("i2", "r2"),
        ("i3", "r3"),
    ]);
    let run = h.new_run("wf", None);
    pause_during(&h, "work", &run.id);

    let result = run_new(&h, &def, &run.id);
    assert_paused(&h, &store, &run.id, &result, Some("items"));
    assert_eq!(h.probe.seen("work").len(), 1, "no further item started");
    assert_eq!(h.child_starts.load(Ordering::SeqCst), 1);
    assert!(h.probe.seen("after").is_empty());

    let resumed = h.resume(&def, &run.id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(h.probe.seen("work").len(), 3, "each item ran once");
    assert_eq!(h.probe.seen("after").len(), 1);
}

fn a_pause_during_a_call_workflow_pauses_the_child_and_its_parent(p: Arc<dyn WorkflowPersistence>) {
    let store = pool_store(&[("agent", 1)]);
    let child = make_def("child", vec![call("c1", None), call("c2", None)]);
    let def = make_def("wf", vec![call_wf("child", None), call("after", None)]);
    let h = Harness::new(Arc::clone(&p), &store, &[child]);
    let run = h.new_run("wf", None);
    pause_during(&h, "c1", &run.id);

    let result = run_new(&h, &def, &run.id);
    assert_paused(&h, &store, &run.id, &result, Some("c2"));
    let children = p
        .child_runs(std::slice::from_ref(&run.id))
        .expect("child_runs");
    assert_eq!(children.len(), 1);
    let child_id = children[0].id.clone();
    // The child paused before its next step, and the root shows the child's pause.
    let child_run = h.run(&child_id);
    assert_eq!(child_run.status, WorkflowRunStatus::Waiting);
    assert!(
        matches!(&child_run.waiting_on, Some(WaitingOn::Paused { run_id, step, .. }) if *run_id == child_id && step == "c2"),
        "{:?}",
        child_run.waiting_on
    );
    assert!(child_run.owner_token.is_none());
    assert!(matches!(
        &h.run(&run.id).waiting_on,
        Some(WaitingOn::Paused { run_id, .. }) if *run_id == child_id
    ));
    assert!(h.probe.seen("c2").is_empty());
    assert!(h.probe.seen("after").is_empty());

    let resumed = h.resume(&def, &run.id);
    assert!(resumed.all_succeeded && resumed.suspended.is_none());
    assert_eq!(
        h.probe.seen("c1").len(),
        1,
        "a finished step is not run again"
    );
    assert_eq!(h.probe.seen("c2").len(), 1);
    assert_eq!(h.probe.seen("after").len(), 1);
    assert_eq!(h.run(&child_id).status, WorkflowRunStatus::Completed);
}

fn a_pause_when_a_retry_is_due_keeps_the_attempt_count(p: Arc<dyn WorkflowPersistence>) {
    let store = pool_store(&[("agent", 1)]);
    // `fail` always fails, and may be tried twice.
    let WorkflowNode::Call(mut flaky) = call("fail", None) else {
        unreachable!("call() builds a call node")
    };
    flaky.retries = 1;
    let def = make_def("wf", vec![WorkflowNode::Call(flaky), call("after", None)]);
    let h = Harness::new(p, &store, &[]);
    let run = h.new_run("wf", None);
    pause_during(&h, "fail", &run.id);

    let result = run_new(&h, &def, &run.id);
    // The first attempt failed; the retry that was due didn't start.
    assert_paused(&h, &store, &run.id, &result, Some("fail"));
    assert_eq!(h.probe.seen("fail").len(), 1);
    assert_eq!(h.run(&run.id).status, WorkflowRunStatus::Waiting);

    // Resumed, the retry runs: it is the last attempt, so the run then fails.
    let mut state = h.state(&run.id, "wf");
    let _ = h.engine.resume(&def, &mut state);
    assert_eq!(h.probe.seen("fail").len(), 2, "the attempt count was kept");
    assert_eq!(h.run(&run.id).status, WorkflowRunStatus::Failed);
    assert!(h.probe.seen("after").is_empty());
}

fn a_pause_taken_back_before_it_took_effect_lets_the_run_go_on(p: Arc<dyn WorkflowPersistence>) {
    let store = pool_store(&[("agent", 1)]);
    let def = make_def("wf", vec![call("a", None), call("b", None)]);
    let h = Harness::new(p, &store, &[]);
    let run = h.new_run("wf", None);
    let (persistence, root) = (Arc::clone(&h.persistence), run.id.clone());
    h.probe.during("a", move |_| {
        ask_pause(&persistence, &root);
        let taken = persistence
            .clear_pause_request(&root)
            .expect("clear_pause_request");
        assert_eq!(taken.map(|t| t.by).as_deref(), Some("ann"));
    });

    let result = run_new(&h, &def, &run.id);
    assert!(result.all_succeeded && result.suspended.is_none());
    assert_eq!(h.run(&run.id).status, WorkflowRunStatus::Completed);
    assert_eq!(h.probe.seen("b").len(), 1);
    assert!(h.paused_events().is_empty());
}

fn the_always_block_is_not_paused(p: Arc<dyn WorkflowPersistence>) {
    let dir = tempfile::tempdir().unwrap();
    let always = dir.path().join("always");
    let store = pool_store(&[("agent", 1)]);
    let def = make_def_with_always(
        "wf",
        vec![call("a", None)],
        vec![count_into("always", &always)],
    );
    let h = Harness::new(p, &store, &[]);
    let run = h.new_run("wf", None);
    pause_during(&h, "a", &run.id);

    let result = run_new(&h, &def, &run.id);
    assert!(result.all_succeeded && result.suspended.is_none());
    assert_eq!(line_count(&always), 1, "the always block ran");
    let after = h.run(&run.id);
    assert_eq!(after.status, WorkflowRunStatus::Completed);
    assert!(after.pause.is_none(), "an ending clears the request");
    assert!(h.paused_events().is_empty());
}
