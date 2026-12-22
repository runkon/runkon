//! Phases whose runs give their place back at gates (#335), with a real [`FlowEngine`]: the
//! host runs each run on a thread of its own, over the in-memory stores. Only a real engine
//! shows that a run does nothing after its gate until it has its place again.
//!
//! Every step that runs notes which items hold a place in the `merge` pool as it starts. Gates
//! are answered on the store, from outside the runner.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use runkon_flow::dsl::{
    AgentRef, ApprovalMode, CallWorkflowNode, GateKind, GateNode, OnChildStop, OnTimeout,
    ParallelNode, WorkflowDef, WorkflowNode,
};
use runkon_flow::engine::{
    ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner, ExecutionState,
};
use runkon_flow::engine_error::{EngineError, Result as EngineResult};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::test_helpers::{call_node, make_def, make_test_execution_state};
use runkon_flow::traits::action_executor::{ActionExecutor, ActionOutput, ActionParams, StepInfo};
use runkon_flow::traits::gate_resolver::{GateParams, GatePoll, GateResolver};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::{GateAnswer, NewRun};
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::types::{WaitingOn, WorkflowExecConfig, WorkflowResult, WorkflowRun};
use runkon_flow::{
    ActionRegistry, ChildRunInput, EngineEvent, EngineEventData, EventSink, FlowEngine,
    FlowEngineBuilder, ItemProviderRegistry, NoOpScriptEnvProvider,
};
use runkon_pool::{Holder, InMemoryPoolStore, PoolKey, PoolSpec, PoolStore};
use runkon_queue::{
    InMemoryQueueStore, ItemId, ItemLabel, NewItem, PhaseDef, PhaseLaunch, PhaseState, Phases,
    QueueError, QueueHost, QueueItem, QueueStore, RunResume, RunStart, Runner, RunnerConfig,
    RunnerInfo, RunnerStore, RunnerStores, StoredItem, HOST_PRIORITY_MIN,
};
use serde_json::Value;

const MERGE: &str = "merge";
const AGENT: &str = "agent";

// ---------------------------------------------------------------------------
// Workflows
// ---------------------------------------------------------------------------

fn gate(kind: GateKind) -> WorkflowNode {
    WorkflowNode::Gate(GateNode {
        name: "sign-off".into(),
        gate_type: kind,
        prompt: None,
        min_approvals: 1,
        approval_mode: ApprovalMode::default(),
        timeout_secs: None,
        on_timeout: OnTimeout::Fail,
        on_reject: Default::default(),
        as_identity: None,
        quality_gate: None,
        options: None,
    })
}

fn parallel(calls: &[&str]) -> WorkflowNode {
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
        resource: None,
    })
}

/// - `work`: one step;
/// - `steps`: the step `work`, then `after`;
/// - `agents`: the step `before`, then `left` and `right` in parallel;
/// - `flat`: a person's gate between the steps `before` and `after`;
/// - `nested`: `flat` as a child run;
/// - `checks`: an automatic gate between `before` and `after`.
fn workflow(name: &str) -> WorkflowDef {
    let around = |gate| vec![call_node("before"), gate, call_node("after")];
    let body = match name {
        "work" => vec![call_node("work")],
        "steps" => vec![call_node("work"), call_node("after")],
        "agents" => vec![call_node("before"), parallel(&["left", "right"])],
        "flat" => around(gate(GateKind::HumanReview)),
        "checks" => around(gate(GateKind::PrChecks)),
        "nested" => vec![WorkflowNode::CallWorkflow(CallWorkflowNode {
            optional: false,
            workflow: "flat".into(),
            inputs: HashMap::new(),
            retries: 0,
            on_fail: None,
            as_identity: None,
            on_child_stop: OnChildStop::Stop,
            resource: None,
        })],
        other => panic!("no workflow {other}"),
    };
    make_def(name, body)
}

// ---------------------------------------------------------------------------
// The engine's side
// ---------------------------------------------------------------------------

/// A step that ran: the item whose run it is in, its name, and the items with a place in the
/// merge pool as it started.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Ran {
    item: ItemId,
    step: String,
    merging: Vec<String>,
}

/// What the host, the engine and the test share.
struct Shared {
    runs: Arc<InMemoryWorkflowPersistence>,
    pools: Arc<InMemoryPoolStore>,
    engine: FlowEngine,
    phases: Phases,
    /// The item of each phase run.
    items: Mutex<HashMap<String, ItemId>>,
    log: Mutex<Vec<Ran>>,
    /// The items whose `work` step doesn't end yet.
    busy: Mutex<HashSet<ItemId>>,
    /// The items that keep their place at gates.
    exempt: Mutex<HashSet<ItemId>>,
    /// Set to lose the next resume: the host says it resumed the run and no engine starts.
    lose_resume: AtomicBool,
    crash: Arc<Crash>,
    checks_pass: Arc<AtomicBool>,
    /// What went wrong in the engine's threads.
    errors: Mutex<Vec<String>>,
    /// Whether the host ranks every waiter at `i64::MIN`, not by position.
    lowest_rank: AtomicBool,
    /// The items the host's `pool_priority` was asked about, once per call.
    ranked: Mutex<Vec<ItemId>>,
}

/// Runs every `call` step of `item`'s runs.
struct Probe {
    shared: Arc<Shared>,
    item: ItemId,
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
        self.shared.log.lock().unwrap().push(Ran {
            item: self.item,
            step: params.name.clone(),
            merging: self.shared.merging(),
        });
        while params.name == "work" && self.shared.busy.lock().unwrap().contains(&self.item) {
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(ActionOutput::default())
    }
}

/// Stops the engine's thread for good once a gate was answered, when armed: the engine dies
/// after the answer, before it asks for its place.
#[derive(Default)]
struct Crash {
    armed: AtomicBool,
    crashed: AtomicBool,
}

struct CrashSink(Arc<Crash>);

impl EventSink for CrashSink {
    fn emit(&self, event: &EngineEventData) {
        let answered = matches!(event.event, EngineEvent::GateResolved { .. });
        if answered && self.0.armed.swap(false, Ordering::SeqCst) {
            self.0.crashed.store(true, Ordering::SeqCst);
            loop {
                std::thread::park();
            }
        }
    }
}

/// A `human_review` gate, which only a person's answer on the store decides.
struct Review;

impl GateResolver for Review {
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

/// A `pr_checks` gate that passes once the flag is set.
struct Checks(Arc<AtomicBool>);

impl GateResolver for Checks {
    fn gate_kind(&self) -> GateKind {
        GateKind::PrChecks
    }

    fn poll(
        &self,
        _run_id: &str,
        _params: &GateParams,
        _ctx: &dyn RunContext,
    ) -> Result<GatePoll, EngineError> {
        Ok(match self.0.load(Ordering::SeqCst) {
            true => GatePoll::Approved(None),
            false => GatePoll::Pending,
        })
    }
}

impl Shared {
    /// The items with a place in the merge pool.
    fn merging(&self) -> Vec<String> {
        let pools = self.pools.status(Utc::now()).expect("status").into_iter();
        pools
            .filter(|p| p.pool.as_str() == MERGE)
            .flat_map(|p| p.places)
            .map(|place| {
                assert!(matches!(place.holder, Holder::QueueItem { .. }));
                place.holder.id().to_string()
            })
            .collect()
    }

    fn run(&self, id: &str) -> WorkflowRun {
        let run = self.runs.get_run(id).expect("get_run");
        run.expect("the run exists")
    }

    fn create(&self, workflow: &str, parent: Option<&str>) -> String {
        let new = NewRun {
            workflow_name: workflow.to_string(),
            parent_run_id: parent.unwrap_or_default().to_string(),
            parent_workflow_run_id: parent.map(str::to_string),
            dry_run: false,
            trigger: "queue".into(),
            definition_snapshot: None,
        };
        self.runs.create_run(new, Utc::now()).expect("create").id
    }
}

/// Runs and resumes the runs of one item.
#[derive(Clone)]
struct ItemRuns {
    shared: Arc<Shared>,
    item: ItemId,
}

impl ItemRuns {
    fn actions(&self) -> Arc<ActionRegistry> {
        let probe = Probe {
            shared: Arc::clone(&self.shared),
            item: self.item,
        };
        Arc::new(ActionRegistry::from_executors(
            HashMap::new(),
            Some(Box::new(probe)),
        ))
    }

    fn state(&self, run: &WorkflowRun, config: WorkflowExecConfig) -> ExecutionState {
        let runs = Arc::clone(&self.shared.runs) as Arc<dyn WorkflowPersistence>;
        let mut state = make_test_execution_state(runs, run.id.clone());
        state.workflow_name = run.workflow_name.clone();
        state.action_registry = self.actions();
        state.exec_config = config;
        state.child_runner = Some(Arc::new(self.clone()));
        state
    }

    /// Start or resume the phase run `run_id` on a thread, as a host starts a process.
    fn spawn(&self, run_id: &str, config: WorkflowExecConfig, resume: bool) {
        let (this, run) = (self.clone(), self.shared.run(run_id));
        std::thread::spawn(move || {
            let def = workflow(&run.workflow_name);
            let mut state = this.state(&run, config);
            let result = match resume {
                true => this.shared.engine.resume(&def, &mut state),
                false => this.shared.engine.run(&def, &mut state),
            };
            if let Err(e) = result {
                let error = format!("run {}: {e}", run.id);
                this.shared.errors.lock().unwrap().push(error);
            }
        });
    }
}

impl ChildWorkflowRunner for ItemRuns {
    fn execute_child(
        &self,
        workflow_name: &str,
        parent_ctx: &ChildWorkflowContext,
        params: ChildWorkflowInput,
    ) -> EngineResult<WorkflowResult> {
        let parent = &parent_ctx.workflow_run_id;
        let input = ChildRunInput::new(
            self.shared.create(workflow_name, Some(parent)),
            Arc::clone(&self.shared.runs) as Arc<dyn WorkflowPersistence>,
            self.actions(),
            Arc::new(ItemProviderRegistry::new()),
            Arc::new(NoOpScriptEnvProvider),
            params.depth,
            params.cancellation,
        );
        let def = workflow(workflow_name);
        self.shared.engine.run_child(&def, input, parent_ctx)
    }

    fn resume_child(
        &self,
        workflow_run_id: &str,
        _model: Option<&str>,
        parent_ctx: &ChildWorkflowContext,
    ) -> EngineResult<WorkflowResult> {
        let run = self.shared.run(workflow_run_id);
        let def = workflow(&run.workflow_name);
        let mut state = self.state(&run, parent_ctx.exec_config.clone());
        let engine = &self.shared.engine;
        engine.resume_child(&def, &mut state, parent_ctx)
    }

    fn find_resumable_child(
        &self,
        parent_run_id: &str,
        workflow_name: &str,
    ) -> EngineResult<Option<WorkflowRun>> {
        // A child still going when its engine died isn't named by its parent's step yet.
        let live = [
            WorkflowRunStatus::Running,
            WorkflowRunStatus::Waiting,
            WorkflowRunStatus::NeedsResume,
        ];
        let unfinished = self.shared.runs.list_active_runs(&live)?;
        let child = unfinished.into_iter().find(|run| {
            run.parent_workflow_run_id.as_deref() == Some(parent_run_id)
                && run.workflow_name == workflow_name
        });
        if child.is_some() {
            return Ok(child);
        }
        let step = format!("workflow:{workflow_name}");
        let steps = self.shared.runs.get_steps(parent_run_id)?;
        let mut children = steps
            .into_iter()
            .filter(|s| s.step_name == step)
            .filter_map(|s| s.child_run_id);
        match children.next_back() {
            Some(id) => self.shared.runs.get_run(&id),
            None => Ok(None),
        }
    }
}

// ---------------------------------------------------------------------------
// The host
// ---------------------------------------------------------------------------

/// A host whose items name their workflow in their payload.
struct Host(Arc<Shared>);

impl Host {
    fn runs_of(&self, item: ItemId) -> ItemRuns {
        let shared = Arc::clone(&self.0);
        ItemRuns { shared, item }
    }
}

fn exec_config() -> WorkflowExecConfig {
    WorkflowExecConfig {
        poll_interval: Duration::from_millis(5),
        ..WorkflowExecConfig::default()
    }
}

impl QueueHost<Value> for Host {
    fn describe(&self, item: &QueueItem<Value>) -> ItemLabel {
        ItemLabel {
            title: item.id.to_string(),
            reference: None,
        }
    }

    fn phases(&self) -> &Phases {
        &self.0.phases
    }

    fn launch(
        &self,
        item: &QueueItem<Value>,
        _phase: &PhaseDef,
    ) -> Result<PhaseLaunch, QueueError> {
        Ok(PhaseLaunch {
            workflow: item.payload.as_str().expect("a workflow").to_string(),
            inputs: HashMap::new(),
        })
    }

    fn pool_priority(
        &self,
        item: &QueueItem<Value>,
        _phase: &PhaseDef,
        _waiting_since: Option<DateTime<Utc>>,
        _now: DateTime<Utc>,
    ) -> i64 {
        self.0.ranked.lock().unwrap().push(item.id);
        match self.0.lowest_rank.load(Ordering::SeqCst) {
            true => i64::MIN,
            false => item.position,
        }
    }

    fn keeps_place_at_gates(
        &self,
        item: &QueueItem<Value>,
        _phase: &PhaseDef,
    ) -> Result<bool, QueueError> {
        Ok(self.0.exempt.lock().unwrap().contains(&item.id))
    }

    fn create_run(
        &self,
        item: &QueueItem<Value>,
        _phase: &PhaseDef,
        launch: &PhaseLaunch,
    ) -> Result<String, QueueError> {
        let run = self.0.create(&launch.workflow, None);
        self.0.items.lock().unwrap().insert(run.clone(), item.id);
        Ok(run)
    }

    fn start_run(
        &self,
        item: &QueueItem<Value>,
        _phase: &PhaseDef,
        run_id: &str,
        start: &RunStart,
    ) -> Result<(), QueueError> {
        let mut config = exec_config();
        start.apply(&mut config);
        self.runs_of(item.id).spawn(run_id, config, false);
        Ok(())
    }

    fn resume_run(&self, run_id: &str, resume: &RunResume) -> Result<(), QueueError> {
        if self.0.lose_resume.swap(false, Ordering::SeqCst) {
            return Ok(());
        }
        let mut config = exec_config();
        resume.apply(&mut config);
        let item = self.0.items.lock().unwrap()[run_id];
        self.runs_of(item).spawn(run_id, config, true);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The world
// ---------------------------------------------------------------------------

struct World {
    shared: Arc<Shared>,
    host: Arc<Host>,
    queue: Arc<InMemoryQueueStore>,
}

/// A phase in the merge pool, marked as giving its place back at gates.
fn marked_phase() -> PhaseDef {
    PhaseDef::new("finish", "work", MERGE).yielding_at_gates()
}

/// [`marked_phase`], with one place in the merge pool.
fn world() -> World {
    world_with(marked_phase())
}

fn world_with(phase: PhaseDef) -> World {
    world_of(vec![phase], 8)
}

fn world_of(phases: Vec<PhaseDef>, agents: u32) -> World {
    let specs = vec![PoolSpec::new(MERGE, 1), PoolSpec::new(AGENT, agents)];
    let pools = Arc::new(InMemoryPoolStore::new(specs).expect("valid specs"));
    let (crash, checks_pass) = (Arc::<Crash>::default(), Arc::<AtomicBool>::default());
    let engine = FlowEngineBuilder::new()
        .pool_store(Arc::clone(&pools) as Arc<dyn PoolStore>)
        .gate_resolver(Review)
        .gate_resolver(Checks(Arc::clone(&checks_pass)))
        .event_sink(Box::new(CrashSink(Arc::clone(&crash))))
        .build()
        .expect("engine");
    let shared = Arc::new(Shared {
        runs: Arc::new(InMemoryWorkflowPersistence::new()),
        pools,
        engine,
        phases: Phases::new(phases).expect("valid phases"),
        items: Mutex::default(),
        log: Mutex::default(),
        busy: Mutex::default(),
        exempt: Mutex::default(),
        lose_resume: AtomicBool::new(false),
        crash,
        checks_pass,
        errors: Mutex::default(),
        lowest_rank: AtomicBool::new(false),
        ranked: Mutex::default(),
    });
    World {
        host: Arc::new(Host(Arc::clone(&shared))),
        shared,
        queue: Arc::new(InMemoryQueueStore::new()),
    }
}

type TestRunner = Runner<Value, Host>;

impl World {
    fn runner(&self) -> TestRunner {
        let stores = RunnerStores {
            queue: Arc::clone(&self.queue) as Arc<dyn QueueStore>,
            runner: Arc::clone(&self.queue) as Arc<dyn RunnerStore>,
            pools: Arc::clone(&self.shared.pools) as Arc<dyn PoolStore>,
            runs: Arc::clone(&self.shared.runs) as Arc<dyn WorkflowPersistence>,
        };
        Runner::start(
            stores,
            Arc::clone(&self.host),
            RunnerInfo::new("test host"),
            RunnerConfig::default(),
            Utc::now(),
        )
        .expect("the runner starts")
    }

    /// Stop `runner` and let another one take over.
    fn next_runner(&self, runner: TestRunner) -> TestRunner {
        runner.shutdown(Utc::now()).expect("shutdown");
        self.runner()
    }

    fn enqueue(&self, workflow: &str, position: i64) -> ItemId {
        self.enqueue_in("finish", workflow, position)
    }

    /// An item of the one phase `phase`.
    fn enqueue_in(&self, phase: &str, workflow: &str, position: i64) -> ItemId {
        let item = NewItem::new(Value::from(workflow), vec![phase.into()]);
        let item = item.at_position(position);
        self.queue.enqueue(item, Utc::now()).expect("enqueue").id
    }

    /// [`enqueue`](Self::enqueue) an item whose one step goes on until [`finish`](Self::finish).
    fn enqueue_busy(&self, position: i64) -> ItemId {
        let id = self.enqueue("work", position);
        self.shared.busy.lock().unwrap().insert(id);
        id
    }

    fn finish(&self, id: ItemId) {
        self.shared.busy.lock().unwrap().remove(&id);
    }

    fn item(&self, id: ItemId) -> StoredItem {
        self.queue.get(&id).expect("get").expect("the item exists")
    }

    fn is_done(&self, id: ItemId) -> bool {
        self.item(id).is_done()
    }

    /// The run of the item's phase, if it has started.
    fn run_of(&self, id: ItemId) -> Option<WorkflowRun> {
        match self.item(id).phase {
            PhaseState::InPhase { run_id, .. } => run_id.map(|run| self.shared.run(&run)),
            _ => None,
        }
    }

    /// The id of the step row of the person's gate the item's run tree waits at.
    fn gate_row(&self, id: ItemId) -> Option<String> {
        match self.run_of(id)?.waiting_on? {
            WaitingOn::Person(gate) => gate.step_id,
            _ => None,
        }
    }

    /// The id of the run whose step is the person's gate the item's run tree waits at.
    fn gate_run(&self, id: ItemId) -> Option<String> {
        match self.run_of(id)?.waiting_on? {
            WaitingOn::Person(gate) => Some(gate.run_id),
            _ => None,
        }
    }

    /// Whether the item's run is suspended for a place in the merge pool.
    fn is_suspended(&self, id: ItemId) -> bool {
        let Some(run) = self.run_of(id) else {
            return false;
        };
        match run.waiting_on {
            Some(WaitingOn::Resource { pool, .. }) => {
                pool.as_str() == MERGE && run.owner_token.is_none()
            }
            _ => false,
        }
    }

    /// A person approves the gate the item's run tree waits at.
    fn approve(&self, id: ItemId) {
        let row = self.gate_row(id).expect("the run waits at its gate");
        let run = self.gate_run(id).expect("the run waits at its gate");
        let answer = self
            .shared
            .runs
            .approve_gate(&run, &row, "a person", None, None, Utc::now())
            .expect("approve_gate");
        assert_eq!(answer, GateAnswer::Recorded);
    }

    fn log(&self) -> Vec<Ran> {
        self.shared.log.lock().unwrap().clone()
    }

    fn has_run(&self, id: ItemId, step: &str) -> bool {
        self.log().iter().any(|r| r.item == id && r.step == step)
    }

    /// Poll `runner` until `check` holds.
    fn until(&self, runner: &TestRunner, what: &str, check: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !check() {
            assert!(
                Instant::now() < deadline,
                "never: {what}; ran {:?}, errors {:?}",
                self.log(),
                self.shared.errors.lock().unwrap()
            );
            self.poll(runner);
        }
    }

    /// Poll `runner` for a while, long enough for a run that may go on to do so.
    fn poll_on(&self, runner: &TestRunner) {
        for _ in 0..20 {
            self.poll(runner);
        }
    }

    fn poll(&self, runner: &TestRunner) {
        runner.poll_once(Utc::now()).expect("poll");
        std::thread::sleep(Duration::from_millis(5));
    }

    /// Exactly these steps ran, in this order, each while its own item alone had the place.
    fn assert_ran(&self, expected: &[(ItemId, &str)]) {
        let expected: Vec<Ran> = expected
            .iter()
            .map(|(item, step)| Ran {
                item: *item,
                step: step.to_string(),
                merging: vec![item.to_string()],
            })
            .collect();
        assert_eq!(self.log(), expected);
    }

    /// Take the one place of the agent pool for a run outside the queue, for good.
    fn occupy_agent(&self) {
        let taken = self.shared.pools.acquire(
            &PoolKey::new(AGENT),
            &Holder::run("outside-run", "elsewhere"),
            0,
            chrono::Duration::hours(1),
            Utc::now(),
        );
        assert!(taken.expect("acquire").is_some(), "the pool has room");
    }

    /// The holders of the agent pool's places, and of its line.
    fn agent_pool(&self) -> (Vec<String>, Vec<String>) {
        let pools = self.shared.pools.status(Utc::now()).expect("status");
        let agent = pools.into_iter().find(|p| p.pool.as_str() == AGENT);
        let agent = agent.expect("the agent pool");
        let places = agent.places.iter().map(|p| p.holder.id().to_string());
        let line = agent.waiters.iter().map(|w| w.holder.id().to_string());
        (places.collect(), line.collect())
    }

    /// The run outside the queue still has the one agent place, and nobody waits for it.
    fn assert_agent_untouched(&self) {
        assert_eq!(self.agent_pool(), (vec!["outside-run".into()], vec![]));
    }

    /// Let the engine of `id`'s run die once its gate is answered, then answer it.
    fn approve_and_crash(&self, runner: &TestRunner, id: ItemId) {
        self.shared.crash.armed.store(true, Ordering::SeqCst);
        self.approve(id);
        self.until(runner, "the engine dies", || {
            self.shared.crash.crashed.load(Ordering::SeqCst)
        });
        // A dead engine stops renewing its lease; here the lease runs out at once.
        // The item's run and any nested run; no other item has started. A parent's step
        // doesn't name its child until the child ends, so ask the store for the runs.
        let live = [WorkflowRunStatus::Running, WorkflowRunStatus::Waiting];
        let tree = self.shared.runs.list_active_runs(&live).expect("list runs");
        let long_ago = Utc::now() - chrono::Duration::hours(1);
        for run in tree {
            let token = run.owner_token.expect("the dead engine's lease");
            let lease = self
                .shared
                .runs
                .acquire_lease(&run.id, &token, 1, long_ago)
                .expect("acquire_lease");
            assert!(lease.is_some());
        }
    }
}

// ---------------------------------------------------------------------------
// The tests
// ---------------------------------------------------------------------------

#[test]
fn another_item_finishes_the_phase_while_a_run_waits_for_a_person() {
    for workflow in ["flat", "nested"] {
        let w = world();
        let a = w.enqueue(workflow, 0);
        let b = w.enqueue("work", 1);
        let runner = w.runner();
        w.until(&runner, "b finishes", || w.is_done(b));
        assert!(w.gate_row(a).is_some(), "a still waits at its gate");

        w.approve(a);
        w.until(&runner, "a finishes", || w.is_done(a));
        w.assert_ran(&[(a, "before"), (b, "work"), (a, "after")]);
        assert!(w.shared.merging().is_empty());
    }
}

#[test]
fn an_answered_run_waits_for_the_place_then_goes_before_items_still_to_start() {
    // c is behind a in the queue, or ahead of it.
    for (workflow, position) in [("flat", 7), ("flat", 1), ("nested", 7), ("nested", 1)] {
        let w = world();
        let a = w.enqueue(workflow, 5);
        let b = w.enqueue_busy(6);
        let runner = w.runner();
        w.until(&runner, "b works", || w.has_run(b, "work"));
        let c = w.enqueue("work", position);

        w.approve(a);
        w.until(&runner, "a waits for the place", || w.is_suspended(a));
        w.poll_on(&runner);
        assert!(!w.has_run(a, "after"), "b's run hasn't ended");
        assert!(!w.has_run(c, "work"));

        w.finish(b);
        for id in [a, b, c] {
            w.until(&runner, "all finish", || w.is_done(id));
        }
        let steps = [(a, "before"), (b, "work"), (a, "after"), (c, "work")];
        w.assert_ran(&steps);
    }
}

#[test]
fn an_answered_run_goes_before_items_the_host_ranks_at_i64_min_and_is_not_ranked_by_it() {
    // c is behind a in the queue, or ahead of it.
    for position in [7, 1] {
        let w = world();
        let asked = |id: ItemId| {
            let ranked = w.shared.ranked.lock().unwrap();
            ranked.iter().filter(|r| **r == id).count()
        };
        let a = w.enqueue("flat", 5);
        let b = w.enqueue_busy(6);
        let runner = w.runner();
        // Ranked by position until a is at its gate, so that a starts before b.
        w.until(&runner, "b works", || w.has_run(b, "work"));
        w.until(&runner, "a waits at its gate", || w.gate_row(a).is_some());
        w.shared.lowest_rank.store(true, Ordering::SeqCst);
        let c = w.enqueue("work", position);

        w.approve(a);
        let asked_before = asked(a);
        w.until(&runner, "a waits for the place", || w.is_suspended(a));
        w.poll_on(&runner);
        let pools = w.shared.pools.status(Utc::now()).expect("status");
        let merge = pools.into_iter().find(|p| p.pool.as_str() == MERGE);
        let line = merge.expect("the merge pool").waiters;
        assert_eq!(line[0].holder.id(), a.to_string(), "a is first in line");
        assert!(line[0].priority < HOST_PRIORITY_MIN);
        assert_eq!(line[1].holder.id(), c.to_string());
        assert_eq!(line[1].priority, HOST_PRIORITY_MIN, "i64::MIN is raised");

        w.finish(b);
        for id in [a, b, c] {
            w.until(&runner, "all finish", || w.is_done(id));
        }
        w.assert_ran(&[(a, "before"), (b, "work"), (a, "after"), (c, "work")]);
        assert_eq!(asked(a), asked_before, "not asked about a once answered");
        assert!(asked(c) > 0, "c is ranked by the host");
    }
}

#[test]
fn a_run_in_a_pool_set_to_0_waits_at_its_next_step_and_goes_on_after_the_raise() {
    let w = world();
    let set_size = |size| {
        let pools = &w.shared.pools;
        pools
            .set_capacity(&PoolKey::new(MERGE), size, None, Utc::now())
            .expect("set_capacity");
    };
    let a = w.enqueue("steps", 0);
    w.shared.busy.lock().unwrap().insert(a);
    let runner = w.runner();
    w.until(&runner, "a works", || w.has_run(a, "work"));
    set_size(0);
    let b = w.enqueue("work", 1);
    w.poll_on(&runner);
    assert_eq!(w.shared.merging(), [a.to_string()], "a's step goes on");

    w.finish(a);
    w.until(&runner, "a waits for the place", || w.is_suspended(a));
    w.poll_on(&runner);
    assert!(!w.has_run(a, "after"));
    assert!(w.shared.merging().is_empty());
    let pools = w.shared.pools.status(Utc::now()).expect("status");
    let merge = pools.into_iter().find(|p| p.pool.as_str() == MERGE);
    let line = merge.expect("the merge pool").waiters;
    assert_eq!(line[0].holder.id(), a.to_string(), "a is first in line");

    set_size(1);
    w.until(&runner, "both finish", || w.is_done(a) && w.is_done(b));
    w.assert_ran(&[(a, "work"), (a, "after"), (b, "work")]);
}

#[test]
fn an_engine_that_dies_between_the_answer_and_the_place_runs_the_next_step_once() {
    for another_runner in [false, true] {
        let w = world();
        let a = w.enqueue("flat", 0);
        let mut runner = w.runner();
        w.until(&runner, "a waits at its gate", || w.gate_row(a).is_some());
        w.approve_and_crash(&runner, a);
        assert!(!w.has_run(a, "after"));

        if another_runner {
            runner = w.next_runner(runner);
        }
        let b = w.enqueue("work", 1);
        w.until(&runner, "both finish", || w.is_done(a) && w.is_done(b));
        w.assert_ran(&[(a, "before"), (a, "after"), (b, "work")]);
    }
}

#[test]
fn a_new_runner_resumes_a_run_granted_its_place_and_never_resumed() {
    let w = world();
    let a = w.enqueue("flat", 0);
    let b = w.enqueue_busy(1);
    let runner = w.runner();
    w.until(&runner, "b works", || w.has_run(b, "work"));
    w.approve(a);
    w.until(&runner, "a waits for the place", || w.is_suspended(a));

    // The runner takes the place for a, and stops before the run is resumed.
    w.shared.lose_resume.store(true, Ordering::SeqCst);
    w.finish(b);
    w.until(&runner, "a is granted the place", || {
        w.shared.merging() == vec![a.to_string()]
    });
    assert!(!w.shared.lose_resume.load(Ordering::SeqCst));
    assert!(w.is_suspended(a));

    let runner = w.next_runner(runner);
    w.until(&runner, "a finishes", || w.is_done(a));
    w.assert_ran(&[(a, "before"), (b, "work"), (a, "after")]);
}

#[test]
fn an_automatic_gate_keeps_the_place() {
    let w = world();
    let a = w.enqueue("checks", 0);
    let b = w.enqueue("work", 1);
    let runner = w.runner();
    w.until(&runner, "a waits for its checks", || {
        let waiting_on = w.run_of(a).and_then(|run| run.waiting_on);
        matches!(waiting_on, Some(WaitingOn::Automatic(_)))
    });
    w.poll_on(&runner);
    assert!(w.run_of(b).is_none(), "a has the place");

    w.shared.checks_pass.store(true, Ordering::SeqCst);
    w.until(&runner, "both finish", || w.is_done(a) && w.is_done(b));
    w.assert_ran(&[(a, "before"), (a, "after"), (b, "work")]);
}

#[test]
fn an_unmarked_phase_and_an_exempt_item_keep_the_place_at_a_persons_gate() {
    for marked in [false, true] {
        let w = match marked {
            false => world_with(PhaseDef::new("finish", "work", MERGE)),
            true => world(),
        };
        let a = w.enqueue("flat", 0);
        let b = w.enqueue("work", 1);
        if marked {
            w.shared.exempt.lock().unwrap().insert(a);
        }
        let runner = w.runner();
        w.until(&runner, "a waits at its gate", || w.gate_row(a).is_some());
        w.poll_on(&runner);
        assert!(w.run_of(b).is_none(), "a has the place");

        w.approve(a);
        w.until(&runner, "both finish", || w.is_done(a) && w.is_done(b));
        w.assert_ran(&[(a, "before"), (a, "after"), (b, "work")]);
    }
}

// ---------------------------------------------------------------------------
// The agent pool (#361)
// ---------------------------------------------------------------------------

/// [`world`] with one agent place, which a run outside the queue has.
fn world_with_agent_taken(phase: PhaseDef) -> World {
    let w = world_of(vec![phase], 1);
    w.occupy_agent();
    w
}

#[test]
fn agent_steps_of_a_phase_without_agents_take_no_agent_place() {
    for (marked, exempt) in [(true, false), (true, true), (false, false)] {
        let w = world_with_agent_taken(match marked {
            true => marked_phase(),
            false => PhaseDef::new("finish", "work", MERGE),
        });
        let a = w.enqueue("agents", 0);
        if exempt {
            w.shared.exempt.lock().unwrap().insert(a);
        }
        let runner = w.runner();
        w.until(&runner, "a finishes", || w.is_done(a));

        let mut steps: Vec<String> = w.log().into_iter().map(|r| r.step).collect();
        steps.sort();
        assert_eq!(steps, ["before", "left", "right"]);
        assert!(w.log().iter().all(|r| r.merging == [a.to_string()]));
        w.assert_agent_untouched();
    }
}

#[test]
fn a_run_takes_no_agent_place_after_an_answered_gate() {
    for workflow in ["flat", "nested"] {
        let w = world_with_agent_taken(marked_phase());
        let a = w.enqueue(workflow, 0);
        let runner = w.runner();
        w.until(&runner, "a gives its place back at its gate", || {
            w.gate_row(a).is_some() && w.shared.merging().is_empty()
        });
        w.approve(a);
        w.until(&runner, "a finishes", || w.is_done(a));
        w.assert_ran(&[(a, "before"), (a, "after")]);
        w.assert_agent_untouched();
    }
}

#[test]
fn a_run_resumed_with_its_gate_place_takes_no_agent_place() {
    for workflow in ["flat", "nested"] {
        let w = world_with_agent_taken(marked_phase());
        let a = w.enqueue(workflow, 0);
        let b = w.enqueue_busy(1);
        let runner = w.runner();
        w.until(&runner, "b works", || w.has_run(b, "work"));
        w.approve(a);
        w.until(&runner, "a waits for the place", || w.is_suspended(a));
        w.finish(b);
        w.until(&runner, "both finish", || w.is_done(a) && w.is_done(b));
        w.assert_ran(&[(a, "before"), (b, "work"), (a, "after")]);
        w.assert_agent_untouched();
    }
}

#[test]
fn a_run_resumed_after_its_engine_died_takes_no_agent_place() {
    for workflow in ["flat", "nested"] {
        let w = world_with_agent_taken(marked_phase());
        let a = w.enqueue(workflow, 0);
        let runner = w.runner();
        w.until(&runner, "a waits at its gate", || w.gate_row(a).is_some());
        w.approve_and_crash(&runner, a);
        w.until(&runner, "a finishes", || w.is_done(a));
        w.assert_ran(&[(a, "before"), (a, "after")]);
        w.assert_agent_untouched();
    }
}

#[test]
fn another_items_run_takes_the_agent_place_while_a_merge_is_in_its_agent_step() {
    let phases = vec![
        PhaseDef::new("run", "work", AGENT).running_agents(),
        marked_phase(),
    ];
    let w = world_of(phases, 1);
    let a = w.enqueue_busy(0);
    let runner = w.runner();
    w.until(&runner, "a works", || w.has_run(a, "work"));
    assert_eq!(w.agent_pool(), (vec![], vec![]));

    let b = w.enqueue_in("run", "work", 1);
    w.shared.busy.lock().unwrap().insert(b);
    w.until(&runner, "b works beside a", || w.has_run(b, "work"));
    assert!(!w.is_done(a));
    assert_eq!(w.shared.merging(), [a.to_string()]);
    let run_b = w.run_of(b).expect("b has a run").id;
    assert_eq!(w.agent_pool(), (vec![run_b], vec![]));

    w.finish(a);
    w.finish(b);
    w.until(&runner, "both finish", || w.is_done(a) && w.is_done(b));
}
