//! The queue runner (#287), with the in-memory queue, pool and workflow stores and a fake
//! host that records the runner's calls. Each test moves runs by hand, as an engine would:
//! it takes a run's lease (and its start place), completes, fails or suspends it, or lets
//! its lease run out.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, Utc};
use runkon_flow::dsl::GateKind;
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::traits::gate_approval_store::GateAnswer;
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::{GateStepInfo, NewRun, NewStep, StepUpdate};
use runkon_flow::types::{GateWait, WaitingOn, WorkflowRun, NO_AGENT_POOL};
use runkon_pool::{
    Fenced, Holder, InMemoryPoolStore, Place, PoolError, PoolKey, PoolSize, PoolSpec, PoolStatus,
    PoolStore, WakeCounter, WakeSignal,
};
use runkon_queue::{
    after_status, wait_for, Admission, AfterEnd, AfterHold, AfterTarget, AttemptEnd, BlockerStatus,
    Claim, ClaimEnd, ClaimEnded, Claimant, Claimed, GateDeath, InMemoryQueueStore, ItemId,
    ItemLabel, ItemRef, ItemRevision, NewItem, ParkReason, Pause, PauseAllow, PersonRequest,
    PhaseDef, PhaseLaunch, PhaseName, PhaseState, PhaseStep, Phases, Placement, PollReport,
    QueueError, QueueEvent, QueueHost, QueueItem, QueueStore, RememberedOutcome, RememberedResult,
    RemoveOutcome, ResumeReason, RetryOption, RunResume, RunStart, RunVerdict, Runner,
    RunnerConfig, RunnerInfo, RunnerStore, RunnerStores, SendBack, StartGate, StartHold,
    StartVerdict, StoredItem, Wait, WaitFacts, RUNNER_CLAIMANT,
};
use runkon_test_support::FakeClock;
use serde_json::Value;
use tracing::field::{Field, Visit};

/// The engine's lease and place TTL in these tests.
const RUN_TTL: i64 = 30;

// ---------------------------------------------------------------------------
// The fake host
// ---------------------------------------------------------------------------

struct FakeHost {
    phases: Phases,
    runs: Arc<InMemoryWorkflowPersistence>,
    clock: Arc<FakeClock>,
    starts: Mutex<Vec<(String, RunStart)>>,
    resumes: Mutex<Vec<(String, RunResume)>>,
    events: Mutex<Vec<QueueEvent>>,
    admission: Mutex<HashMap<PoolKey, Admission>>,
    blockers: Mutex<HashMap<String, BlockerStatus>>,
    /// The answer to `run_ended` and `run_missing`; `None` answers `RunVerdict::Default`.
    verdict: Mutex<Option<RunVerdict>>,
    /// Answers to `run_ended` and `run_missing` per phase, each given once, in order, before
    /// `verdict`.
    phase_verdicts: Mutex<HashMap<PhaseName, VecDeque<RunVerdict>>>,
    /// What `create_run` saw of each item it made a run for: the item, the phase and the
    /// item's send-backs.
    created_for: Mutex<Vec<(ItemId, PhaseName, Vec<SendBack>)>>,
    /// How often `run_ended` was asked.
    verdicts_asked: AtomicUsize,
    /// The run ids `run_missing` was asked about.
    missing_asked: Mutex<Vec<String>>,
    /// The answer to `start_failed`; `None` answers `StartVerdict::Default`.
    start_verdict: Mutex<Option<StartVerdict>>,
    /// The errors `start_failed` was asked about, as text.
    start_errors: Mutex<Vec<String>>,
    /// Whether an engine takes the run's lease in `start_run`, also when that then fails.
    engine_on_start: AtomicBool,
    /// The host methods that fail, by name.
    failing: Mutex<HashSet<&'static str>>,
    /// The answers to `may_start` per item, in order, the last one repeated; `Go` for an
    /// item not listed.
    gates: Mutex<HashMap<ItemId, VecDeque<StartGate>>>,
    /// The subject per item; the item's id for an item not listed.
    subjects: Mutex<HashMap<ItemId, String>>,
    /// The answers to `fingerprint` per item, in order, the last one repeated; `None` for an
    /// item not listed.
    inputs: Mutex<HashMap<ItemId, VecDeque<String>>>,
    /// The answers to `pool` per item and phase; the phase's pool for one not listed.
    pools: Mutex<HashMap<(ItemId, PhaseName), PoolKey>>,
    /// The host methods that fail transiently, by name and item.
    transient: Mutex<HashSet<(&'static str, ItemId)>>,
    /// When set, the failures above carry a source error, itself caused by this.
    cause: Mutex<Option<&'static str>>,
    /// The items that keep their place at gates.
    exempt: Mutex<HashSet<ItemId>>,
    /// What the engine of the next run started does at once, given the run's id.
    on_start: Mutex<Option<OnStart>>,
    /// What happens during the next `prepare`, before it answers.
    on_prepare: Mutex<Option<Hook>>,
    /// What happens during the next `create_run`, once the run exists or before it fails.
    on_create_run: Mutex<Option<Hook>>,
    /// What happens during the next `admit` or `admit_run`.
    on_admit: Mutex<Option<Hook>>,
    /// What happens during the next `start_run`, before it answers.
    on_start_run: Mutex<Option<Hook>>,
    /// What happens during the next `start_failed`, before it answers.
    on_start_failed: Mutex<Option<Hook>>,
    /// What happens during the next `resume_run`, before it answers.
    on_resume: Mutex<Option<Hook>>,
    /// Whether `create_run` answers the run it already made, to every runner.
    one_run: AtomicBool,
    /// The items `prepare` was called for.
    prepared: Mutex<Vec<ItemId>>,
    /// The runs `create_run` made.
    created: Mutex<Vec<String>>,
    /// The answer to `pool_priority`; the item's position when `None`.
    priority: Mutex<Option<Rank>>,
    /// What `pool_priority` was asked: the item, the phase and `waiting_since`.
    priority_asked: Mutex<Vec<(ItemId, PhaseName, Since)>>,
}

/// A host's `pool_priority`: given the item, the phase, `waiting_since` and `now`.
type Rank = Arc<dyn Fn(&QueueItem<Value>, &PhaseDef, Since, DateTime<Utc>) -> i64 + Send + Sync>;

/// When a waiter started to wait, if it waits.
type Since = Option<DateTime<Utc>>;

type OnStart = Box<dyn FnOnce(&str) + Send>;
type Hook = Box<dyn FnOnce() + Send>;

/// Run `hook` once, if it is set, with no lock held.
fn run_hook(hook: &Mutex<Option<Hook>>) {
    let hook = hook.lock().unwrap().take();
    if let Some(hook) = hook {
        hook();
    }
}

/// The next of `answers`, the last one repeated.
fn next_answer<T: Clone>(answers: &mut VecDeque<T>) -> Option<T> {
    match answers.len() {
        0 | 1 => answers.front().cloned(),
        _ => answers.pop_front(),
    }
}

impl FakeHost {
    /// The next answer queued for `phase`, if any.
    fn phase_verdict(&self, phase: &PhaseName) -> Option<RunVerdict> {
        let mut verdicts = self.phase_verdicts.lock().unwrap();
        verdicts.get_mut(phase).and_then(VecDeque::pop_front)
    }

    fn source_error(&self) -> Option<QueueError> {
        let cause = (*self.cause.lock().unwrap())?;
        let io = std::io::Error::other(cause);
        Some(QueueError::host_source("fetch", io))
    }

    fn check(&self, method: &'static str) -> Result<(), QueueError> {
        match self.failing.lock().unwrap().contains(method) {
            true => Err(match self.source_error() {
                Some(source) => QueueError::host_source(format!("{method} refused"), source),
                None => QueueError::host(format!("{method} refused")),
            }),
            false => Ok(()),
        }
    }

    fn check_item(&self, method: &'static str, item: ItemId) -> Result<(), QueueError> {
        if self.transient.lock().unwrap().contains(&(method, item)) {
            let message = format!("{method} timed out");
            return Err(match self.source_error() {
                Some(source) => QueueError::transient_source(message, source),
                None => QueueError::transient(message),
            });
        }
        self.check(method)
    }
}

impl QueueHost<Value> for FakeHost {
    fn describe(&self, item: &QueueItem<Value>) -> ItemLabel {
        ItemLabel {
            title: item.id.to_string(),
            reference: None,
        }
    }

    fn phases(&self) -> &Phases {
        &self.phases
    }

    fn launch(&self, item: &QueueItem<Value>, phase: &PhaseDef) -> Result<PhaseLaunch, QueueError> {
        self.check_item("launch", item.id)?;
        Ok(PhaseLaunch {
            workflow: phase.workflow.clone(),
            inputs: HashMap::new(),
        })
    }

    fn create_run(
        &self,
        item: &QueueItem<Value>,
        phase: &PhaseDef,
        launch: &PhaseLaunch,
    ) -> Result<String, QueueError> {
        if let Err(e) = self.check_item("create_run", item.id) {
            run_hook(&self.on_create_run);
            return Err(e);
        }
        if self.one_run.load(Ordering::SeqCst) {
            if let Some(run_id) = self.created.lock().unwrap().last() {
                return Ok(run_id.clone());
            }
        }
        let run = self
            .runs
            .create_run(
                NewRun {
                    workflow_name: launch.workflow.clone(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "queue".into(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                self.clock.now(),
            )
            .map_err(|e| QueueError::host(e.to_string()))?;
        self.created.lock().unwrap().push(run.id.clone());
        let seen = (item.id, phase.name.clone(), item.send_backs.clone());
        self.created_for.lock().unwrap().push(seen);
        run_hook(&self.on_create_run);
        Ok(run.id)
    }

    fn start_run(
        &self,
        item: &QueueItem<Value>,
        _phase: &PhaseDef,
        run_id: &str,
        start: &RunStart,
    ) -> Result<(), QueueError> {
        if self.engine_on_start.load(Ordering::SeqCst) {
            let taken = self
                .runs
                .acquire_lease(run_id, "engine", RUN_TTL, self.clock.now());
            assert!(taken.expect("acquire_lease").is_some());
        }
        run_hook(&self.on_start_run);
        self.check_item("start_run", item.id)?;
        self.starts
            .lock()
            .unwrap()
            .push((run_id.to_string(), start.clone()));
        let on_start = self.on_start.lock().unwrap().take();
        if let Some(on_start) = on_start {
            on_start(run_id);
        }
        Ok(())
    }

    fn resume_run(&self, run_id: &str, resume: &RunResume) -> Result<(), QueueError> {
        run_hook(&self.on_resume);
        self.check("resume_run")?;
        self.resumes
            .lock()
            .unwrap()
            .push((run_id.to_string(), resume.clone()));
        Ok(())
    }

    fn run_ended(
        &self,
        _item: &QueueItem<Value>,
        phase: &PhaseDef,
        _run: &WorkflowRun,
    ) -> Result<RunVerdict, QueueError> {
        self.verdicts_asked.fetch_add(1, Ordering::SeqCst);
        self.check("run_ended")?;
        if let Some(verdict) = self.phase_verdict(&phase.name) {
            return Ok(verdict);
        }
        Ok(self
            .verdict
            .lock()
            .unwrap()
            .clone()
            .unwrap_or(RunVerdict::Default))
    }

    fn run_missing(
        &self,
        _item: &QueueItem<Value>,
        phase: &PhaseDef,
        run_id: &str,
    ) -> Result<RunVerdict, QueueError> {
        self.missing_asked.lock().unwrap().push(run_id.to_string());
        self.check("run_missing")?;
        if let Some(verdict) = self.phase_verdict(&phase.name) {
            return Ok(verdict);
        }
        let verdict = self.verdict.lock().unwrap().clone();
        Ok(verdict.unwrap_or(RunVerdict::Default))
    }

    fn start_failed(
        &self,
        _item: &QueueItem<Value>,
        _phase: &PhaseDef,
        error: &QueueError,
    ) -> Result<StartVerdict, QueueError> {
        self.start_errors.lock().unwrap().push(error.to_string());
        run_hook(&self.on_start_failed);
        self.check("start_failed")?;
        let verdict = self.start_verdict.lock().unwrap().clone();
        Ok(verdict.unwrap_or(StartVerdict::Default))
    }

    fn prepare(
        &self,
        item: &QueueItem<Value>,
        _phase: &PhaseDef,
    ) -> Result<HashMap<String, String>, QueueError> {
        self.prepared.lock().unwrap().push(item.id);
        run_hook(&self.on_prepare);
        self.check_item("prepare", item.id)?;
        Ok(HashMap::new())
    }

    fn may_start(
        &self,
        item: &QueueItem<Value>,
        _phase: &PhaseDef,
        _now: chrono::DateTime<chrono::Utc>,
    ) -> Result<StartGate, QueueError> {
        self.check("may_start")?;
        let mut gates = self.gates.lock().unwrap();
        let Some(answers) = gates.get_mut(&item.id) else {
            return Ok(StartGate::Go);
        };
        Ok(next_answer(answers).unwrap_or(StartGate::Go))
    }

    fn pool_priority(
        &self,
        item: &QueueItem<Value>,
        phase: &PhaseDef,
        waiting_since: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> i64 {
        let asked = (item.id, phase.name.clone(), waiting_since);
        self.priority_asked.lock().unwrap().push(asked);
        let rank = self.priority.lock().unwrap().clone();
        match rank {
            Some(rank) => rank(item, phase, waiting_since, now),
            None => item.position,
        }
    }

    fn subject(&self, item: &QueueItem<Value>) -> String {
        let subjects = self.subjects.lock().unwrap();
        match subjects.get(&item.id) {
            Some(subject) => subject.clone(),
            None => item.id.to_string(),
        }
    }

    fn fingerprint(
        &self,
        item: &QueueItem<Value>,
        phase: &PhaseDef,
    ) -> Result<Option<String>, QueueError> {
        assert!(phase.remembered, "asked only about remembered phases");
        self.check_item("fingerprint", item.id)?;
        let mut inputs = self.inputs.lock().unwrap();
        Ok(inputs.get_mut(&item.id).and_then(next_answer))
    }

    fn admit(
        &self,
        _item: &QueueItem<Value>,
        pool: &PoolKey,
        _now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Admission, QueueError> {
        run_hook(&self.on_admit);
        Ok(self
            .admission
            .lock()
            .unwrap()
            .get(pool)
            .cloned()
            .unwrap_or(Admission::Admitted))
    }

    fn admit_run(
        &self,
        _run_id: &str,
        pool: &PoolKey,
        _now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Admission, QueueError> {
        run_hook(&self.on_admit);
        Ok(self
            .admission
            .lock()
            .unwrap()
            .get(pool)
            .cloned()
            .unwrap_or(Admission::Admitted))
    }

    fn pool(&self, item: &QueueItem<Value>, phase: &PhaseDef) -> Result<PoolKey, QueueError> {
        self.check_item("pool", item.id)?;
        let pools = self.pools.lock().unwrap();
        let chosen = pools.get(&(item.id, phase.name.clone()));
        Ok(chosen.unwrap_or(&phase.pool).clone())
    }

    fn keeps_place_at_gates(
        &self,
        item: &QueueItem<Value>,
        phase: &PhaseDef,
    ) -> Result<bool, QueueError> {
        assert!(phase.yields_at_gates, "asked only about marked phases");
        self.check_item("keeps_place_at_gates", item.id)?;
        Ok(self.exempt.lock().unwrap().contains(&item.id))
    }

    fn blocker(
        &self,
        _item: &QueueItem<Value>,
        blocker: &ItemRef,
    ) -> Result<BlockerStatus, QueueError> {
        Ok(match blocker {
            ItemRef::External { id, .. } => self
                .blockers
                .lock()
                .unwrap()
                .get(id)
                .cloned()
                .unwrap_or(BlockerStatus::Unknown),
            ItemRef::Item(_) => BlockerStatus::Unknown,
        })
    }

    fn notify(&self, event: &QueueEvent) -> Result<(), QueueError> {
        self.events.lock().unwrap().push(event.clone());
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The world: stores, clock and host
// ---------------------------------------------------------------------------

/// `check` (optional, its own pool, remembered once the host gives a fingerprint), `run`
/// (the agent pool) and `finish` (a merge lane, finishing: it may start while paused with
/// `FinishPhases`).
fn phases() -> Phases {
    Phases::new(vec![
        PhaseDef::new("check", "check-ticket", "check")
            .running_agents()
            .optional()
            .remembered(),
        PhaseDef::new("run", "ticket-to-pr", "agent").running_agents(),
        PhaseDef::new("finish", "verify-and-merge", "merge:main").finishing(),
    ])
    .expect("valid phases")
}

#[derive(Clone)]
struct World {
    clock: Arc<FakeClock>,
    queue: Arc<InMemoryQueueStore>,
    pools: Arc<InMemoryPoolStore>,
    runs: Arc<InMemoryWorkflowPersistence>,
    host: Arc<FakeHost>,
    /// The wake counter the three stores raise; a runner wakes on it when it watches it.
    wake: Arc<WakeCounter>,
}

/// An engine's hold on a run it took: its lease token and generation.
struct Engine {
    token: String,
    generation: i64,
}

fn world(agent_capacity: u32) -> World {
    world_with(agent_capacity, phases())
}

/// The pools of the world, with `agent_capacity` places in `agent`.
fn pool_specs(agent_capacity: u32) -> Vec<PoolSpec> {
    vec![
        PoolSpec::new("agent", agent_capacity),
        PoolSpec::new("agent:*", 1),
        PoolSpec::new("check", 1),
        PoolSpec::new("merge:*", 1),
    ]
}

fn world_with(agent_capacity: u32, phases: Phases) -> World {
    let clock = Arc::new(FakeClock::new());
    let wake = Arc::new(WakeCounter::new());
    let runs = Arc::new(InMemoryWorkflowPersistence::new().with_wake(Arc::clone(&wake)));
    let pools = Arc::new(
        InMemoryPoolStore::new(pool_specs(agent_capacity))
            .expect("valid specs")
            .with_wake(Arc::clone(&wake)),
    );
    let host = Arc::new(FakeHost {
        phases,
        runs: Arc::clone(&runs),
        clock: Arc::clone(&clock),
        starts: Mutex::default(),
        resumes: Mutex::default(),
        events: Mutex::default(),
        admission: Mutex::default(),
        blockers: Mutex::default(),
        verdict: Mutex::default(),
        phase_verdicts: Mutex::default(),
        created_for: Mutex::default(),
        verdicts_asked: AtomicUsize::new(0),
        missing_asked: Mutex::default(),
        start_verdict: Mutex::default(),
        start_errors: Mutex::default(),
        engine_on_start: AtomicBool::new(false),
        failing: Mutex::default(),
        gates: Mutex::default(),
        subjects: Mutex::default(),
        inputs: Mutex::default(),
        pools: Mutex::default(),
        transient: Mutex::default(),
        cause: Mutex::default(),
        exempt: Mutex::default(),
        on_start: Mutex::default(),
        on_prepare: Mutex::default(),
        on_create_run: Mutex::default(),
        on_admit: Mutex::default(),
        on_start_run: Mutex::default(),
        on_start_failed: Mutex::default(),
        on_resume: Mutex::default(),
        one_run: AtomicBool::new(false),
        prepared: Mutex::default(),
        created: Mutex::default(),
        priority: Mutex::default(),
        priority_asked: Mutex::default(),
    });
    World {
        clock,
        queue: Arc::new(InMemoryQueueStore::new().with_wake(Arc::clone(&wake))),
        pools,
        runs,
        host,
        wake,
    }
}

/// The tests count polls, each with one round of grant and advance; the rounds have tests
/// of their own, with [`rounds_config`].
fn config() -> RunnerConfig {
    RunnerConfig {
        poll_interval: std::time::Duration::from_millis(10),
        start_grace: Duration::seconds(10),
        max_rounds: 1,
        ..RunnerConfig::default()
    }
}

/// [`config`] with the default rounds.
fn rounds_config() -> RunnerConfig {
    RunnerConfig {
        max_rounds: RunnerConfig::default().max_rounds,
        ..config()
    }
}

fn plan(phases: &[&str]) -> Vec<runkon_queue::PhaseName> {
    phases.iter().map(|p| (*p).into()).collect()
}

impl World {
    fn stores(&self) -> RunnerStores {
        RunnerStores {
            queue: Arc::clone(&self.queue) as Arc<dyn QueueStore>,
            runner: Arc::clone(&self.queue) as Arc<dyn RunnerStore>,
            pools: Arc::clone(&self.pools) as Arc<dyn PoolStore>,
            runs: Arc::clone(&self.runs) as Arc<dyn WorkflowPersistence>,
        }
    }

    fn fail_host(&self, method: &'static str) {
        self.host.failing.lock().unwrap().insert(method);
    }

    fn heal_host(&self) {
        self.host.failing.lock().unwrap().clear();
        self.host.transient.lock().unwrap().clear();
    }

    /// Have the host answer `pool_priority` with `rank`.
    fn rank<F>(&self, rank: F)
    where
        F: Fn(&QueueItem<Value>, &PhaseDef, Since, DateTime<Utc>) -> i64 + Send + Sync + 'static,
    {
        *self.host.priority.lock().unwrap() = Some(Arc::new(rank));
    }

    /// What `pool_priority` was asked about `item`: the phase and `waiting_since`.
    fn priority_asked(&self, item: ItemId) -> Vec<(PhaseName, Since)> {
        let asked = self.host.priority_asked.lock().unwrap();
        asked
            .iter()
            .filter(|(id, ..)| *id == item)
            .map(|(_, phase, since)| (phase.clone(), *since))
            .collect()
    }

    fn start_count(&self) -> usize {
        self.host.starts.lock().unwrap().len()
    }

    fn refuse_admission(&self, pool: &str, seconds: i64) {
        self.host.admission.lock().unwrap().insert(
            PoolKey::new(pool),
            Admission::Held {
                until: Some(self.clock.now() + Duration::seconds(seconds)),
                reason: "usage limit".into(),
            },
        );
    }

    /// A run made outside the queue.
    fn manual_run(&self) -> String {
        self.runs
            .create_run(
                NewRun {
                    workflow_name: "manual".into(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "cli".into(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                self.clock.now(),
            )
            .expect("create")
            .id
    }

    /// An item whose `finish` run suspended at `review` on the full agent pool; returns
    /// the run and the place that fills the pool.
    fn suspended_item(&self, runner: &Runner<Value, FakeHost>) -> (String, Place) {
        let other = self.occupy("agent", "outside-run");
        let id = self.enqueue(&["finish"]);
        self.poll(runner);
        let run = self.run_of(id);
        let engine = self.engine_takes(&run);
        self.suspend(&run, &engine, "agent", "review");
        (run, other)
    }

    fn runner(&self) -> Runner<Value, FakeHost> {
        self.runner_with(config())
    }

    fn runner_with(&self, config: RunnerConfig) -> Runner<Value, FakeHost> {
        Runner::start(
            self.stores(),
            Arc::clone(&self.host),
            RunnerInfo::new("test host"),
            config,
            self.clock.now(),
        )
        .expect("the runner starts")
    }

    fn poll(&self, runner: &Runner<Value, FakeHost>) -> PollReport {
        runner.poll_once(self.clock.now()).expect("poll")
    }

    fn enqueue(&self, phases: &[&str]) -> ItemId {
        self.enqueue_item(NewItem::new(Value::Null, plan(phases)))
    }

    fn enqueue_item(&self, item: NewItem<Value>) -> ItemId {
        self.queue
            .enqueue(item, self.clock.now())
            .expect("enqueue")
            .id
    }

    fn item(&self, id: ItemId) -> StoredItem {
        self.queue.get(&id).expect("get").expect("the item exists")
    }

    fn update(&self, item: &StoredItem) {
        assert!(self
            .queue
            .update(item, self.clock.now())
            .expect("update")
            .is_applied());
    }

    /// The run of the item's current phase.
    fn run_of(&self, id: ItemId) -> String {
        match self.item(id).phase {
            PhaseState::InPhase {
                run_id: Some(run_id),
                ..
            } => run_id,
            other => panic!("item {id} has no phase run: {other:?}"),
        }
    }

    fn step_of(&self, id: ItemId) -> Option<PhaseStep> {
        match self.item(id).phase {
            PhaseState::InPhase { step, .. } => Some(step),
            _ => None,
        }
    }

    fn status(&self, run_id: &str) -> WorkflowRunStatus {
        self.runs
            .get_run(run_id)
            .expect("get_run")
            .expect("the run exists")
            .status
    }

    fn start_of(&self, run_id: &str) -> RunStart {
        self.host
            .starts
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(id, _)| id == run_id)
            .map(|(_, start)| start.clone())
            .unwrap_or_else(|| panic!("run {run_id} was never started"))
    }

    fn resumes(&self) -> Vec<(String, RunResume)> {
        self.host.resumes.lock().unwrap().clone()
    }

    fn events(&self) -> Vec<&'static str> {
        self.host
            .events
            .lock()
            .unwrap()
            .iter()
            .map(QueueEvent::name)
            .collect()
    }

    fn clear_events(&self) {
        self.host.events.lock().unwrap().clear();
    }

    fn places(&self, pool: &str) -> Vec<Place> {
        self.pools
            .status(self.clock.now())
            .expect("status")
            .into_iter()
            .filter(|s| s.pool.as_str() == pool)
            .flat_map(|s| s.places)
            .collect()
    }

    fn holders(&self, pool: &str) -> Vec<Holder> {
        self.places(pool).into_iter().map(|p| p.holder).collect()
    }

    fn waiters(&self, pool: &str) -> Vec<Holder> {
        self.pools
            .status(self.clock.now())
            .expect("status")
            .into_iter()
            .filter(|s| s.pool.as_str() == pool)
            .flat_map(|s| s.waiters)
            .map(|w| w.holder)
            .collect()
    }

    /// Take a place for a holder outside the queue.
    fn occupy(&self, pool: &str, holder: &str) -> Place {
        self.pools
            .acquire(
                &PoolKey::new(pool),
                &Holder::run(holder, "elsewhere"),
                0,
                Duration::seconds(RUN_TTL),
                self.clock.now(),
            )
            .expect("acquire")
            .expect("the pool has room")
    }

    /// [`occupy`](Self::occupy) with a place that outlasts a run's lease, so those in line
    /// for the pool stay there when a run dies.
    fn occupy_long(&self, pool: &str, holder: &str) {
        let place = self.occupy(pool, holder);
        let renewed = self
            .pools
            .renew(&place, Duration::seconds(1000), self.clock.now());
        assert!(renewed.expect("renew").is_applied());
    }

    /// What an engine does when it starts (or resumes) the run: take its lease, mark it
    /// running, and take over the start place it was given, if any.
    fn engine_takes(&self, run_id: &str) -> Engine {
        let now = self.clock.now();
        let token = ulid::Ulid::new().to_string();
        let generation = self
            .runs
            .acquire_lease(run_id, &token, RUN_TTL, now)
            .expect("acquire_lease")
            .expect("the lease is free");
        let _ = self
            .runs
            .update_run_status_fenced(
                run_id,
                &token,
                generation,
                WorkflowRunStatus::Running,
                None,
                None,
                now,
            )
            .expect("mark running");
        let start = self
            .host
            .starts
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(id, _)| id == run_id)
            .and_then(|(_, start)| start.start_place.clone());
        if let Some(place) = start {
            let _ = self
                .pools
                .transfer(
                    &place,
                    &Holder::run(run_id, "<start>"),
                    Duration::seconds(RUN_TTL),
                    now,
                )
                .expect("transfer");
        }
        Engine { token, generation }
    }

    /// Release every place `run_id` holds, as its engine does when the run ends.
    fn release_run_places(&self, run_id: &str) {
        for status in self.pools.status(self.clock.now()).expect("status") {
            for place in status.places {
                if matches!(&place.holder, Holder::Run { run_id: r, .. } if r == run_id) {
                    let _ = self.pools.release(&place).expect("release");
                }
            }
        }
    }

    fn end_run(&self, run_id: &str, status: WorkflowRunStatus, error: Option<&str>) {
        self.release_run_places(run_id);
        let _ = self
            .runs
            .update_run_status(run_id, status, None, error, self.clock.now())
            .expect("update_run_status");
    }

    fn complete(&self, run_id: &str) {
        self.end_run(run_id, WorkflowRunStatus::Completed, None);
    }

    fn fail(&self, run_id: &str) {
        self.end_run(run_id, WorkflowRunStatus::Failed, Some("boom"));
    }

    /// The run suspends at `step` because `pool` is full: it joins the pool's waiters,
    /// goes `waiting` on the pool and gives up its lease and places.
    fn suspend(&self, run_id: &str, engine: &Engine, pool: &str, step: &str) {
        let now = self.clock.now();
        self.release_run_places(run_id);
        assert!(self
            .pools
            .acquire(
                &PoolKey::new(pool),
                &Holder::run(run_id, step),
                0,
                Duration::seconds(RUN_TTL),
                now,
            )
            .expect("acquire")
            .is_none());
        assert!(self
            .runs
            .set_run_waiting(
                run_id,
                &engine.token,
                engine.generation,
                &WaitingOn::Resource {
                    run_id: run_id.to_string(),
                    pool: PoolKey::new(pool),
                    step: step.to_string(),
                    since: now.to_rfc3339(),
                },
            )
            .expect("set_run_waiting"));
        assert!(self
            .runs
            .release_lease(run_id, &engine.token, engine.generation)
            .expect("release_lease"));
    }
}

/// What a run of a phase that runs no agents is started and resumed with.
fn no_agent_pool() -> Option<PoolKey> {
    Some(PoolKey::new(NO_AGENT_POOL))
}

fn is_run(holder: &Holder, run_id: &str) -> bool {
    matches!(holder, Holder::Run { run_id: r, .. } if r == run_id)
}

fn is_item(holder: &Holder, item: ItemId) -> bool {
    matches!(holder, Holder::QueueItem { item_id, .. } if *item_id == item.to_string())
}

// ---------------------------------------------------------------------------
// Queue order
// ---------------------------------------------------------------------------

#[test]
fn phases_start_in_queue_order_through_their_pools() {
    let w = world(1);
    let a = w.enqueue(&["run", "finish"]);
    let b = w.enqueue(&["run", "finish"]);
    let runner = w.runner();

    let report = w.poll(&runner);
    assert_eq!(report.started.len(), 1);
    let run_a = w.run_of(a);
    assert_eq!(report.started, vec![run_a.clone()]);
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));
    assert_eq!(w.step_of(b), Some(PhaseStep::Waiting));
    assert!(is_item(&w.waiters("agent")[0], b), "b waits in line");

    w.engine_takes(&run_a);
    assert!(w.poll(&runner).started.is_empty(), "b waits while a runs");

    w.complete(&run_a);
    let report = w.poll(&runner);
    let run_b = w.run_of(b);
    assert_eq!(report.started, vec![run_b]);
    assert_eq!(
        w.item(a).current_phase().map(|p| p.as_str()),
        Some("finish")
    );

    // a's next phase starts in its merge lane.
    let report = w.poll(&runner);
    assert_eq!(report.started, vec![w.run_of(a)]);
    assert!(is_item(&w.holders("merge:main")[0], a));
}

#[test]
fn an_earlier_item_that_joins_the_line_later_still_goes_first() {
    let w = world(1);
    let first = w.enqueue(&["run"]);
    let second = w.enqueue_item(
        NewItem::new(Value::Null, plan(&["run"])).depending_on(vec![ItemRef::external("pr", "7")]),
    );
    let third = w.enqueue(&["run"]);
    let runner = w.runner();

    w.poll(&runner);
    let run_first = w.run_of(first);
    w.engine_takes(&run_first);
    assert!(
        w.waiters("agent").iter().all(|h| !is_item(h, second)),
        "a blocked item doesn't wait in line"
    );
    assert!(is_item(&w.waiters("agent")[0], third));

    // The blocker is done: `second` joins the line after `third`, but ranks first.
    w.host
        .blockers
        .lock()
        .unwrap()
        .insert("7".into(), BlockerStatus::Done);
    w.clock.advance(5);
    w.poll(&runner);
    assert!(is_item(&w.waiters("agent")[0], second));

    w.complete(&run_first);
    let report = w.poll(&runner);
    assert_eq!(report.started, vec![w.run_of(second)]);
    assert_eq!(w.step_of(third), Some(PhaseStep::Waiting));
}

// ---------------------------------------------------------------------------
// Who holds a phase's place
// ---------------------------------------------------------------------------

#[test]
fn a_run_phase_hands_the_items_agent_place_to_its_run() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);

    let start = w.start_of(&run_a);
    let place = start.start_place.clone().expect("a start place");
    assert!(is_item(&place.holder, a));
    assert_eq!(place.pool, PoolKey::new("agent"));
    assert_eq!(start.agent_pool, Some(PoolKey::new("agent")));
    assert_eq!(start.launch.workflow, "ticket-to-pr");
    assert_eq!(start.pool_priority, w.item(a).position);

    w.engine_takes(&run_a);
    let holders = w.holders("agent");
    assert_eq!(holders.len(), 1);
    assert!(is_run(&holders[0], &run_a), "{holders:?}");

    // The runner leaves the run's place alone while it runs.
    w.poll(&runner);
    assert!(is_run(&w.holders("agent")[0], &run_a));
}

#[test]
fn a_check_runs_in_the_check_pool_beside_a_run_phase() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let b = w.enqueue(&["check", "run"]);
    let runner = w.runner();

    let report = w.poll(&runner);
    assert_eq!(
        report.started.len(),
        2,
        "the check doesn't wait for the agent pool"
    );
    let run_a = w.run_of(a);
    let check_b = w.run_of(b);
    let start = w.start_of(&check_b);
    assert_eq!(start.agent_pool, Some(PoolKey::new("check")));
    assert_eq!(
        start.start_place.expect("place").pool,
        PoolKey::new("check")
    );
    assert_eq!(start.launch.workflow, "check-ticket");

    w.engine_takes(&run_a);
    w.engine_takes(&check_b);
    assert!(is_run(&w.holders("agent")[0], &run_a));
    assert!(is_run(&w.holders("check")[0], &check_b));

    // After its check, b waits for the agent pool behind nothing but a's run.
    w.complete(&check_b);
    w.poll(&runner);
    w.poll(&runner);
    assert_eq!(w.item(b).current_phase().map(|p| p.as_str()), Some("run"));
    assert_eq!(w.step_of(b), Some(PhaseStep::Waiting));
}

#[test]
fn two_runs_never_hold_an_agent_place_at_once() {
    let w = world(1);
    let items: Vec<ItemId> = (0..3).map(|_| w.enqueue(&["run"])).collect();
    let runner = w.runner();
    let mut done = 0;
    for _ in 0..10 {
        let report = w.poll(&runner);
        for run in &report.started {
            w.engine_takes(run);
        }
        let runs_in_agent = w
            .holders("agent")
            .iter()
            .filter(|h| matches!(h, Holder::Run { .. }))
            .count();
        assert!(runs_in_agent <= 1, "{:?}", w.holders("agent"));
        assert!(w.places("agent").len() <= 1);
        if let Some(Holder::Run { run_id, .. }) = w.holders("agent").first().cloned() {
            w.complete(&run_id);
            done += 1;
        }
    }
    assert_eq!(done, 3);
    assert!(items.iter().all(|id| w.item(*id).is_done()));
}

#[test]
fn a_merge_place_is_held_by_the_item_for_the_whole_phase() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    let start = w.start_of(&run_a);
    assert_eq!(start.start_place, None);
    assert_eq!(start.agent_pool, no_agent_pool());

    w.engine_takes(&run_a);
    for _ in 0..2 {
        w.clock.advance(60);
        w.poll(&runner);
        let holders = w.holders("merge:main");
        assert_eq!(holders.len(), 1);
        assert!(
            is_item(&holders[0], a),
            "renewed, never reaped: {holders:?}"
        );
    }

    w.complete(&run_a);
    w.poll(&runner);
    assert!(w.item(a).is_done());
    assert!(
        w.places("merge:main").is_empty(),
        "released when the phase ends"
    );
}

// ---------------------------------------------------------------------------
// Suspended runs
// ---------------------------------------------------------------------------

#[test]
fn a_suspended_run_is_resumed_when_a_place_frees_up() {
    let w = world(1);
    let other = w.occupy("agent", "outside-run");
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    let engine = w.engine_takes(&run_a);
    w.suspend(&run_a, &engine, "agent", "review");

    w.clear_events();
    w.poll(&runner);
    let events = w.events();
    assert_eq!(
        events.iter().filter(|e| **e == "run.suspended").count(),
        1,
        "{events:?}"
    );
    assert!(w.resumes().is_empty(), "the pool is still full");
    w.poll(&runner);
    assert_eq!(
        w.events().iter().filter(|e| **e == "run.suspended").count(),
        1,
        "reported once"
    );

    assert!(w.pools.release(&other).expect("release").is_applied());
    let report = w.poll(&runner);
    assert_eq!(report.resumed, vec![run_a.clone()]);
    let resumes = w.resumes();
    assert_eq!(resumes.len(), 1);
    assert_eq!(resumes[0].0, run_a);
    assert_eq!(
        resumes[0].1.reason,
        ResumeReason::Granted {
            pool: PoolKey::new("agent")
        }
    );
    assert!(
        is_run(&w.holders("agent")[0], &run_a),
        "granted for the run"
    );
    assert!(w.events().contains(&"pool.granted"));
    assert!(w.events().contains(&"run.resumed"));

    w.poll(&runner);
    assert_eq!(w.resumes().len(), 1, "resumed once");
}

/// The priority `holder` waits with in `pool`.
fn waiter_priority(w: &World, pool: &str, holder: impl Fn(&Holder) -> bool) -> i64 {
    w.pools
        .status(w.clock.now())
        .expect("status")
        .into_iter()
        .filter(|s| s.pool.as_str() == pool)
        .flat_map(|s| s.waiters)
        .find(|waiter| holder(&waiter.holder))
        .expect("the holder waits")
        .priority
}

#[test]
fn an_item_moved_first_is_granted_its_place_first() {
    let w = world(1);
    let other = w.occupy("agent", "outside-run");
    let a = w.enqueue(&["run"]);
    let b = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    assert!(is_item(&w.waiters("agent")[0], a), "a waits ahead of b");

    w.queue
        .reposition(&[b], Placement::First, w.clock.now())
        .expect("reposition");
    w.poll(&runner);
    assert!(is_item(&w.waiters("agent")[0], b), "b now ranks first");
    assert_eq!(
        waiter_priority(&w, "agent", |h| is_item(h, b)),
        w.item(b).position
    );
    assert_eq!(
        waiter_priority(&w, "agent", |h| is_item(h, a)),
        w.item(a).position
    );

    assert!(w.pools.release(&other).expect("release").is_applied());
    let report = w.poll(&runner);
    assert_eq!(report.started, vec![w.run_of(b)]);
    assert_eq!(w.step_of(a), Some(PhaseStep::Waiting));
}

#[test]
fn a_suspended_run_whose_item_moved_first_is_resumed_first() {
    let w = world(1);
    let other = w.occupy("check", "outside-run");
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let (run_a, run_b) = (w.run_of(a), w.run_of(b));
    let engine_a = w.engine_takes(&run_a);
    let engine_b = w.engine_takes(&run_b);
    w.suspend(&run_a, &engine_a, "check", "review");
    w.suspend(&run_b, &engine_b, "check", "review");

    // The runner sets each run's waiter to its item's position.
    w.poll(&runner);
    assert!(w.resumes().is_empty(), "the pool is still full");
    assert_eq!(
        waiter_priority(&w, "check", |h| is_run(h, &run_b)),
        w.item(b).position
    );
    assert!(
        is_run(&w.waiters("check")[0], &run_a),
        "a's run waits ahead"
    );

    w.queue
        .reposition(&[b], Placement::First, w.clock.now())
        .expect("reposition");
    assert!(w.pools.release(&other).expect("release").is_applied());
    let report = w.poll(&runner);
    assert_eq!(report.resumed, vec![run_b.clone()]);
    let resumes = w.resumes();
    assert_eq!(resumes.len(), 1);
    assert_eq!(resumes[0].0, run_b);
    assert_eq!(resumes[0].1.pool_priority, w.item(b).position);
    assert!(is_run(&w.holders("check")[0], &run_b));
    assert!(is_run(&w.waiters("check")[0], &run_a));
}

// ---------------------------------------------------------------------------
// The host's pool priority
// ---------------------------------------------------------------------------

/// A runner of `w` on `pools`.
fn runner_on(w: &World, pools: &Arc<HookedPools<LineCounter>>) -> Runner<Value, FakeHost> {
    Runner::start(
        RunnerStores {
            pools: Arc::clone(pools) as Arc<dyn PoolStore>,
            ..w.stores()
        },
        Arc::clone(&w.host),
        RunnerInfo::new("test host"),
        config(),
        w.clock.now(),
    )
    .expect("start")
}

#[test]
fn a_host_that_does_not_rank_gives_the_item_position() {
    let w = world(1);
    let other = w.occupy("agent", "outside-run");
    let a = w.enqueue(&["run"]);
    let b = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    for id in [a, b] {
        let priority = waiter_priority(&w, "agent", |h| is_item(h, id));
        assert_eq!(priority, w.item(id).position);
    }

    assert!(w.pools.release(&other).expect("release").is_applied());
    w.poll(&runner);
    let run = w.run_of(a);
    assert_eq!(w.start_of(&run).pool_priority, w.item(a).position);
}

#[test]
fn a_later_item_the_host_ranks_first_gets_the_next_place() {
    let w = world(1);
    let other = w.occupy("agent", "outside-run");
    let a = w.enqueue(&["run"]);
    let b = w.enqueue(&["run"]);
    w.rank(move |item, _, _, _| if item.id == b { -1 } else { item.position });
    let runner = w.runner();
    w.poll(&runner);
    assert!(is_item(&w.waiters("agent")[0], b), "b waits ahead of a");
    assert_eq!(waiter_priority(&w, "agent", |h| is_item(h, b)), -1);

    assert!(w.pools.release(&other).expect("release").is_applied());
    let report = w.poll(&runner);
    let run = w.run_of(b);
    assert_eq!(report.started, vec![run.clone()]);
    assert_eq!(w.start_of(&run).pool_priority, -1);
    assert_eq!(w.step_of(a), Some(PhaseStep::Waiting));
}

#[test]
fn an_item_waiter_is_re_ranked_once_when_the_host_answer_changes() {
    let w = world(1);
    w.occupy_long("agent", "outside-run");
    let answer = Arc::new(AtomicI64::new(5));
    let given = Arc::clone(&answer);
    w.rank(move |_, _, _, _| given.load(Ordering::SeqCst));
    let a = w.enqueue(&["run"]);
    let pools = counting_pools(&w.pools);
    let runner = runner_on(&w, &pools);
    let joined = w.clock.now();
    let set_priorities = || pools.hook.set_priorities.load(Ordering::SeqCst);

    w.poll(&runner);
    w.poll(&runner);
    assert_eq!(set_priorities(), 0, "the answer it joined with holds");
    assert_eq!(waiter_priority(&w, "agent", |h| is_item(h, a)), 5);
    let asked = w.priority_asked(a);
    assert_eq!(
        asked[0],
        (PhaseName::from("run"), None),
        "asked as it joins"
    );
    assert!(asked.contains(&(PhaseName::from("run"), Some(joined))));

    answer.store(-3, Ordering::SeqCst);
    w.poll(&runner);
    assert_eq!(set_priorities(), 1);
    assert_eq!(waiter_priority(&w, "agent", |h| is_item(h, a)), -3);
    w.poll(&runner);
    assert_eq!(set_priorities(), 1, "unchanged, so not set again");
}

#[test]
fn a_suspended_run_is_re_ranked_once_when_the_host_answer_changes() {
    let w = world(1);
    w.occupy_long("check", "outside-run");
    let answer = Arc::new(AtomicI64::new(7));
    let given = Arc::clone(&answer);
    w.rank(move |_, _, _, _| given.load(Ordering::SeqCst));
    let a = w.enqueue(&["finish"]);
    let pools = counting_pools(&w.pools);
    let runner = runner_on(&w, &pools);
    let set_priorities = || pools.hook.set_priorities.load(Ordering::SeqCst);
    w.poll(&runner);
    let run = w.run_of(a);
    assert_eq!(w.start_of(&run).pool_priority, 7);
    let engine = w.engine_takes(&run);
    // The engine joins with 0 here, not the 7 it was given.
    w.suspend(&run, &engine, "check", "review");
    let suspended = w.clock.now();

    w.poll(&runner);
    assert_eq!(set_priorities(), 1);
    assert_eq!(waiter_priority(&w, "check", |h| is_run(h, &run)), 7);
    let asked = w.priority_asked(a);
    assert!(
        asked.contains(&(PhaseName::from("finish"), Some(suspended))),
        "asked with the phase its item is in and when it started to wait: {asked:?}"
    );
    w.poll(&runner);
    assert_eq!(set_priorities(), 1, "unchanged, so not set again");

    answer.store(-2, Ordering::SeqCst);
    w.poll(&runner);
    assert_eq!(set_priorities(), 2);
    assert_eq!(waiter_priority(&w, "check", |h| is_run(h, &run)), -2);
    w.poll(&runner);
    assert_eq!(set_priorities(), 2);
}

#[test]
fn a_host_can_move_up_a_long_wait() {
    let w = world(1);
    w.occupy_long("agent", "outside-run");
    w.rank(|item, _, waiting_since, now| match waiting_since {
        Some(since) if now - since >= Duration::seconds(20) => -100,
        _ => item.position,
    });
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let b = w.enqueue(&["run"]);
    w.poll(&runner);
    assert_eq!(
        waiter_priority(&w, "agent", |h| is_item(h, a)),
        w.item(a).position
    );

    w.clock.advance(25);
    let c = w.enqueue(&["run"]);
    w.poll(&runner);
    for id in [a, b] {
        assert_eq!(waiter_priority(&w, "agent", |h| is_item(h, id)), -100);
    }
    assert_eq!(
        waiter_priority(&w, "agent", |h| is_item(h, c)),
        w.item(c).position,
        "c has only just joined"
    );
}

#[test]
fn a_phase_start_is_ranked_by_the_phase_it_starts() {
    let w = world(1);
    w.rank(|item, phase, _, _| match phase.name.as_str() {
        "finish" => -100,
        _ => item.position,
    });
    let merge = w.occupy("merge:main", "outside-run");
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    assert_eq!(waiter_priority(&w, "merge:main", |h| is_item(h, a)), -100);
    assert!(w
        .priority_asked(a)
        .contains(&(PhaseName::from("finish"), None)));
    let run_b = w.run_of(b);
    assert_eq!(w.start_of(&run_b).pool_priority, w.item(b).position);

    assert!(w.pools.release(&merge).expect("release").is_applied());
    w.poll(&runner);
    let run_a = w.run_of(a);
    assert_eq!(w.start_of(&run_a).pool_priority, -100);
}

#[test]
fn a_suspended_child_is_resumed_through_its_root() {
    let w = world(1);
    let other = w.occupy("agent", "outside-run");
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    w.poll(&runner);
    let root = w.run_of(a);
    let root_engine = w.engine_takes(&root);
    let child = w
        .runs
        .create_run(
            NewRun {
                workflow_name: "child".into(),
                parent_run_id: root.clone(),
                dry_run: false,
                trigger: "test".into(),
                definition_snapshot: None,
                parent_workflow_run_id: Some(root.clone()),
            },
            w.clock.now(),
        )
        .expect("create child")
        .id;
    let child_engine = Engine {
        generation: w
            .runs
            .acquire_lease(&child, &root_engine.token, RUN_TTL, w.clock.now())
            .expect("lease")
            .expect("free"),
        token: root_engine.token.clone(),
    };
    w.suspend(&child, &child_engine, "agent", "build");
    assert!(w
        .runs
        .release_lease(&root, &root_engine.token, root_engine.generation)
        .expect("release_lease"));
    assert_eq!(w.status(&root), WorkflowRunStatus::Waiting);

    w.poll(&runner);
    assert!(w.resumes().is_empty());
    assert!(w.pools.release(&other).expect("release").is_applied());
    w.poll(&runner);
    let resumes = w.resumes();
    assert_eq!(resumes.len(), 1);
    assert_eq!(resumes[0].0, root, "the root is resumed");
    assert!(is_run(&w.holders("agent")[0], &child), "the child's place");
    let suspended = w
        .host
        .events
        .lock()
        .unwrap()
        .iter()
        .find_map(|e| match e {
            QueueEvent::RunSuspended { run_id, item, .. } => Some((run_id.clone(), *item)),
            _ => None,
        })
        .expect("run.suspended");
    assert_eq!(suspended, (child, Some(a)));
}

// ---------------------------------------------------------------------------
// Dead runs and reaped places
// ---------------------------------------------------------------------------

fn run_dies(w: &World) {
    w.clock.advance(RUN_TTL + 1);
}

#[test]
fn a_dead_run_is_resumed_up_to_the_limit_then_its_item_is_parked() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let mut runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    w.engine_takes(&run_a);

    for resume in 1..=3 {
        run_dies(&w);
        let report = w.poll(&runner);
        assert_eq!(report.resumed_dead, vec![run_a.clone()], "resume {resume}");
        assert_eq!(w.status(&run_a), WorkflowRunStatus::NeedsResume);
        assert_eq!(w.resumes().len(), resume);
        assert_eq!(w.resumes().last().unwrap().1.reason, ResumeReason::Died);
        assert_eq!(
            w.resumes().last().unwrap().1.agent_pool,
            Some(PoolKey::new("agent"))
        );
        assert_eq!(w.queue.run_resumes(&run_a).unwrap(), resume as u32);

        // Not resumed twice before its new engine shows up.
        assert!(w.poll(&runner).resumed_dead.is_empty());

        if resume == 2 {
            // The count survives a runner restart.
            runner.shutdown(w.clock.now()).expect("shutdown");
            runner = w.runner();
        }
        w.engine_takes(&run_a);
    }

    run_dies(&w);
    let report = w.poll(&runner);
    assert_eq!(report.failed_dead, vec![run_a.clone()]);
    assert_eq!(w.resumes().len(), 3, "no fourth resume");
    assert_eq!(w.status(&run_a), WorkflowRunStatus::Failed);
    let item = w.item(a);
    match &item.park.as_ref().expect("parked").reason {
        ParkReason::RunDied {
            phase,
            run_id,
            resumes,
            ..
        } => {
            assert_eq!(phase.as_str(), "run");
            assert_eq!(run_id, &run_a);
            assert_eq!(*resumes, 3);
        }
        other => panic!("parked for {other:?}"),
    }
    assert_eq!(item.claim, None);
}

#[test]
fn max_resumes_is_configurable() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner_with(RunnerConfig {
        max_resumes: 1,
        ..config()
    });
    w.poll(&runner);
    let run_a = w.run_of(a);
    w.engine_takes(&run_a);
    run_dies(&w);
    assert_eq!(w.poll(&runner).resumed_dead, vec![run_a.clone()]);
    w.engine_takes(&run_a);
    run_dies(&w);
    assert_eq!(w.poll(&runner).failed_dead, vec![run_a]);
    assert!(w.item(a).is_parked());
}

#[test]
fn a_dead_run_outside_the_queue_is_resumed_too() {
    let w = world(1);
    let run = w
        .runs
        .create_run(
            NewRun {
                workflow_name: "manual".into(),
                parent_run_id: String::new(),
                dry_run: false,
                trigger: "cli".into(),
                definition_snapshot: None,
                parent_workflow_run_id: None,
            },
            w.clock.now(),
        )
        .expect("create")
        .id;
    let token = ulid::Ulid::new().to_string();
    let _ = w
        .runs
        .acquire_lease(&run, &token, RUN_TTL, w.clock.now())
        .expect("lease");
    let runner = w.runner();
    run_dies(&w);
    assert_eq!(w.poll(&runner).resumed_dead, vec![run.clone()]);
    assert_eq!(w.resumes()[0].1.agent_pool, None);
}

#[test]
fn a_place_whose_lease_ran_out_is_reaped_and_granted_to_the_next_waiter() {
    let w = world(1);
    w.occupy("agent", "ghost");
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    assert!(w.poll(&runner).started.is_empty());

    w.clock.advance(RUN_TTL + 1);
    let report = w.poll(&runner);
    assert_eq!(report.reaped_places, 1);
    assert_eq!(report.started, vec![w.run_of(a)]);
}

// ---------------------------------------------------------------------------
// A process outside any run
// ---------------------------------------------------------------------------

/// A process outside any run, as a script that wraps one command.
fn script() -> Holder {
    Holder::process("p1", "ui tests")
}

impl World {
    /// The process joins `pool`'s line ahead of every item, with a waiter lease of `secs`.
    fn process_waits(&self, pool: &str, secs: i64) {
        assert!(self
            .pools
            .join(
                &PoolKey::new(pool),
                &script(),
                -1000,
                Some(Duration::seconds(secs)),
                self.clock.now(),
            )
            .expect("join"));
    }

    /// The process takes its place in `pool` itself, as its wrapper's poll does.
    fn process_acquires(&self, pool: &str) -> Option<Place> {
        self.pools
            .acquire(
                &PoolKey::new(pool),
                &script(),
                -1000,
                Duration::seconds(RUN_TTL),
                self.clock.now(),
            )
            .expect("acquire")
    }
}

#[test]
fn a_process_first_in_line_is_left_alone_and_nobody_behind_it_is_granted() {
    // Two free places: the item behind the process still isn't granted.
    let w = world(2);
    w.process_waits("agent", 1000);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    for _ in 0..2 {
        assert!(w.poll(&runner).started.is_empty());
        let waiters = w.waiters("agent");
        assert_eq!(
            waiters[0],
            script(),
            "the process is neither granted nor dropped"
        );
        assert!(is_item(&waiters[1], a), "{waiters:?}");
        assert!(w.holders("agent").is_empty(), "the free places are left");
    }
    assert_eq!(waiter_priority(&w, "agent", Holder::is_process), -1000);

    let place = w.process_acquires("agent").expect("its turn has come");
    assert_eq!(place.holder, script());
    let report = w.poll(&runner);
    assert_eq!(report.started, vec![w.run_of(a)]);
    assert!(
        w.holders("agent").contains(&script()),
        "the runner doesn't end the process's place"
    );
}

#[test]
fn a_suspended_run_behind_a_process_is_resumed_once_the_process_is_done() {
    let w = world(1);
    let other = w.occupy("agent", "outside-run");
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    let engine = w.engine_takes(&run_a);
    w.suspend(&run_a, &engine, "agent", "review");
    w.process_waits("agent", 1000);

    assert!(w.pools.release(&other).expect("release").is_applied());
    w.poll(&runner);
    assert!(w.resumes().is_empty(), "the place is left for the process");
    let waiters = w.waiters("agent");
    assert_eq!(waiters[0], script());
    assert!(is_run(&waiters[1], &run_a), "{waiters:?}");

    let place = w.process_acquires("agent").expect("its turn has come");
    w.poll(&runner);
    assert!(w.resumes().is_empty(), "the process holds the place");
    assert!(w.pools.release(&place).expect("release").is_applied());
    let report = w.poll(&runner);
    assert_eq!(report.resumed, vec![run_a.clone()]);
    assert!(is_run(&w.holders("agent")[0], &run_a));
}

#[test]
fn a_process_waiter_whose_lease_ran_out_is_reaped_and_the_item_behind_it_granted() {
    let w = world(1);
    w.process_waits("agent", 5);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    assert!(w.poll(&runner).started.is_empty());

    w.clock.advance(6);
    let report = w.poll(&runner);
    assert_eq!(report.started, vec![w.run_of(a)]);
    assert!(
        !w.waiters("agent").contains(&script()),
        "its waiter row is gone"
    );
}

#[test]
fn a_process_place_whose_lease_ran_out_is_reaped_like_any_other() {
    let w = world(1);
    let place = w.process_acquires("agent").expect("the pool is empty");
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    assert!(w.poll(&runner).started.is_empty());

    w.clock.advance(RUN_TTL + 1);
    let report = w.poll(&runner);
    assert_eq!(report.reaped_places, 1);
    assert_eq!(report.started, vec![w.run_of(a)]);
    let renewed = w
        .pools
        .renew(&place, Duration::seconds(RUN_TTL), w.clock.now());
    assert!(
        renewed.expect("renew").is_stale(),
        "a reaped place renews as stale"
    );
    assert_eq!(w.holders("agent").len(), 1, "within capacity");
}

// ---------------------------------------------------------------------------
// Admission
// ---------------------------------------------------------------------------

#[test]
fn a_refused_admission_holds_the_agent_pool_while_the_merge_lane_goes_on() {
    let w = world(1);
    let until = w.clock.now() + Duration::seconds(60);
    w.host.admission.lock().unwrap().insert(
        PoolKey::new("agent"),
        Admission::Held {
            until: Some(until),
            reason: "usage limit".into(),
        },
    );
    let a = w.enqueue(&["run"]);
    let b = w.enqueue(&["finish"]);
    let runner = w.runner();

    let report = w.poll(&runner);
    assert_eq!(report.started, vec![w.run_of(b)], "merge:* goes on");
    assert_eq!(w.step_of(a), Some(PhaseStep::Waiting));
    let holds = runner.holds();
    assert_eq!(holds.len(), 1);
    assert_eq!(holds[0].pool, PoolKey::new("agent"));
    assert_eq!(holds[0].until, Some(until));

    // The host would admit now, but the hold lasts until its time.
    w.host.admission.lock().unwrap().clear();
    w.clock.advance(30);
    assert!(w.poll(&runner).started.is_empty());
    assert_eq!(
        w.queue.runner().unwrap().expect("record").holds.len(),
        1,
        "the hold is stored with the heartbeat"
    );

    w.clock.advance(31);
    let report = w.poll(&runner);
    assert_eq!(report.started, vec![w.run_of(a)]);
    assert!(runner.holds().is_empty());
}

#[test]
fn a_refused_admission_holds_resuming_a_suspended_run() {
    let w = world(1);
    let other = w.occupy("agent", "outside-run");
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    let engine = w.engine_takes(&run_a);
    w.suspend(&run_a, &engine, "agent", "review");
    assert!(w.pools.release(&other).expect("release").is_applied());

    w.host.admission.lock().unwrap().insert(
        PoolKey::new("agent"),
        Admission::Held {
            until: Some(w.clock.now() + Duration::seconds(60)),
            reason: "usage limit".into(),
        },
    );
    w.poll(&runner);
    assert!(w.resumes().is_empty());
    assert!(w.places("agent").is_empty(), "no place taken while held");

    w.host.admission.lock().unwrap().clear();
    w.clock.advance(61);
    w.poll(&runner);
    assert_eq!(w.resumes().len(), 1);
}

// ---------------------------------------------------------------------------
// Blockers, after, parking, retry and queue.empty
// ---------------------------------------------------------------------------

#[test]
fn blockers_and_after_holds_keep_items_out_of_line() {
    let w = world(2);
    let blocked = w.enqueue_item(
        NewItem::new(Value::Null, plan(&["run"])).depending_on(vec![ItemRef::external("pr", "1")]),
    );
    let first = w.enqueue(&["finish"]);
    let later = w.enqueue(&["run"]);
    let mut held = w.item(later);
    held.set_after(
        first,
        |id| Ok(w.queue.get(id)?.map(|i| AfterTarget::of(&i))),
        w.clock.now(),
    )
    .expect("set_after");
    w.update(&held);
    let runner = w.runner();

    let report = w.poll(&runner);
    assert_eq!(
        report.started,
        vec![w.run_of(first)],
        "only the free item starts"
    );
    assert_eq!(w.step_of(blocked), Some(PhaseStep::Waiting));
    assert_eq!(w.step_of(later), Some(PhaseStep::Waiting));
    assert!(w.waiters("agent").is_empty());

    // The blocker is done; the other item finishes, which releases the hold.
    w.host
        .blockers
        .lock()
        .unwrap()
        .insert("1".into(), BlockerStatus::Done);
    let run_first = w.run_of(first);
    w.engine_takes(&run_first);
    w.complete(&run_first);
    for _ in 0..3 {
        w.poll(&runner);
    }
    assert_eq!(w.step_of(blocked), Some(PhaseStep::Running));
    assert_eq!(w.step_of(later), Some(PhaseStep::Running));
    assert_eq!(w.item(later).after, None);
}

#[test]
fn an_after_hold_on_an_item_that_fails_parks_the_waiting_item() {
    let w = world(1);
    let other = w.enqueue(&["finish"]);
    let waiting = w.enqueue(&["run"]);
    let mut held = w.item(waiting);
    held.set_after(
        other,
        |id| Ok(w.queue.get(id)?.map(|i| AfterTarget::of(&i))),
        w.clock.now(),
    )
    .expect("set_after");
    w.update(&held);
    let runner = w.runner();

    w.poll(&runner);
    let run_other = w.run_of(other);
    w.engine_takes(&run_other);
    w.fail(&run_other);
    w.poll(&runner);
    assert!(w.item(other).is_parked());
    w.poll(&runner);
    let parked = w.item(waiting);
    assert!(matches!(
        parked.park.expect("parked").reason,
        ParkReason::AfterEnded { item, .. } if item == other
    ));
}

#[test]
fn an_after_hold_on_an_item_already_done_is_released_and_on_a_removed_one_ends() {
    let w = world(2);
    let finished = w.enqueue(&["finish"]);
    let removed = w.enqueue(&["finish"]);
    let [released, ended] = [finished, removed].map(|other| {
        let waiting = w.enqueue(&["run"]);
        let mut held = w.item(waiting);
        held.set_after(
            other,
            |id| Ok(w.queue.get(id)?.map(|i| AfterTarget::of(&i))),
            w.clock.now(),
        )
        .expect("set_after");
        w.update(&held);
        waiting
    });
    let mut done = w.item(finished);
    done.close_as_done(w.clock.now()).expect("close");
    w.update(&done);
    assert!(w.queue.remove(&removed).expect("remove"));
    let runner = w.runner();

    w.poll(&runner);
    w.poll(&runner);
    let item = w.item(released);
    assert_eq!((item.after, item.park), (None, None));
    assert_eq!(w.step_of(released), Some(PhaseStep::Running));
    assert!(matches!(
        w.item(ended).park.expect("parked").reason,
        ParkReason::AfterEnded { item, end: AfterEnd::OtherLeft, reason: None } if item == removed
    ));
}

impl World {
    /// Set `hold` on `id`, reading targets from the queue.
    fn hold(&self, id: ItemId, hold: AfterHold) -> Result<(), QueueError> {
        let mut item = self.item(id);
        item.set_after_hold(
            hold,
            |id| Ok(self.queue.get(id)?.map(|i| AfterTarget::of(&i))),
            self.clock.now(),
        )?;
        self.update(&item);
        Ok(())
    }

    /// A person retries the parked `id` with `option` and `hold`.
    fn retry_held(
        &self,
        id: ItemId,
        option: RetryOption,
        hold: AfterHold,
    ) -> Result<(), QueueError> {
        let mut item = self.item(id);
        item.retry_after_hold(
            option,
            hold,
            |id| Ok(self.queue.get(id)?.map(|i| AfterTarget::of(&i))),
            self.clock.now(),
        )?;
        self.update(&item);
        Ok(())
    }

    /// What `id` waits for, with its `after` status read from the queue.
    fn after_wait(&self, id: ItemId) -> Option<Wait> {
        let item = self.item(id);
        let after = item.after.as_ref().map(|after| {
            let other = self.queue.get(&after.item).expect("get");
            after_status(after, other.as_ref(), self.clock.now())
        });
        let facts = WaitFacts {
            after,
            ..WaitFacts::default()
        };
        wait_for(&item, &facts, self.clock.now())
    }

    fn phase_of(&self, id: ItemId) -> Option<PhaseName> {
        self.item(id).current_phase().cloned()
    }

    fn polls(&self, runner: &Runner<Value, FakeHost>, n: usize) {
        for _ in 0..n {
            self.poll(runner);
        }
    }
}

#[test]
fn an_after_hold_on_the_last_phase_lets_the_earlier_ones_run_and_holds_the_last() {
    let w = world(2);
    let other = w.enqueue(&["check"]);
    let held = w.enqueue(&["run", "finish"]);
    w.hold(held, AfterHold::on(other).at_phase("finish"))
        .expect("set_after_hold");
    let runner = w.runner();

    w.poll(&runner);
    assert_eq!(w.phase_of(held), Some("run".into()));
    assert_eq!(
        w.step_of(held),
        Some(PhaseStep::Running),
        "its run phase starts"
    );
    assert_eq!(w.after_wait(held), None);
    let run_other = w.run_of(other);
    w.engine_takes(&run_other);
    let run_held = w.run_of(held);
    w.engine_takes(&run_held);
    w.complete(&run_held);
    w.polls(&runner, 3);
    assert_eq!(w.phase_of(held), Some("finish".into()));
    assert_eq!(
        w.step_of(held),
        Some(PhaseStep::Waiting),
        "its last phase waits"
    );
    assert_eq!(
        w.after_wait(held),
        Some(Wait::After {
            item: other,
            phase: Some("finish".into())
        })
    );
    assert!(
        w.waiters("merge:main").is_empty(),
        "it doesn't wait for a place"
    );

    w.complete(&run_other);
    w.polls(&runner, 4);
    assert!(w.item(other).is_done());
    assert_eq!(w.item(held).after, None, "released");
    assert_eq!(w.phase_of(held), Some("finish".into()));
    assert_eq!(w.step_of(held), Some(PhaseStep::Running));
}

#[test]
fn a_hold_on_a_phase_whose_target_leaves_or_is_parked_parks_the_item_at_that_phase() {
    let failed = ParkReason::Failed {
        phase: None,
        run_id: None,
        error: "boom".into(),
    };
    let held_by_person = ParkReason::Held { note: "n".into() };
    for (park, end) in [
        (None, AfterEnd::OtherLeft),
        (Some(failed), AfterEnd::OtherFailed),
        (Some(held_by_person), AfterEnd::OtherNeedsPerson),
    ] {
        let w = world(2);
        let other = w.enqueue(&["check"]);
        let held = w.enqueue(&["run", "finish"]);
        w.hold(held, AfterHold::on(other).at_phase("finish"))
            .expect("set_after_hold");
        match park.clone() {
            None => assert!(w.queue.remove(&other).expect("remove")),
            Some(reason) => {
                let mut parked = w.item(other);
                parked.park(reason, w.clock.now()).expect("park");
                w.update(&parked);
            }
        }
        let runner = w.runner();

        w.poll(&runner);
        assert_eq!(w.phase_of(held), Some("run".into()), "{end:?}");
        assert_eq!(
            w.step_of(held),
            Some(PhaseStep::Running),
            "{end:?}: the earlier phase still runs"
        );
        assert!(!w.item(held).is_parked(), "{end:?}");
        let run = w.run_of(held);
        w.engine_takes(&run);
        w.complete(&run);
        w.polls(&runner, 3);

        let item = w.item(held);
        assert_eq!(item.current_phase(), Some(&"finish".into()), "{end:?}");
        assert_eq!(w.step_of(held), Some(PhaseStep::Waiting), "{end:?}");
        assert_eq!(item.after, None, "{end:?}");
        assert_eq!(
            item.park.expect("parked at the held phase").reason,
            ParkReason::AfterEnded {
                item: other,
                end,
                reason: park.map(Box::new),
            },
        );
    }
}

#[test]
fn a_done_target_is_accepted_with_the_option_and_released_at_the_next_poll() {
    let w = world(2);
    let other = w.enqueue(&["check"]);
    let mut done = w.item(other);
    done.close_as_done(w.clock.now()).expect("close");
    w.update(&done);
    let held = w.enqueue(&["run"]);

    assert!(matches!(
        w.hold(held, AfterHold::on(other)),
        Err(QueueError::InvalidAfter(_))
    ));
    assert_eq!(w.item(held).after, None, "refused without the option");
    w.hold(held, AfterHold::on(other).accepting_done())
        .expect("set_after_hold");
    assert!(w.item(held).after.is_some());
    let runner = w.runner();
    w.clear_events();

    w.poll(&runner);
    assert_eq!(w.item(held).after, None, "released at the next poll");
    assert!(
        !w.events().iter().any(|e| e.starts_with("queue.item_")),
        "a plain hold's release has no item event: {:?}",
        w.events()
    );
    w.poll(&runner);
    assert_eq!(w.step_of(held), Some(PhaseStep::Running));
}

#[test]
fn a_parked_item_retried_after_a_done_target_is_released_with_the_retry_event() {
    let w = world(2);
    let other = w.enqueue(&["check"]);
    let mut done = w.item(other);
    done.close_as_done(w.clock.now()).expect("close");
    w.update(&done);
    let held = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let run = w.run_of(held);
    w.engine_takes(&run);
    w.fail(&run);
    w.poll(&runner);
    assert!(w.item(held).is_parked());

    let again = RetryOption::RunPhaseAgain;
    assert!(matches!(
        w.retry_held(held, again.clone(), AfterHold::on(other)),
        Err(QueueError::InvalidAfter(_))
    ));
    assert!(w.item(held).is_parked(), "refused without the option");
    w.retry_held(held, again.clone(), AfterHold::on(other).accepting_done())
        .expect("retry_after_hold");
    assert!(!w.item(held).is_parked());
    w.clear_events();

    w.poll(&runner);
    assert_eq!(w.item(held).after, None, "released at the next poll");
    let retried: Vec<_> = w
        .host
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|e| matches!(e, QueueEvent::ItemRetried { .. }))
        .cloned()
        .collect();
    assert_eq!(
        retried,
        vec![QueueEvent::ItemRetried {
            item: held,
            option: again
        }],
        "the host sees the retry's event at release"
    );
    w.poll(&runner);
    assert_eq!(w.step_of(held), Some(PhaseStep::Running));
    assert_ne!(w.run_of(held), run, "the phase runs again");
}

#[test]
fn a_failed_run_parks_its_item_and_a_retry_puts_it_back_in_line() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let first_run = w.run_of(a);
    w.engine_takes(&first_run);
    w.fail(&first_run);
    w.poll(&runner);
    let item = w.item(a);
    assert!(matches!(
        item.park.as_ref().expect("parked").reason,
        ParkReason::AttemptsExhausted { .. }
    ));
    assert!(w.events().contains(&"queue.item_parked"));
    assert!(w.places("agent").is_empty());

    let mut retried = item;
    retried
        .retry(RetryOption::RunPhaseAgain, w.clock.now())
        .expect("retry");
    w.update(&retried);
    let report = w.poll(&runner);
    assert_eq!(report.started.len(), 1);
    assert_ne!(report.started[0], first_run, "a new run");
}

#[test]
fn a_failed_run_below_the_attempt_cap_runs_the_phase_again() {
    let w = world(1);
    let a = w.enqueue_item(NewItem::new(Value::Null, plan(&["run"])).with_max_attempts(2));
    let runner = w.runner();
    w.poll(&runner);
    let first_run = w.run_of(a);
    w.engine_takes(&first_run);
    w.fail(&first_run);
    w.poll(&runner);
    assert!(!w.item(a).is_parked());
    assert_eq!(w.step_of(a), Some(PhaseStep::Waiting));
    assert_eq!(w.item(a).attempts.len(), 1);
    let report = w.poll(&runner);
    assert_eq!(report.started.len(), 1);
    assert_ne!(report.started[0], first_run);
}

#[test]
fn a_retry_that_resumes_the_run_resumes_it_with_the_items_place() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    w.engine_takes(&run_a);
    w.fail(&run_a);
    w.poll(&runner);
    let mut retried = w.item(a);
    retried
        .retry(
            RetryOption::ResumeFrom {
                run_id: run_a.clone(),
                step: None,
            },
            w.clock.now(),
        )
        .expect("retry");
    w.update(&retried);

    let report = w.poll(&runner);
    assert_eq!(report.started, vec![run_a.clone()]);
    let resumes = w.resumes();
    assert_eq!(resumes.len(), 1);
    assert_eq!(resumes[0].0, run_a);
    assert_eq!(resumes[0].1.reason, ResumeReason::Retried { step: None });
    assert!(resumes[0].1.start_place.is_some());
    // Still failed until its new engine reopens it: not a second failure.
    w.poll(&runner);
    assert!(!w.item(a).is_parked());
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));
}

#[test]
fn a_stopped_run_parks_its_item_for_a_person() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    w.engine_takes(&run_a);
    w.end_run(&run_a, WorkflowRunStatus::Stopped, Some("not ready"));
    w.poll(&runner);
    let item = w.item(a);
    match &item.park.as_ref().expect("parked").reason {
        ParkReason::NeedsPerson { kind, message, .. } => {
            assert_eq!(kind, "stopped");
            assert_eq!(message, "not ready");
        }
        other => panic!("parked for {other:?}"),
    }
    assert!(item.attempts.is_empty(), "a stop is not an attempt");
    assert!(item.claim.is_none(), "the claim is given back");
    assert!(w.places("merge:main").is_empty());
}

#[test]
fn queue_empty_fires_once_when_everything_is_done_or_parked() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["finish"]);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    w.engine_takes(&run_a);
    w.fail(&run_a);
    w.poll(&runner);
    w.poll(&runner);
    let run_b = w.run_of(b);
    w.engine_takes(&run_b);
    w.complete(&run_b);
    let empties = |w: &World| w.events().iter().filter(|e| **e == "queue.empty").count();
    assert_eq!(empties(&w), 0);
    w.poll(&runner);
    assert!(w.item(a).is_parked() && w.item(b).is_done());
    assert_eq!(empties(&w), 1);
    w.poll(&runner);
    assert_eq!(empties(&w), 1, "once");
}

// ---------------------------------------------------------------------------
// One runner per database, and stop
// ---------------------------------------------------------------------------

#[test]
fn a_second_runner_is_refused_and_stop_leaves_runs_going() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let first = w.runner();
    match Runner::<Value, FakeHost>::start(
        w.stores(),
        Arc::clone(&w.host),
        RunnerInfo::new("another host"),
        config(),
        w.clock.now(),
    ) {
        Err(QueueError::RunnerHeld { runner }) => {
            assert_eq!(runner.runner_id, first.info().id);
            assert_eq!(runner.label, "test host");
        }
        other => panic!("expected RunnerHeld, got {:?}", other.map(|_| ())),
    }

    w.poll(&first);
    let run_a = w.run_of(a);
    w.engine_takes(&run_a);
    first.stop_handle().stop();
    first.run().expect("run ends at the next poll");
    assert_eq!(w.status(&run_a), WorkflowRunStatus::Running);
    assert!(
        is_run(&w.holders("agent")[0], &run_a),
        "the run keeps its place"
    );
    assert!(w.events().contains(&"queue.runner_stopped"));

    // Another runner may start now, and a stop asked for from elsewhere ends it.
    let second = w.runner();
    assert!(w.queue.request_stop(w.clock.now()).expect("request_stop"));
    assert!(w.poll(&second).stop);
    second.shutdown(w.clock.now()).expect("shutdown");
    assert!(!w
        .queue
        .runner()
        .unwrap()
        .expect("record")
        .is_live(w.clock.now()));
    assert_eq!(w.status(&run_a), WorkflowRunStatus::Running);
}

// ---------------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------------

#[test]
fn events_come_in_the_order_things_happen() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    assert_eq!(
        w.events(),
        vec![
            "queue.runner_started",
            "pool.waiting",
            "queue.claim_started",
            "pool.granted",
            "queue.phase_started",
        ]
    );
    let run_a = w.run_of(a);
    w.engine_takes(&run_a);
    w.complete(&run_a);
    w.clear_events();
    w.poll(&runner);
    assert_eq!(
        w.events(),
        vec![
            "queue.phase_done",
            "queue.item_done",
            "queue.claim_ended",
            "queue.empty",
        ]
    );
}

// ---------------------------------------------------------------------------
// Starting a run again
// ---------------------------------------------------------------------------

#[test]
fn a_run_still_pending_after_the_start_grace_is_started_again() {
    for fresh_runner in [false, true] {
        let w = world(1);
        let a = w.enqueue_tries(&["run"], 2);
        let mut runner = w.runner();
        w.poll(&runner);
        let run_a = w.run_of(a);
        let first = w.start_of(&run_a);
        if fresh_runner {
            // A new runner has only the run's `started_at` to go by.
            runner.shutdown(w.clock.now()).expect("shutdown");
            runner = w.runner();
        }

        w.clock.advance(5);
        w.poll(&runner);
        assert_eq!(w.start_count(), 1, "within the grace");

        w.clock.advance(6);
        w.poll(&runner);
        assert_eq!(w.start_count(), 2);
        let again = w.start_of(&run_a);
        assert_eq!(again.start_place, first.start_place);
        assert_eq!(again.agent_pool, Some(PoolKey::new("agent")));
    }
}

#[test]
fn a_run_still_pending_is_started_again_in_its_items_pool() {
    let key = PoolKey::new("agent:a");
    let w = world(1);
    let a = w.enqueue_tries(&["run"], 2);
    w.choose_pool(a, "run", "agent:a");
    let runner = w.runner();
    w.poll(&runner);
    let run = w.run_of(a);
    assert_eq!(w.start_count(), 1);

    // The place is already held, so a changed answer doesn't move the run.
    w.choose_pool(a, "run", "agent:b");
    w.clock.advance(11);
    w.poll(&runner);
    assert_eq!(w.start_count(), 2);
    let again = w.start_of(&run);
    assert_eq!(again.start_place.expect("a start place").pool, key);
    assert_eq!(again.agent_pool, Some(key));
}

#[test]
fn a_pending_run_an_engine_holds_is_not_started_again() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let _ = w
        .runs
        .acquire_lease(&w.run_of(a), "engine", RUN_TTL, w.clock.now())
        .expect("lease");
    w.clock.advance(11);
    w.poll(&runner);
    assert_eq!(w.start_count(), 1);
}

#[test]
fn a_restart_that_fails_still_renews_the_claim_and_place() {
    let w = world(1);
    let a = w.enqueue_tries(&["finish"], 2);
    let runner = w.runner();
    w.poll(&runner);
    w.fail_transiently("prepare", a);
    // Past the claim's lease and the place's.
    for _ in 0..11 {
        w.clock.advance(61);
        let report = w.poll(&runner);
        assert_eq!((report.reaped_claims, report.reaped_places), (0, 0));
    }
    assert!(w.item(a).claim.expect("claimed").lease_until > w.clock.now());
    assert!(is_item(&w.holders("merge:main")[0], a));
}

// ---------------------------------------------------------------------------
// Runs out of line
// ---------------------------------------------------------------------------

#[test]
fn a_run_whose_granted_place_ran_out_is_put_back_in_line() {
    let w = world(1);
    let runner = w.runner();
    let (run, other) = w.suspended_item(&runner);
    assert!(w.pools.release(&other).expect("release").is_applied());
    w.poll(&runner);
    assert_eq!(w.resumes().len(), 1);

    // No engine shows up: the place runs out.
    w.clock.advance(61);
    w.poll(&runner);
    w.clock.advance(61);
    let report = w.poll(&runner);
    assert_eq!(report.reaped_places, 1);
    assert_eq!(report.resumed, vec![run.clone()]);
    assert_eq!(w.resumes().len(), 2);
    assert!(is_run(&w.holders("agent")[0], &run));
}

#[test]
fn a_suspended_run_with_no_place_or_waiter_row_is_put_back_in_line() {
    let w = world(1);
    let runner = w.runner();
    let (run, _other) = w.suspended_item(&runner);
    // As after a rejoin that failed.
    assert!(w
        .pools
        .cancel_wait(&PoolKey::new("agent"), &Holder::run(&run, "review"))
        .expect("cancel_wait"));
    w.poll(&runner);
    assert!(is_run(&w.waiters("agent")[0], &run));
}

// ---------------------------------------------------------------------------
// Gates, claims and blockers
// ---------------------------------------------------------------------------

#[test]
fn a_gate_moves_the_item_to_gated_and_back() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    w.poll(&runner);
    let run = w.run_of(a);
    let engine = w.engine_takes(&run);
    let gate = GateWait {
        run_id: run.clone(),
        step_id: None,
        gate_name: "approve".into(),
        kind: GateKind::HumanApproval,
        prompt: None,
        options: vec![],
        approvals_needed: None,
        since: w.clock.now().to_rfc3339(),
    };
    assert!(w
        .runs
        .set_run_waiting(
            &run,
            &engine.token,
            engine.generation,
            &WaitingOn::Person(gate)
        )
        .expect("set_run_waiting"));
    w.poll(&runner);
    assert!(matches!(w.step_of(a), Some(PhaseStep::Gated { .. })));
    assert!(w.item(a).claim.is_some());

    let _ = w
        .runs
        .update_run_status_fenced(
            &run,
            &engine.token,
            engine.generation,
            WorkflowRunStatus::Running,
            None,
            None,
            w.clock.now(),
        )
        .expect("running");
    w.poll(&runner);
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));
}

#[test]
fn an_item_another_claimant_holds_waits_for_its_claim_to_end() {
    let w = world(1);
    let a = w.enqueue_item(NewItem::new(Value::Null, plan(&["run"])).with_max_attempts(2));
    let _ = w
        .queue
        .claim(
            &a,
            &Claimant::agent("other"),
            Duration::seconds(60),
            w.clock.now(),
        )
        .expect("claim");
    let runner = w.runner();
    assert!(w.poll(&runner).started.is_empty());
    assert!(w.waiters("agent").is_empty());

    w.clock.advance(61);
    assert_eq!(w.poll(&runner).started.len(), 1);
}

#[test]
fn an_item_blocked_on_another_item_starts_once_that_one_is_done() {
    let w = world(2);
    let first = w.enqueue(&["finish"]);
    let second = w.enqueue_item(
        NewItem::new(Value::Null, plan(&["run"])).depending_on(vec![ItemRef::Item(first)]),
    );
    let runner = w.runner();
    assert_eq!(w.poll(&runner).started, vec![w.run_of(first)]);
    let run = w.run_of(first);
    w.engine_takes(&run);
    w.complete(&run);
    w.poll(&runner);
    w.poll(&runner);
    assert_eq!(w.step_of(second), Some(PhaseStep::Running));
}

// ---------------------------------------------------------------------------
// Admission of dead runs and runs outside the queue
// ---------------------------------------------------------------------------

#[test]
fn a_refused_admission_holds_resuming_a_dead_run() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let run = w.run_of(a);
    w.engine_takes(&run);
    run_dies(&w);
    w.refuse_admission("agent", 100);

    assert!(w.poll(&runner).resumed_dead.is_empty());
    assert!(w.resumes().is_empty());
    assert_eq!(w.queue.run_resumes(&run).unwrap(), 0);
    assert_eq!(w.status(&run), WorkflowRunStatus::NeedsResume);

    w.host.admission.lock().unwrap().clear();
    w.clock.advance(101);
    assert_eq!(w.poll(&runner).resumed_dead, vec![run]);
    assert_eq!(w.resumes().len(), 1);
}

#[test]
fn a_run_outside_the_queue_is_admitted_in_an_extra_agent_pool() {
    let w = world(1);
    let runner = w.runner_with(RunnerConfig {
        extra_agent_pools: vec![PoolKey::new("merge:x")],
        ..config()
    });
    let other = w.occupy("merge:x", "outside-run");
    let run = w.manual_run();
    let engine = w.engine_takes(&run);
    w.suspend(&run, &engine, "merge:x", "review");
    assert!(w.pools.release(&other).expect("release").is_applied());
    w.refuse_admission("merge:x", 30);

    w.poll(&runner);
    assert!(w.resumes().is_empty());
    assert!(w.places("merge:x").is_empty());
    assert_eq!(runner.holds()[0].pool, PoolKey::new("merge:x"));

    w.host.admission.lock().unwrap().clear();
    w.clock.advance(31);
    assert_eq!(w.poll(&runner).resumed, vec![run]);
    assert_eq!(w.resumes()[0].1.agent_pool, None);
}

// ---------------------------------------------------------------------------
// Host failures
// ---------------------------------------------------------------------------

#[test]
fn a_start_that_fails_before_the_run_is_recorded_is_a_failed_attempt() {
    for method in ["prepare", "create_run"] {
        let w = world(1);
        let a = w.enqueue_item(NewItem::new(Value::Null, plan(&["run"])).with_max_attempts(2));
        let runner = w.runner();
        w.fail_host(method);
        assert!(w.poll(&runner).started.is_empty(), "{method}");
        assert!(w.places("agent").is_empty(), "{method}");
        assert_eq!(w.item(a).attempts.len(), 1, "{method}");
        assert_eq!(w.item(a).claim, None, "{method}");
        assert_eq!(w.step_of(a), Some(PhaseStep::Waiting), "{method}");
    }
}

#[test]
fn a_failed_start_keeps_the_recorded_run_for_a_restart() {
    let w = world(1);
    let a = w.enqueue_tries(&["run"], 2);
    let runner = w.runner();
    w.fail_host("start_run");
    let report = w.poll(&runner);
    let run = w.run_of(a);
    assert_eq!(report.started, vec![run.clone()]);
    assert_eq!(w.places("agent").len(), 1);

    w.heal_host();
    w.clock.advance(11);
    w.poll(&runner);
    assert_eq!(w.run_of(a), run);
    assert!(w.start_of(&run).start_place.is_some());
    assert!(w.item(a).attempts.is_empty());
}

#[test]
fn a_failed_resume_of_a_granted_run_puts_it_back_in_line() {
    let w = world(1);
    let runner = w.runner();
    let (run, other) = w.suspended_item(&runner);
    assert!(w.pools.release(&other).expect("release").is_applied());
    w.fail_host("resume_run");
    assert!(w.poll(&runner).resumed.is_empty());
    assert!(w.places("agent").is_empty());
    assert!(is_run(&w.waiters("agent")[0], &run));

    w.heal_host();
    assert_eq!(w.poll(&runner).resumed, vec![run]);
}

#[test]
fn a_failed_resume_of_a_retried_run_fails_the_attempt_with_the_hosts_error() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let run = w.run_of(a);
    w.engine_takes(&run);
    w.fail(&run);
    w.poll(&runner);
    let mut retried = w.item(a);
    retried
        .retry(
            RetryOption::ResumeFrom {
                run_id: run,
                step: None,
            },
            w.clock.now(),
        )
        .expect("retry");
    w.update(&retried);
    w.fail_host("resume_run");

    assert!(w.poll(&runner).started.is_empty());
    assert!(w.places("agent").is_empty());
    let park = w.item(a).park.expect("parked");
    assert!(format!("{:?}", park.reason).contains("resume_run refused"));
    assert!(w.start_errors().is_empty(), "a resume isn't a start");
}

#[test]
fn giving_up_after_failed_resumes_says_why_and_frees_the_merge_lane() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner_with(RunnerConfig {
        max_resumes: 1,
        ..config()
    });
    w.poll(&runner);
    let run = w.run_of(a);
    w.engine_takes(&run);
    run_dies(&w);
    w.fail_host("resume_run");
    assert!(w.poll(&runner).resumed_dead.is_empty());

    w.clock.advance(11);
    assert_eq!(w.poll(&runner).failed_dead, vec![run]);
    assert!(w.places("merge:main").is_empty());
    match w.item(a).park.expect("parked").reason {
        ParkReason::RunDied { last_error, .. } => {
            assert!(last_error.expect("error").contains("resume_run refused"));
        }
        other => panic!("parked for {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// A park that doesn't apply, redundant writes and a lease taken over
// ---------------------------------------------------------------------------

/// The world's queue, whose `update` is stale while `stale` is set and whose remembered
/// results can't be read while `unreadable` is, counting the calls of `list`.
struct StaleQueue {
    inner: Arc<InMemoryQueueStore>,
    stale: AtomicBool,
    unreadable: AtomicBool,
    lists: AtomicUsize,
    /// Whether `renew_claim` fails.
    renew_fails: AtomicBool,
    /// Whether `renew_claim` fails with an error that is not the store's.
    renew_rejects: AtomicBool,
}

impl QueueStore for StaleQueue {
    fn enqueue(
        &self,
        item: NewItem<Value>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<StoredItem, QueueError> {
        self.inner.enqueue(item, now)
    }
    fn enqueue_at(
        &self,
        items: Vec<NewItem<Value>>,
        place: Placement,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        self.inner.enqueue_at(items, place, now)
    }
    fn reposition(
        &self,
        items: &[ItemId],
        place: Placement,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        self.inner.reposition(items, place, now)
    }
    fn get(&self, id: &ItemId) -> Result<Option<StoredItem>, QueueError> {
        self.inner.get(id)
    }
    fn list(&self) -> Result<Vec<StoredItem>, QueueError> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        self.inner.list()
    }
    fn list_open(&self) -> Result<Vec<StoredItem>, QueueError> {
        self.inner.list_open()
    }
    fn update(
        &self,
        item: &StoredItem,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<StoredItem>, QueueError> {
        match self.stale.load(Ordering::SeqCst) {
            true => Ok(Fenced::Stale),
            false => self.inner.update(item, now),
        }
    }
    fn remove(&self, id: &ItemId) -> Result<bool, QueueError> {
        self.inner.remove(id)
    }
    fn remove_unchanged(
        &self,
        items: &[ItemRevision],
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<RemoveOutcome, QueueError> {
        self.inner.remove_unchanged(items, now)
    }
    fn claim(
        &self,
        id: &ItemId,
        claimant: &Claimant,
        lease: Duration,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Claimed, QueueError> {
        self.inner.claim(id, claimant, lease, now)
    }
    fn renew_claim(
        &self,
        claim: &Claim,
        lease: Duration,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        if self.renew_rejects.load(Ordering::SeqCst) {
            return Err(QueueError::InvalidLease("renew rejected".into()));
        }
        match self.renew_fails.load(Ordering::SeqCst) {
            true => Err(QueueError::backend("renew refused")),
            false => self.inner.renew_claim(claim, lease, now),
        }
    }
    fn attach_run(
        &self,
        claim: &Claim,
        run_id: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        self.inner.attach_run(claim, run_id, now)
    }
    fn end_claim(
        &self,
        claim: &Claim,
        end: ClaimEnd,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<ClaimEnded>, QueueError> {
        self.inner.end_claim(claim, end, now)
    }
    fn reap_expired_claims(
        &self,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<ClaimEnded>, QueueError> {
        self.inner.reap_expired_claims(now)
    }
    fn remembered(
        &self,
        subject: &str,
        phase: &PhaseName,
    ) -> Result<Option<RememberedResult>, QueueError> {
        match self.unreadable.load(Ordering::SeqCst) {
            true => Err(QueueError::backend("unreadable result")),
            false => self.inner.remembered(subject, phase),
        }
    }
    fn remember(&self, result: &RememberedResult) -> Result<(), QueueError> {
        self.inner.remember(result)
    }
    fn forget(&self, subject: &str) -> Result<usize, QueueError> {
        self.inner.forget(subject)
    }
}

/// `StaleQueue` doesn't override `remembered_many`, so this is the trait's default.
#[test]
fn the_default_remembered_many_puts_each_error_in_its_subjects_entry() {
    let w = world(1);
    let queue = StaleQueue {
        inner: Arc::clone(&w.queue),
        stale: AtomicBool::new(false),
        unreadable: AtomicBool::new(false),
        lists: AtomicUsize::new(0),
        renew_fails: AtomicBool::new(false),
        renew_rejects: AtomicBool::new(false),
    };
    w.remember("check", "v1", park_outcome());
    let check = PhaseName::from("check");
    let asked = [TICKET, "missing", TICKET];

    let mut results = queue.remembered_many(&asked, &check).expect("read");
    assert_eq!(results.len(), 1, "{results:?}");
    let result = results.remove(TICKET).expect("an entry").expect("readable");
    assert_eq!(Some(result), w.stored_result());

    queue.unreadable.store(true, Ordering::SeqCst);
    let results = queue.remembered_many(&asked, &check).expect("read");
    assert_eq!(results.len(), 2, "one per distinct subject: {results:?}");
    for subject in [TICKET, "missing"] {
        let entry = &results[subject];
        assert!(
            matches!(entry, Err(QueueError::Backend { .. })),
            "{entry:?}"
        );
    }
    assert!(queue.remembered_many(&[], &check).expect("read").is_empty());
}

#[test]
fn a_park_that_does_not_apply_is_tried_again_before_the_run_is_failed() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let queue = Arc::new(StaleQueue {
        inner: Arc::clone(&w.queue),
        stale: AtomicBool::new(false),
        unreadable: AtomicBool::new(false),
        lists: AtomicUsize::new(0),
        renew_fails: AtomicBool::new(false),
        renew_rejects: AtomicBool::new(false),
    });
    let runner = Runner::start(
        RunnerStores {
            queue: Arc::clone(&queue) as Arc<dyn QueueStore>,
            ..w.stores()
        },
        Arc::clone(&w.host),
        RunnerInfo::new("test host"),
        RunnerConfig {
            max_resumes: 0,
            ..config()
        },
        w.clock.now(),
    )
    .expect("start");
    w.poll(&runner);
    let run = w.run_of(a);
    w.engine_takes(&run);
    run_dies(&w);

    queue.stale.store(true, Ordering::SeqCst);
    assert!(w.poll(&runner).failed_dead.is_empty());
    assert_eq!(w.status(&run), WorkflowRunStatus::NeedsResume);

    queue.stale.store(false, Ordering::SeqCst);
    assert_eq!(w.poll(&runner).failed_dead, vec![run.clone()]);
    assert_eq!(w.status(&run), WorkflowRunStatus::Failed);
    assert!(w.item(a).is_parked());
}

#[test]
fn polls_and_queue_busy_read_only_the_open_items() {
    let w = world(1);
    let a = w.enqueue(&["run", "finish"]);
    let queue = Arc::new(StaleQueue {
        inner: Arc::clone(&w.queue),
        stale: AtomicBool::new(false),
        unreadable: AtomicBool::new(false),
        lists: AtomicUsize::new(0),
        renew_fails: AtomicBool::new(false),
        renew_rejects: AtomicBool::new(false),
    });
    let runner = Runner::start(
        RunnerStores {
            queue: Arc::clone(&queue) as Arc<dyn QueueStore>,
            ..w.stores()
        },
        Arc::clone(&w.host),
        RunnerInfo::new("test host"),
        config(),
        w.clock.now(),
    )
    .expect("start");

    let busy = || runkon_queue::queue_busy(queue.as_ref(), w.runs.as_ref(), w.clock.now());

    // A start, a dead run's resume, a move to the next phase, then the end of the item.
    w.poll(&runner);
    let run = w.run_of(a);
    w.engine_takes(&run);
    assert!(busy().unwrap());
    run_dies(&w);
    assert_eq!(w.poll(&runner).resumed_dead, vec![run.clone()]);
    w.complete(&run);
    w.poll(&runner);
    w.poll(&runner);
    let finish = w.run_of(a);
    assert_ne!(finish, run);
    w.engine_takes(&finish);
    w.complete(&finish);
    w.poll(&runner);
    w.poll(&runner);
    assert!(w.item(a).is_done());
    assert!(w.events().contains(&"queue.empty"));
    assert!(!busy().unwrap());

    assert_eq!(queue.lists.load(Ordering::SeqCst), 0);
}

/// What a [`HookedPools`] does before each call, given the method's name; an error fails
/// the call.
trait PoolHook: Send + Sync {
    fn before(&self, method: &'static str) -> Result<(), PoolError>;
}

/// The world's pools, with a hook before each call.
struct HookedPools<H> {
    inner: Arc<InMemoryPoolStore>,
    hook: H,
}

impl<H: PoolHook> PoolStore for HookedPools<H> {
    fn acquire(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        lease: Duration,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<Place>, PoolError> {
        self.hook.before("acquire")?;
        self.inner.acquire(pool, holder, priority, lease, now)
    }
    fn reacquire(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        lease: Duration,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<Place>, PoolError> {
        self.hook.before("reacquire")?;
        self.inner.reacquire(pool, holder, priority, lease, now)
    }
    fn reinstate(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        lease: Duration,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Place, PoolError> {
        self.hook.before("reinstate")?;
        self.inner.reinstate(pool, holder, lease, now)
    }
    fn renew(
        &self,
        place: &Place,
        lease: Duration,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<Place>, PoolError> {
        self.hook.before("renew")?;
        self.inner.renew(place, lease, now)
    }
    fn release(&self, place: &Place) -> Result<Fenced<()>, PoolError> {
        self.hook.before("release")?;
        self.inner.release(place)
    }
    fn join(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        lease: Option<Duration>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, PoolError> {
        self.hook.before("join")?;
        self.inner.join(pool, holder, priority, lease, now)
    }
    fn renew_wait(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        lease: Duration,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, PoolError> {
        self.hook.before("renew_wait")?;
        self.inner.renew_wait(pool, holder, lease, now)
    }
    fn transfer(
        &self,
        place: &Place,
        to: &Holder,
        lease: Duration,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<Place>, PoolError> {
        self.hook.before("transfer")?;
        self.inner.transfer(place, to, lease, now)
    }
    fn cancel_wait(&self, pool: &PoolKey, holder: &Holder) -> Result<bool, PoolError> {
        self.hook.before("cancel_wait")?;
        self.inner.cancel_wait(pool, holder)
    }
    fn set_priority(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, PoolError> {
        self.hook.before("set_priority")?;
        self.inner.set_priority(pool, holder, priority, now)
    }
    fn grantable(
        &self,
        pool: &PoolKey,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<Holder>, PoolError> {
        self.hook.before("grantable")?;
        self.inner.grantable(pool, now)
    }
    fn reap_expired(&self, now: chrono::DateTime<chrono::Utc>) -> Result<Vec<Place>, PoolError> {
        self.hook.before("reap_expired")?;
        self.inner.reap_expired(now)
    }
    fn status(&self, now: chrono::DateTime<chrono::Utc>) -> Result<Vec<PoolStatus>, PoolError> {
        self.hook.before("status")?;
        self.inner.status(now)
    }
    fn sizes(&self, now: chrono::DateTime<chrono::Utc>) -> Result<Vec<PoolSize>, PoolError> {
        self.hook.before("sizes")?;
        self.inner.sizes(now)
    }
    fn set_capacity(
        &self,
        key: &PoolKey,
        capacity: u32,
        until: Option<chrono::DateTime<chrono::Utc>>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), PoolError> {
        self.hook.before("set_capacity")?;
        self.inner.set_capacity(key, capacity, until, now)
    }
    fn reset_capacity(
        &self,
        key: &PoolKey,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, PoolError> {
        self.hook.before("reset_capacity")?;
        self.inner.reset_capacity(key, now)
    }
}

/// Counts the calls that write the line, and fails the calls it is told to.
#[derive(Default)]
struct LineCounter {
    line_writes: AtomicUsize,
    /// The `set_priority` calls alone, also counted in `line_writes`.
    set_priorities: AtomicUsize,
    /// Whether `status` fails.
    unreadable: AtomicBool,
    /// Whether `reinstate` fails.
    reinstate_fails: AtomicBool,
}

impl PoolHook for LineCounter {
    fn before(&self, method: &'static str) -> Result<(), PoolError> {
        let refused = match method {
            "join" | "cancel_wait" | "set_priority" => {
                self.line_writes.fetch_add(1, Ordering::SeqCst);
                if method == "set_priority" {
                    self.set_priorities.fetch_add(1, Ordering::SeqCst);
                }
                false
            }
            "status" => self.unreadable.load(Ordering::SeqCst),
            "reinstate" => self.reinstate_fails.load(Ordering::SeqCst),
            _ => false,
        };
        if refused {
            return Err(PoolError::Backend {
                message: format!("{method} refused"),
                source: None,
            });
        }
        Ok(())
    }
}

/// The world's pools, counting the calls that write the line.
fn counting_pools(inner: &Arc<InMemoryPoolStore>) -> Arc<HookedPools<LineCounter>> {
    Arc::new(HookedPools {
        inner: Arc::clone(inner),
        hook: LineCounter::default(),
    })
}

#[test]
fn polls_that_change_nothing_do_not_write_the_line() {
    let w = world(1);
    w.occupy("agent", "outside-run");
    w.enqueue(&["run"]);
    w.enqueue_item(
        NewItem::new(Value::Null, plan(&["run"])).depending_on(vec![ItemRef::external("pr", "1")]),
    );
    let pools = counting_pools(&w.pools);
    let runner = Runner::start(
        RunnerStores {
            pools: Arc::clone(&pools) as Arc<dyn PoolStore>,
            ..w.stores()
        },
        Arc::clone(&w.host),
        RunnerInfo::new("test host"),
        config(),
        w.clock.now(),
    )
    .expect("start");
    for _ in 0..3 {
        w.poll(&runner);
    }
    assert_eq!(pools.hook.line_writes.load(Ordering::SeqCst), 1, "one join");
}

#[test]
fn a_runner_whose_lease_was_taken_over_schedules_nothing() {
    let w = world(1);
    let first = w.runner();
    w.clock.advance(61);
    let second = w.runner_with(config());
    w.enqueue(&["run"]);

    match first.poll_once(w.clock.now()) {
        Err(QueueError::RunnerHeld { runner }) => assert_eq!(runner.runner_id, second.info().id),
        other => panic!("expected RunnerHeld, got {other:?}"),
    }
    assert_eq!(w.start_count(), 0);
    first.shutdown(w.clock.now()).expect("shutdown");
    let record = w.queue.runner().unwrap().expect("record");
    assert_eq!(record.runner_id, second.info().id);
    assert!(record.is_live(w.clock.now()));
}

// ---------------------------------------------------------------------------
// The runner lease during slow host calls (#333)
// ---------------------------------------------------------------------------

type TestRunner = Runner<Value, FakeHost>;

/// A hook of the fake host, to set.
type HookOf = fn(&FakeHost) -> &Mutex<Option<Hook>>;

/// A runner lease short enough to outlast in a test.
fn short_lease() -> Duration {
    Duration::milliseconds(200)
}

impl World {
    fn runner_with_short_lease(&self) -> TestRunner {
        self.runner_with(RunnerConfig {
            runner_lease: short_lease(),
            ..config()
        })
    }

    /// Make the next call behind `hook` take longer than [`short_lease`]: it returns once the
    /// runner's lease was renewed well past the one its poll started with, and a second runner
    /// was refused.
    fn slow_down(&self, hook: HookOf) {
        let w = self.clone();
        let t0 = w.clock.now();
        *hook(&self.host).lock().unwrap() = Some(Box::new(move || {
            let limit = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let until = || w.queue.runner().unwrap().expect("record").lease_until;
            while until() <= t0 + short_lease() * 2 {
                assert!(std::time::Instant::now() < limit, "the lease isn't renewed");
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            let second = Runner::<Value, FakeHost>::start(
                w.stores(),
                Arc::clone(&w.host),
                RunnerInfo::new("another host"),
                config(),
                t0 + short_lease() + Duration::milliseconds(1),
            );
            assert!(matches!(second, Err(QueueError::RunnerHeld { .. })));
        }));
    }

    /// Let the first runner's lease run out during the next call behind `hook`, and start a
    /// second runner there, which also polls there when `polls`.
    fn lose_lease_in(&self, hook: HookOf, polls: bool) -> Arc<Mutex<Option<TestRunner>>> {
        let second = Arc::new(Mutex::new(None));
        let (w, slot) = (self.clone(), Arc::clone(&second));
        *hook(&self.host).lock().unwrap() = Some(Box::new(move || {
            // Past the runner's lease, within the place's.
            w.clock.advance(90);
            let runner = w.runner();
            if polls {
                w.poll(&runner);
            }
            *slot.lock().unwrap() = Some(runner);
        }));
        second
    }

    /// Poll `first`, which loses its lease to the runner that `lose_lease_in` starts, and
    /// return that one.
    fn poll_and_lose(&self, first: &TestRunner, second: &Mutex<Option<TestRunner>>) -> TestRunner {
        let polled = first.poll_once(self.clock.now());
        let second = second.lock().unwrap().take().expect("the hook ran");
        match polled {
            Err(QueueError::RunnerHeld { runner }) => {
                assert_eq!(runner.runner_id, second.info().id);
            }
            other => panic!("expected RunnerHeld, got {other:?}"),
        }
        assert!(first.poll_once(self.clock.now()).expect("poll").stop);
        second
    }

    /// The item still has the claim and the place in `pool` its start took, no run, and no
    /// attempt.
    fn assert_start_left(&self, id: ItemId, pool: &str) {
        let item = self.item(id);
        assert_eq!(self.step_of(id), Some(PhaseStep::Waiting));
        assert!(item.claim.is_some());
        assert!(item.attempts.is_empty(), "{:?}", item.attempts);
        assert!(!item.is_parked());
        assert!(is_item(&self.holders(pool)[0], id));
    }

    fn created(&self) -> Vec<String> {
        self.host.created.lock().unwrap().clone()
    }

    /// An item in `run` whose run failed, with a person's retry that resumes the run.
    fn retried_item(&self, runner: &TestRunner) -> (ItemId, String) {
        let id = self.enqueue(&["run"]);
        self.poll(runner);
        let run = self.run_of(id);
        self.engine_takes(&run);
        self.fail(&run);
        self.poll(runner);
        let mut retried = self.item(id);
        retried
            .retry(
                RetryOption::ResumeFrom {
                    run_id: run.clone(),
                    step: None,
                },
                self.clock.now(),
            )
            .expect("retry");
        self.update(&retried);
        (id, run)
    }

    /// The run of an item in `run`, whose engine died.
    fn dead_run(&self, runner: &TestRunner) -> String {
        let id = self.enqueue(&["run"]);
        self.poll(runner);
        let run = self.run_of(id);
        self.engine_takes(&run);
        run_dies(self);
        run
    }
}

#[test]
fn a_prepare_longer_than_the_runner_lease_keeps_the_lease() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner_with_short_lease();
    w.slow_down(|host| &host.on_prepare);

    let report = w.poll(&runner);
    assert_eq!(report.started, vec![w.run_of(a)]);
    assert_eq!(w.created().len(), 1);
    assert_eq!(w.start_count(), 1);
}

#[test]
fn a_host_call_longer_than_the_runner_lease_keeps_it_for_a_resume() {
    let w = world(1);
    let runner = w.runner_with_short_lease();
    let (_, run) = w.retried_item(&runner);
    w.slow_down(|host| &host.on_prepare);
    assert_eq!(w.poll(&runner).started, vec![run]);
    assert_eq!(w.resumes().len(), 1);

    let w = world(1);
    let runner = w.runner_with_short_lease();
    let run = w.dead_run(&runner);
    w.slow_down(|host| &host.on_admit);
    assert_eq!(w.poll(&runner).resumed_dead, vec![run]);
    assert_eq!(w.resumes().len(), 1);
}

#[test]
fn a_runner_that_loses_its_lease_in_prepare_starts_nothing() {
    for second_polls_meanwhile in [false, true] {
        let w = world(1);
        let a = w.enqueue(&["run"]);
        let first = w.runner();
        let second = w.lose_lease_in(|host| &host.on_prepare, second_polls_meanwhile);

        let second = w.poll_and_lose(&first, &second);
        if !second_polls_meanwhile {
            assert!(w.created().is_empty());
            assert_eq!(w.start_count(), 0);
            w.assert_start_left(a, "agent");
            w.poll(&second);
        }
        assert_eq!(w.created(), vec![w.run_of(a)]);
        assert_eq!(w.start_count(), 1);
        assert!(w.item(a).attempts.is_empty());
        assert!(w.item(a).claim.is_some());
    }
}

// One test for every host call that can fail as the lease is lost: the warning is logged only
// under its subscriber, so no parallel test can register the log call as disabled first.
#[test]
fn a_start_that_fails_after_the_lease_is_lost_counts_nothing_and_logs_why() {
    let warnings = Warnings::default();
    tracing::subscriber::with_default(warnings.clone(), || {
        let logged = |id: ItemId, error: &str| {
            let logged = std::mem::take(&mut *warnings.0.lock().unwrap());
            let id = id.to_string();
            assert!(
                logged.iter().any(|m| m.contains(&id) && m.contains(error)),
                "{logged:?}"
            );
        };
        let cases: [(&str, HookOf, bool); 3] = [
            ("prepare", |host| &host.on_prepare, false),
            ("prepare", |host| &host.on_prepare, true),
            ("create_run", |host| &host.on_create_run, false),
        ];
        for (method, hook, transient) in cases {
            let w = world(1);
            let a = w.enqueue(&["run"]);
            let first = w.runner();
            let second = w.lose_lease_in(hook, false);
            let error = match transient {
                true => {
                    w.fail_transiently(method, a);
                    format!("{method} timed out")
                }
                false => {
                    w.fail_host(method);
                    format!("{method} refused")
                }
            };

            let second = w.poll_and_lose(&first, &second);
            logged(a, &error);
            w.assert_start_left(a, "agent");
            assert!(w.start_errors().is_empty(), "the host isn't asked");

            w.heal_host();
            w.poll(&second);
            assert_eq!(w.created(), vec![w.run_of(a)]);
            assert_eq!(w.start_count(), 1);
        }

        // A run that never started, about to be started again.
        let w = world(1);
        let a = w.enqueue_tries(&["run"], 2);
        let first = w.runner();
        w.poll(&first);
        w.clock.advance(11);
        let second = w.lose_lease_in(|host| &host.on_prepare, false);
        w.fail_host("prepare");
        w.poll_and_lose(&first, &second);
        logged(a, "prepare refused");
        assert!(!w.item(a).is_parked());
    });
}

/// The item still has its run, claim and place in `agent`, and nothing was counted.
fn assert_run_left(w: &World, id: ItemId) {
    let item = w.item(id);
    assert!(item.claim.is_some());
    assert!(item.attempts.is_empty(), "{:?}", item.attempts);
    assert!(!item.is_parked());
    let starts = w.failed_starts(id);
    assert!(matches!(starts, None | Some((0, false))), "{starts:?}");
    assert!(is_item(&w.holders("agent")[0], id));
    assert_eq!(w.status(&w.run_of(id)), WorkflowRunStatus::Pending);
}

#[test]
fn a_runner_that_loses_its_lease_in_start_failed_does_not_act_on_it() {
    for method in ["create_run", "start_run"] {
        let w = world(1);
        let a = w.enqueue(&["run"]);
        let first = w.runner();
        let second = w.lose_lease_in(|host| &host.on_start_failed, false);
        w.fail_host(method);

        w.poll_and_lose(&first, &second);
        assert_eq!(w.start_errors().len(), 1);
        match method {
            "create_run" => w.assert_start_left(a, "agent"),
            _ => assert_run_left(&w, a),
        }
    }
}

#[test]
fn a_transient_start_as_the_lease_is_lost_is_not_noted() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let first = w.runner();
    let second = w.lose_lease_in(|host| &host.on_start_run, false);
    w.fail_transiently("start_run", a);

    w.poll_and_lose(&first, &second);
    assert_run_left(&w, a);
}

#[test]
fn a_resume_that_fails_after_the_lease_is_lost_changes_nothing() {
    // A person's retry that resumes the run.
    let w = world(1);
    let first = w.runner();
    let (a, run) = w.retried_item(&first);
    let attempts = w.item(a).attempts.len();
    let second = w.lose_lease_in(|host| &host.on_resume, false);
    w.fail_host("resume_run");
    w.poll_and_lose(&first, &second);
    assert!(w.item(a).claim.is_some());
    assert!(!w.item(a).is_parked());
    assert_eq!(w.item(a).attempts.len(), attempts);
    assert_eq!(w.run_of(a), run);
    assert!(is_item(&w.holders("agent")[0], a));

    // A run granted its place again: it isn't given back.
    let w = world(1);
    let first = w.runner();
    let (run, other) = w.suspended_item(&first);
    assert!(w.pools.release(&other).expect("release").is_applied());
    let second = w.lose_lease_in(|host| &host.on_resume, false);
    w.fail_host("resume_run");
    w.poll_and_lose(&first, &second);
    assert!(is_run(&w.holders("agent")[0], &run));
    assert!(w.waiters("agent").is_empty());

    // A dead run: the failure isn't recorded on it.
    let w = world(1);
    let first = w.runner();
    let run = w.dead_run(&first);
    let second = w.lose_lease_in(|host| &host.on_resume, false);
    w.fail_host("resume_run");
    w.poll_and_lose(&first, &second);
    let dead = w.runs.get_run(&run).expect("get_run").expect("run");
    assert_eq!(dead.status, WorkflowRunStatus::NeedsResume);
    assert_eq!(dead.error, None);
}

#[test]
fn a_run_the_new_runner_shares_is_not_cancelled() {
    let w = world(1);
    w.host.one_run.store(true, Ordering::SeqCst);
    let a = w.enqueue(&["run"]);
    let first = w.runner();
    let second = w.lose_lease_in(|host| &host.on_create_run, true);

    w.poll_and_lose(&first, &second);
    let created = w.created();
    assert_eq!(created, vec![w.run_of(a)]);
    assert_eq!(w.status(&created[0]), WorkflowRunStatus::Pending);
    assert_eq!(w.start_count(), 1);
}

#[test]
fn a_run_created_as_the_lease_is_lost_is_cancelled_and_not_recorded() {
    for second_polls_meanwhile in [false, true] {
        let w = world(1);
        let a = w.enqueue(&["run"]);
        let first = w.runner();
        let second = w.lose_lease_in(|host| &host.on_create_run, second_polls_meanwhile);

        let second = w.poll_and_lose(&first, &second);
        if !second_polls_meanwhile {
            assert_eq!(w.start_count(), 0);
            w.assert_start_left(a, "agent");
            w.poll(&second);
        }
        let created = w.created();
        assert_eq!(created.len(), 2);
        assert_eq!(w.status(&created[0]), WorkflowRunStatus::Cancelled);
        assert_eq!(w.status(&created[1]), WorkflowRunStatus::Pending);
        assert_eq!(w.run_of(a), created[1]);
        assert_eq!(w.start_count(), 1);
    }
}

#[test]
fn a_runner_that_loses_its_lease_resumes_no_retried_run() {
    for second_polls_meanwhile in [false, true] {
        let w = world(1);
        let first = w.runner();
        let (a, run) = w.retried_item(&first);
        let attempts = w.item(a).attempts.len();
        let second = w.lose_lease_in(|host| &host.on_prepare, second_polls_meanwhile);

        let second = w.poll_and_lose(&first, &second);
        if !second_polls_meanwhile {
            assert!(w.resumes().is_empty());
            assert_eq!(w.step_of(a), Some(PhaseStep::Waiting));
            assert!(is_item(&w.holders("agent")[0], a));
            w.poll(&second);
        }
        assert_eq!(w.resumes().len(), 1);
        assert_eq!(w.run_of(a), run);
        assert_eq!(w.status(&run), WorkflowRunStatus::Failed, "not cancelled");
        assert_eq!(w.item(a).attempts.len(), attempts);
    }
}

#[test]
fn a_runner_that_loses_its_lease_resumes_no_granted_run() {
    for second_polls_meanwhile in [false, true] {
        let w = world(1);
        let first = w.runner();
        let (run, other) = w.suspended_item(&first);
        assert!(w.pools.release(&other).expect("release").is_applied());
        let second = w.lose_lease_in(|host| &host.on_admit, second_polls_meanwhile);

        let second = w.poll_and_lose(&first, &second);
        if !second_polls_meanwhile {
            assert!(w.resumes().is_empty());
            assert!(w.places("agent").is_empty());
            assert!(is_run(&w.waiters("agent")[0], &run));
            assert_eq!(w.poll(&second).resumed, vec![run.clone()]);
        }
        assert_eq!(w.resumes().len(), 1);
        assert!(is_run(&w.holders("agent")[0], &run));
    }
}

#[test]
fn a_runner_that_loses_its_lease_resumes_no_dead_run() {
    for second_polls_meanwhile in [false, true] {
        let w = world(1);
        let first = w.runner();
        let run = w.dead_run(&first);
        let second = w.lose_lease_in(|host| &host.on_admit, second_polls_meanwhile);

        let second = w.poll_and_lose(&first, &second);
        if !second_polls_meanwhile {
            assert!(w.resumes().is_empty());
            assert_eq!(w.queue.run_resumes(&run).unwrap(), 0);
            assert_eq!(w.poll(&second).resumed_dead, vec![run.clone()]);
        }
        assert_eq!(w.resumes().len(), 1);
        assert_eq!(w.queue.run_resumes(&run).unwrap(), 1);
    }
}

#[test]
fn a_runner_that_loses_its_lease_starts_no_stuck_run_again() {
    let w = world(1);
    let a = w.enqueue_tries(&["run"], 2);
    let first = w.runner();
    w.poll(&first);
    let run = w.run_of(a);
    assert_eq!(w.start_count(), 1);
    w.clock.advance(11);
    let second = w.lose_lease_in(|host| &host.on_prepare, false);

    let second = w.poll_and_lose(&first, &second);
    assert_eq!(w.start_count(), 1);
    assert_eq!(w.status(&run), WorkflowRunStatus::Pending);

    w.poll(&second);
    assert_eq!(w.start_count(), 2);
    assert_eq!(w.run_of(a), run);
    assert_eq!(w.created(), vec![run]);
}

#[test]
fn a_poll_stops_at_the_item_whose_start_finds_the_lease_lost() {
    let w = world(2);
    let a = w.enqueue(&["run"]);
    let b = w.enqueue(&["run"]);
    let first = w.runner();
    let second = w.lose_lease_in(|host| &host.on_prepare, false);

    let second = w.poll_and_lose(&first, &second);
    assert_eq!(*w.host.prepared.lock().unwrap(), vec![a]);

    w.poll(&second);
    assert_eq!(w.created(), vec![w.run_of(a), w.run_of(b)]);
}

#[test]
fn a_shutdown_during_a_poll_ends_it_as_a_stop() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = Arc::new(w.runner());
    let (stopping, now) = (Arc::clone(&runner), w.clock.now());
    *w.host.on_prepare.lock().unwrap() = Some(Box::new(move || {
        stopping.shutdown(now).expect("shutdown");
    }));

    assert!(w.poll(&runner).stop);
    assert!(w.created().is_empty());
    w.assert_start_left(a, "agent");

    let next = w.runner();
    assert_eq!(w.poll(&next).started, vec![w.run_of(a)]);
}

#[test]
fn holds_dropped_during_a_slow_call_are_gone_at_the_next_poll() {
    let w = world(1);
    w.refuse_admission("agent", 3600);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    assert_eq!(runner.holds().len(), 1);

    // The beats of this poll are told of the request, and no later one is.
    let b = w.enqueue(&["finish"]);
    let hooked = w.clone();
    *w.host.on_prepare.lock().unwrap() = Some(Box::new(move || {
        hooked.host.admission.lock().unwrap().clear();
        let asked = hooked.queue.drop_holds(hooked.clock.now());
        assert!(asked.expect("drop_holds"));
    }));
    assert_eq!(w.poll(&runner).started, vec![w.run_of(b)]);
    let record = w.queue.runner().unwrap().expect("record");
    assert!(record.holds.is_empty() && !record.drop_holds_requested);

    assert_eq!(w.poll(&runner).started, vec![w.run_of(a)]);
    assert!(runner.holds().is_empty());
}

// ---------------------------------------------------------------------------
// Pausing
// ---------------------------------------------------------------------------

impl World {
    /// Pause the runner from outside it, allowing `allow`.
    fn pause(&self, allow: PauseAllow) -> Pause {
        let pause = Pause::new("release", self.clock.now()).allowing(allow);
        self.queue
            .set_paused(Some(pause.clone()), self.clock.now())
            .expect("set_paused");
        pause
    }

    fn unpause(&self) {
        self.queue
            .set_paused(None, self.clock.now())
            .expect("set_paused");
    }

    fn count(&self, event: &str) -> usize {
        self.events().iter().filter(|e| **e == event).count()
    }
}

#[test]
fn a_paused_runner_moves_an_ended_run_on_but_claims_nothing_new() {
    let w = world(1);
    let a = w.enqueue(&["run", "finish"]);
    let b = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    w.engine_takes(&run_a);
    assert!(w.waiters("agent").iter().any(|h| is_item(h, b)));

    w.pause(PauseAllow::Nothing);
    w.poll(&runner);
    assert_eq!(w.count("queue.paused"), 1);
    assert!(runner.pause().is_some());
    assert!(
        w.waiters("agent").iter().all(|h| !is_item(h, b)),
        "b left the line"
    );

    w.complete(&run_a);
    for _ in 0..3 {
        let report = w.poll(&runner);
        assert!(report.started.is_empty(), "nothing starts while paused");
    }
    assert_eq!(
        w.item(a).current_phase().map(|p| p.as_str()),
        Some("finish"),
        "a moved on"
    );
    assert_eq!(w.step_of(a), Some(PhaseStep::Waiting));
    assert_eq!(w.item(a).claim, None, "a's next phase isn't claimed");
    assert_eq!(w.step_of(b), Some(PhaseStep::Waiting));
    assert_eq!(w.item(b).claim, None, "b isn't claimed");
    assert_eq!(w.start_count(), 1);
    assert!(w.waiters("agent").is_empty() && w.waiters("merge:main").is_empty());
    assert_eq!(w.count("queue.paused"), 1, "announced once");
}

#[test]
fn a_paused_runner_with_finish_phases_starts_an_approved_items_finish_phase() {
    let w = world(1);
    let a = w.enqueue(&["run", "finish"]);
    let b = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    w.engine_takes(&run_a);

    w.pause(PauseAllow::FinishPhases);
    w.complete(&run_a);
    let mut started = Vec::new();
    for _ in 0..2 {
        started.extend(w.poll(&runner).started);
    }
    assert_eq!(
        w.item(a).current_phase().map(|p| p.as_str()),
        Some("finish")
    );
    assert_eq!(started, vec![w.run_of(a)], "the finish phase starts");
    assert!(is_item(&w.holders("merge:main")[0], a));
    assert_eq!(w.step_of(b), Some(PhaseStep::Waiting));
    assert_eq!(w.item(b).claim, None, "the run phase is still held");
}

#[test]
fn a_paused_runner_grants_a_finishing_run_behind_a_held_run_in_the_same_pool() {
    let w = world(2);
    let a = w.enqueue(&["run"]);
    let b = w.enqueue(&["finish"]);
    let runner = w.runner();
    w.poll(&runner);
    let (run_a, run_b) = (w.run_of(a), w.run_of(b));
    let engine_a = w.engine_takes(&run_a);
    let engine_b = w.engine_takes(&run_b);
    // Both suspend on the full check pool, a ahead of b.
    let other = w.occupy("check", "outside-run");
    w.suspend(&run_a, &engine_a, "check", "lint");
    w.suspend(&run_b, &engine_b, "check", "lint");
    w.poll(&runner);
    let line = w.waiters("check");
    assert!(
        is_run(&line[0], &run_a) && is_run(&line[1], &run_b),
        "{line:?}"
    );

    w.pause(PauseAllow::FinishPhases);
    assert!(w.pools.release(&other).expect("release").is_applied());
    let report = w.poll(&runner);
    assert_eq!(report.resumed, vec![run_b.clone()], "b is not held up by a");
    assert!(is_run(&w.holders("check")[0], &run_b));
    assert!(
        w.waiters("check").iter().all(|h| !is_run(h, &run_a)),
        "a left the line"
    );
    w.poll(&runner);
    assert!(
        w.waiters("check").iter().all(|h| !is_run(h, &run_a)),
        "and stays out while paused"
    );
    assert_eq!(w.status(&run_a), WorkflowRunStatus::Waiting);

    w.unpause();
    w.poll(&runner);
    assert!(
        w.waiters("check").iter().any(|h| is_run(h, &run_a)),
        "a lines up again once the pause clears"
    );
}

#[test]
fn a_suspended_run_stays_suspended_under_pause_nothing() {
    let w = world(1);
    let runner = w.runner();
    let (run, other) = w.suspended_item(&runner);
    w.poll(&runner);

    w.pause(PauseAllow::Nothing);
    assert!(w.pools.release(&other).expect("release").is_applied());
    for _ in 0..2 {
        assert!(w.poll(&runner).resumed.is_empty());
    }
    assert!(w.resumes().is_empty(), "not granted, though finishing");
    assert_eq!(w.status(&run), WorkflowRunStatus::Waiting);
    assert!(w.places("agent").is_empty());

    w.unpause();
    let report = w.poll(&runner);
    assert_eq!(report.resumed, vec![run], "resumed once the pause clears");
}

#[test]
fn a_dead_run_is_still_resumed_while_paused() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    w.engine_takes(&run_a);
    let outside = w.manual_run();
    let token = ulid::Ulid::new().to_string();
    let _ = w
        .runs
        .acquire_lease(&outside, &token, RUN_TTL, w.clock.now())
        .expect("lease");

    w.pause(PauseAllow::Nothing);
    run_dies(&w);
    let mut resumed = w.poll(&runner).resumed_dead;
    resumed.sort();
    let mut expected = vec![run_a, outside];
    expected.sort();
    assert_eq!(resumed, expected, "in the queue and outside it");
}

#[test]
fn a_pause_survives_a_runner_restart() {
    let w = world(1);
    let first = w.runner();
    let pause = w.pause(PauseAllow::Nothing);
    w.poll(&first);
    first.shutdown(w.clock.now()).expect("shutdown");
    let a = w.enqueue(&["run"]);

    w.clear_events();
    let second = w.runner();
    assert_eq!(
        w.events(),
        vec!["queue.runner_started", "queue.paused"],
        "announced at start"
    );
    assert_eq!(second.pause(), Some(pause.clone()));
    let record = w.queue.runner().unwrap().expect("record");
    assert_eq!(record.paused, Some(pause));
    assert!(w.poll(&second).started.is_empty());
    assert_eq!(w.item(a).claim, None);
    assert_eq!(w.count("queue.paused"), 1, "not again at the first poll");
}

#[test]
fn until_passing_clears_the_pause_and_the_next_poll_claims_again() {
    let w = world(1);
    let runner = w.runner();
    let pause = Pause::new("release", w.clock.now()).until(w.clock.now() + Duration::seconds(30));
    w.queue
        .set_paused(Some(pause), w.clock.now())
        .expect("set_paused");
    let a = w.enqueue(&["run"]);
    assert!(w.poll(&runner).started.is_empty());

    w.clock.advance(30);
    let report = w.poll(&runner);
    assert_eq!(report.started, vec![w.run_of(a)]);
    assert_eq!(w.count("queue.resumed"), 1);
    assert_eq!(runner.pause(), None);
}

#[test]
fn clearing_the_pause_lets_the_next_poll_claim_again() {
    let w = world(1);
    let runner = w.runner();
    w.pause(PauseAllow::Nothing);
    let a = w.enqueue(&["run"]);
    assert!(w.poll(&runner).started.is_empty());
    assert_eq!(w.count("queue.resumed"), 0);

    w.unpause();
    let report = w.poll(&runner);
    assert_eq!(report.started, vec![w.run_of(a)]);
    assert_eq!(w.count("queue.resumed"), 1);
}

#[test]
fn a_pause_set_with_no_runner_is_announced_when_one_starts() {
    let w = world(1);
    assert_eq!(w.queue.runner().unwrap(), None);
    let pause = w.pause(PauseAllow::FinishPhases);
    assert_eq!(w.queue.pause().unwrap(), Some(pause.clone()));
    assert!(w.events().is_empty(), "set_paused only writes the record");

    let runner = w.runner();
    assert_eq!(w.events(), vec!["queue.runner_started", "queue.paused"]);
    match &w.host.events.lock().unwrap()[1] {
        QueueEvent::Paused { reason, allow, .. } => {
            assert_eq!(reason, "release");
            assert_eq!(*allow, PauseAllow::FinishPhases);
        }
        other => panic!("expected queue.paused, got {other:?}"),
    }
    assert_eq!(runner.pause(), Some(pause));
}

#[test]
fn busy_counts_working_and_dead_runs_but_not_gated_or_suspended_ones() {
    let w = world(1);
    let runner = w.runner();
    assert!(!runner.busy(w.clock.now()).unwrap(), "an empty queue");

    let a = w.enqueue(&["finish"]);
    w.poll(&runner);
    let run = w.run_of(a);
    assert!(runner.busy(w.clock.now()).unwrap(), "a pending run");
    let engine = w.engine_takes(&run);
    assert!(runner.busy(w.clock.now()).unwrap(), "a running run");

    let gate = GateWait {
        run_id: run.clone(),
        step_id: None,
        gate_name: "approve".into(),
        kind: GateKind::HumanApproval,
        prompt: None,
        options: vec![],
        approvals_needed: None,
        since: w.clock.now().to_rfc3339(),
    };
    assert!(w
        .runs
        .set_run_waiting(
            &run,
            &engine.token,
            engine.generation,
            &WaitingOn::Person(gate)
        )
        .expect("set_run_waiting"));
    assert!(!runner.busy(w.clock.now()).unwrap(), "a run at a gate");
    run_dies(&w);
    assert!(
        runner.busy(w.clock.now()).unwrap(),
        "a gated run whose engine died awaits a resume"
    );
    w.complete(&run);
    w.poll(&runner);
    assert!(w.item(a).is_done());
    assert!(!runner.busy(w.clock.now()).unwrap(), "done");

    let w = world(1);
    let runner = w.runner();
    let (run, _other) = w.suspended_item(&runner);
    w.poll(&runner);
    assert_eq!(w.status(&run), WorkflowRunStatus::Waiting);
    assert!(
        !runkon_queue::queue_busy(w.queue.as_ref(), w.runs.as_ref(), w.clock.now()).unwrap(),
        "a run suspended for a pool place"
    );
    w.engine_takes(&run);
    run_dies(&w);
    w.poll(&runner);
    assert_eq!(w.status(&run), WorkflowRunStatus::NeedsResume);
    assert!(
        runner.busy(w.clock.now()).unwrap(),
        "a dead run waiting for its resume"
    );
}

#[test]
fn a_changed_pause_is_announced_again() {
    let w = world(1);
    let runner = w.runner();
    w.pause(PauseAllow::Nothing);
    w.poll(&runner);
    let changed = w.pause(PauseAllow::FinishPhases);
    w.poll(&runner);
    w.poll(&runner);
    assert_eq!(w.count("queue.paused"), 2, "once for each pause");
    assert_eq!(w.count("queue.resumed"), 0);
    assert_eq!(runner.pause(), Some(changed));
}

#[test]
fn a_suspended_run_outside_the_queue_stays_suspended_while_paused_with_finish_phases() {
    let w = world(1);
    let runner = w.runner();
    let other = w.occupy("agent", "outside-run");
    let run = w.manual_run();
    let engine = w.engine_takes(&run);
    w.suspend(&run, &engine, "agent", "review");
    w.poll(&runner);

    w.pause(PauseAllow::FinishPhases);
    assert!(w.pools.release(&other).expect("release").is_applied());
    for _ in 0..2 {
        assert!(w.poll(&runner).resumed.is_empty());
    }
    assert!(w.resumes().is_empty());
    assert_eq!(w.status(&run), WorkflowRunStatus::Waiting);
    assert!(w.places("agent").is_empty());

    w.unpause();
    assert_eq!(w.poll(&runner).resumed, vec![run]);
}

/// The pool, apart from every phase's, that suspended runs wait for in the tests below.
const DEPLOY: &str = "merge:deploy";

impl World {
    /// Start `id`'s phase and suspend its run on the full `DEPLOY` pool; returns the run and
    /// the place that fills the pool.
    fn suspended_on_deploy(&self, runner: &Runner<Value, FakeHost>, id: ItemId) -> (String, Place) {
        let other = self.occupy(DEPLOY, "outside-run");
        let (run, engine) = self.start_phase(runner, id);
        self.suspend(&run, &engine, DEPLOY, "deploy");
        (run, other)
    }

    /// The item waits to start the phase `phase`, and nothing claimed it.
    fn assert_held(&self, id: ItemId, phase: &str) {
        let item = self.item(id);
        assert_eq!(item.next_phase().map(|p| p.as_str()), Some(phase));
        assert_eq!(item.claim, None, "{phase} isn't claimed");
    }
}

#[test]
fn a_pause_that_allows_started_runs_resumes_them_and_starts_nothing() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let next = w.enqueue(&["check", "run"]);
    let runner = w.runner();
    let (run_a, other) = w.suspended_on_deploy(&runner, a);
    let check = w.run_of(next);
    w.engine_takes(&check);

    w.pause(PauseAllow::StartedRuns);
    let pending = w.enqueue(&["run"]);
    let finishing = w.enqueue(&["finish"]);
    w.complete(&check);
    w.poll(&runner);
    assert!(
        w.waiters(DEPLOY).iter().any(|h| is_run(h, &run_a)),
        "a keeps its turn while the pool is full"
    );
    assert!(w.resumes().is_empty());

    assert!(w.pools.release(&other).expect("release").is_applied());
    let mut resumed = Vec::new();
    for _ in 0..3 {
        let report = w.poll(&runner);
        assert!(report.started.is_empty(), "nothing starts while paused");
        resumed.extend(report.resumed);
    }
    assert_eq!(resumed, vec![run_a.clone()]);
    assert!(is_run(&w.holders(DEPLOY)[0], &run_a));
    assert_eq!(w.start_count(), 2, "only what started before the pause");
    w.assert_held(pending, "run");
    w.assert_held(finishing, "finish");
    w.assert_held(next, "run");
}

#[test]
fn a_pause_that_allows_started_runs_and_finish_phases_does_both() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (run_a, other) = w.suspended_on_deploy(&runner, a);

    w.pause(PauseAllow::StartedRunsAndFinishPhases);
    let pending = w.enqueue(&["run"]);
    let finishing = w.enqueue(&["finish"]);
    assert!(w.pools.release(&other).expect("release").is_applied());
    let report = w.poll(&runner);
    assert_eq!(report.resumed, vec![run_a]);
    assert_eq!(report.started, vec![w.run_of(finishing)]);
    w.assert_held(pending, "run");
}

#[test]
fn a_suspended_run_outside_the_queue_resumes_under_a_pause_that_allows_started_runs() {
    let w = world(1);
    let runner = w.runner();
    let other = w.occupy("agent", "outside-run");
    let run = w.manual_run();
    let engine = w.engine_takes(&run);
    w.suspend(&run, &engine, "agent", "review");
    w.poll(&runner);

    w.pause(PauseAllow::StartedRuns);
    assert!(w.pools.release(&other).expect("release").is_applied());
    assert_eq!(w.poll(&runner).resumed, vec![run]);
}

#[test]
fn a_pause_changed_to_allow_started_runs_puts_a_held_run_back_in_line() {
    let w = world(1);
    let runner = w.runner();
    let (run, other) = w.suspended_item(&runner);
    w.pause(PauseAllow::Nothing);
    w.poll(&runner);
    assert!(
        w.waiters("agent").iter().all(|h| !is_run(h, &run)),
        "out of line"
    );
    assert!(w.pools.release(&other).expect("release").is_applied());
    assert!(w.poll(&runner).resumed.is_empty());

    w.pause(PauseAllow::StartedRuns);
    assert_eq!(w.poll(&runner).resumed, vec![run]);
}

// ---------------------------------------------------------------------------
// Taking back a stop, and dropping admission holds
// ---------------------------------------------------------------------------

#[test]
fn a_stop_withdrawn_before_the_next_poll_has_no_effect() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let now = w.clock.now();
    assert!(w.queue.request_stop(now).expect("request_stop"));
    assert!(w.queue.cancel_stop(now).expect("cancel_stop"));
    let report = w.poll(&runner);
    assert!(!report.stop);
    assert_eq!(report.started, vec![w.run_of(a)], "the runner goes on");
    assert!(!w.queue.cancel_stop(now).expect("cancel_stop"), "none left");

    // Once a poll saw the stop, the runner is stopping.
    assert!(w.queue.request_stop(now).expect("request_stop"));
    assert!(w.poll(&runner).stop);
    assert!(!w.queue.cancel_stop(now).expect("cancel_stop"));
    let record = w.queue.runner().unwrap().expect("record");
    assert!(record.is_live(now) && record.stop_delivered);
    assert!(w.poll(&runner).stop);
}

#[test]
fn dropped_holds_make_the_next_poll_ask_admission_again() {
    let w = world(1);
    w.refuse_admission("agent", 3600);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let stored = || w.queue.runner().unwrap().expect("record").holds;
    w.poll(&runner);
    w.host.admission.lock().unwrap().clear();
    assert!(w.poll(&runner).started.is_empty(), "the hold lasts");
    assert_eq!(stored().len(), 1);

    assert!(w.queue.drop_holds(w.clock.now()).expect("drop_holds"));
    let report = w.poll(&runner);
    assert_eq!(report.started, vec![w.run_of(a)]);
    assert!(runner.holds().is_empty());
    assert!(stored().is_empty());
}

#[test]
fn a_pool_refused_again_after_its_hold_was_dropped_is_held_again() {
    let w = world(1);
    w.refuse_admission("agent", 3600);
    w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);

    assert!(w.queue.drop_holds(w.clock.now()).expect("drop_holds"));
    // A different time shows that the hold comes from a new answer.
    w.refuse_admission("agent", 60);
    assert!(w.poll(&runner).started.is_empty());
    let holds = runner.holds();
    assert_eq!(holds.len(), 1);
    assert_eq!(holds[0].until, Some(w.clock.now() + Duration::seconds(60)));

    w.poll(&runner);
    assert_eq!(runner.holds(), holds, "the request was for one poll");
    assert_eq!(w.queue.runner().unwrap().expect("record").holds, holds);
}

// ---------------------------------------------------------------------------
// The host's verdict on an ended run
// ---------------------------------------------------------------------------

impl World {
    /// What the host answers to `run_ended` and `run_missing` from now on.
    fn answer(&self, verdict: RunVerdict) {
        *self.host.verdict.lock().unwrap() = Some(verdict);
    }

    fn verdicts_asked(&self) -> usize {
        self.host.verdicts_asked.load(Ordering::SeqCst)
    }

    /// How often `run_missing` was asked, always about `GONE`.
    fn missing_asked(&self) -> usize {
        let asked = self.host.missing_asked.lock().unwrap();
        assert!(asked.iter().all(|run| run == GONE), "{asked:?}");
        asked.len()
    }

    /// Make the run of the item's phase one the store doesn't have: the item names `GONE`,
    /// and its real run is cancelled so the runner leaves that one alone.
    fn lose_run(&self, id: ItemId) {
        self.end_run(&self.run_of(id), WorkflowRunStatus::Cancelled, None);
        let mut item = self.item(id);
        match &mut item.phase {
            PhaseState::InPhase { run_id, .. } => *run_id = Some(GONE.into()),
            other => panic!("item {id} is in no phase: {other:?}"),
        }
        self.update(&item);
    }

    /// The item is done, with no attempt recorded, and its claim and merge place given back.
    fn assert_moved_on(&self, id: ItemId) {
        let item = self.item(id);
        assert!(item.is_done());
        assert!(item.attempts.is_empty());
        assert!(item.claim.is_none(), "the claim is given back");
        assert!(self.places("merge:main").is_empty());
    }

    /// Start the item's phase and have an engine take its run.
    fn start_phase(&self, runner: &Runner<Value, FakeHost>, id: ItemId) -> (String, Engine) {
        self.poll(runner);
        let run = self.run_of(id);
        let engine = self.engine_takes(&run);
        (run, engine)
    }

    /// What `FlowEngine::resume` does to a failed or stopped run: a new engine takes its
    /// lease and reopens it.
    fn reopen(&self, run_id: &str, old: &Engine) -> Engine {
        let _ = self
            .runs
            .release_lease(run_id, &old.token, old.generation)
            .expect("release_lease");
        let token = ulid::Ulid::new().to_string();
        let generation = self
            .runs
            .acquire_lease(run_id, &token, RUN_TTL, self.clock.now())
            .expect("acquire_lease")
            .expect("the lease is free");
        assert!(self
            .runs
            .reopen_ended_run(run_id, &token, generation)
            .expect("reopen_ended_run"));
        Engine { token, generation }
    }

    /// Make `waiting` wait until `other` is done.
    fn hold_after(&self, waiting: ItemId, other: ItemId) {
        let mut held = self.item(waiting);
        held.set_after(
            other,
            |id| Ok(self.queue.get(id)?.map(|i| AfterTarget::of(&i))),
            self.clock.now(),
        )
        .expect("set_after");
        self.update(&held);
    }

    /// Why the item is parked.
    fn park_reason(&self, id: ItemId) -> ParkReason {
        self.item(id).park.expect("parked").reason
    }

    /// The reasons of the item's `ItemParked` events, in order.
    fn parked_events(&self, id: ItemId) -> Vec<ParkReason> {
        let events = self.host.events.lock().unwrap();
        events
            .iter()
            .filter_map(|event| match event {
                QueueEvent::ItemParked { item, reason, .. } if *item == id => Some(reason.clone()),
                _ => None,
            })
            .collect()
    }

    /// The item is parked in its phase with its run kept, no attempt recorded, and its
    /// claim given back; returns why and the options offered.
    fn parked_with_run(&self, id: ItemId, run_id: &str) -> (ParkReason, Vec<RetryOption>) {
        let item = self.item(id);
        assert_eq!(self.run_of(id), run_id, "the phase keeps its run");
        assert!(item.attempts.is_empty(), "not an attempt");
        assert!(item.claim.is_none(), "the claim is given back");
        let park = item.park.expect("parked");
        (park.reason, park.options)
    }
}

/// The id of a run the store doesn't have.
const GONE: &str = "gone-run";

/// The options for a run that can't be resumed.
fn options_without_resume() -> Vec<RetryOption> {
    vec![
        RetryOption::RunPhaseAgain,
        RetryOption::StartOver,
        RetryOption::CloseAsDone,
    ]
}

fn park_verdict() -> RunVerdict {
    RunVerdict::Park {
        kind: "already_fixed".into(),
        reason: "fixed on main".into(),
    }
}

fn fail_verdict() -> RunVerdict {
    RunVerdict::Fail {
        error: "the tests don't pass".into(),
    }
}

/// Why a verdict parks an item, given the phase's run.
type ExpectedPark = fn(&str) -> ParkReason;

/// `park_verdict` and `fail_verdict`, each with why it parks an item in `finish`.
fn parking_verdicts() -> [(RunVerdict, ExpectedPark); 2] {
    [
        (park_verdict(), |run| ParkReason::NeedsPerson {
            phase: Some("finish".into()),
            run_id: Some(run.into()),
            kind: "already_fixed".into(),
            message: "fixed on main".into(),
        }),
        (fail_verdict(), |run| ParkReason::Failed {
            phase: Some("finish".into()),
            run_id: Some(run.into()),
            error: "the tests don't pass".into(),
        }),
    ]
}

#[test]
fn an_advance_verdict_moves_an_item_on_from_a_failed_run() {
    let w = world(1);
    let a = w.enqueue(&["run", "finish"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.answer(RunVerdict::advance());
    w.fail(&run);
    assert_eq!(w.poll(&runner).advanced, 1);
    let item = w.item(a);
    assert_eq!(item.current_phase().map(|p| p.as_str()), Some("finish"));
    assert!(!item.is_parked());
    assert!(item.attempts.is_empty());
}

#[test]
fn a_park_verdict_parks_an_item_whose_run_completed() {
    let w = world(1);
    // `finish` holds its place on the item, so giving it back shows.
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.answer(park_verdict());
    w.complete(&run);
    assert_eq!(w.poll(&runner).advanced, 1);

    let (reason, options) = w.parked_with_run(a, &run);
    assert_eq!(
        reason,
        ParkReason::NeedsPerson {
            phase: Some("finish".into()),
            run_id: Some(run.clone()),
            kind: "already_fixed".into(),
            message: "fixed on main".into(),
        }
    );
    assert_eq!(options, options_without_resume());
    assert!(w.places("merge:main").is_empty());
    assert_eq!(w.count("queue.item_parked"), 1);
}

#[test]
fn a_park_verdict_starts_no_next_phase() {
    let w = world(1);
    let a = w.enqueue(&["run", "finish"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.answer(park_verdict());
    w.complete(&run);
    for _ in 0..3 {
        assert!(w.poll(&runner).started.is_empty());
    }
    w.parked_with_run(a, &run);
    assert_eq!(w.item(a).current_phase().map(|p| p.as_str()), Some("run"));
    assert_eq!(w.start_count(), 1);
    assert_eq!(w.verdicts_asked(), 1, "a parked item isn't asked about");
    assert_eq!(w.count("queue.item_parked"), 1);
}

#[test]
fn a_fail_verdict_parks_a_failed_run_below_the_attempt_cap() {
    let w = world(1);
    let a = w.enqueue_item(NewItem::new(Value::Null, plan(&["run"])).with_max_attempts(3));
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.answer(fail_verdict());
    w.fail(&run);
    for _ in 0..3 {
        assert!(w.poll(&runner).started.is_empty());
    }
    let (reason, options) = w.parked_with_run(a, &run);
    assert_eq!(
        reason,
        ParkReason::Failed {
            phase: Some("run".into()),
            run_id: Some(run.clone()),
            error: "the tests don't pass".into(),
        }
    );
    let mut expected = options_without_resume();
    expected.insert(
        0,
        RetryOption::ResumeFrom {
            run_id: run,
            step: None,
        },
    );
    assert_eq!(options, expected);
    assert_eq!(w.start_count(), 1);
}

#[test]
fn a_fail_verdict_on_a_cancelled_run_offers_no_resume() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.answer(fail_verdict());
    w.end_run(&run, WorkflowRunStatus::Cancelled, None);
    w.poll(&runner);
    let (reason, options) = w.parked_with_run(a, &run);
    assert!(matches!(reason, ParkReason::Failed { .. }), "{reason:?}");
    assert_eq!(options, options_without_resume());
}

#[test]
fn an_after_hold_ends_by_the_verdict_on_the_other_item() {
    let ends = [AfterEnd::OtherNeedsPerson, AfterEnd::OtherFailed];
    for ((verdict, other_reason), end) in parking_verdicts().into_iter().zip(ends) {
        let w = world(1);
        let other = w.enqueue(&["finish"]);
        let waiting = w.enqueue(&["run"]);
        w.hold_after(waiting, other);
        let runner = w.runner();
        let (run, _) = w.start_phase(&runner, other);
        w.answer(verdict);
        w.fail(&run);
        w.poll(&runner);
        w.poll(&runner);
        let expected = ParkReason::AfterEnded {
            item: other,
            end,
            reason: Some(Box::new(other_reason(&run))),
        };
        assert_eq!(w.park_reason(waiting), expected);
        assert_eq!(w.parked_events(waiting), vec![expected]);
    }
}

#[test]
fn an_ended_after_hold_keeps_its_reason_when_the_other_item_changes() {
    let w = world(1);
    let other = w.enqueue(&["finish"]);
    let waiting = w.enqueue(&["run"]);
    w.hold_after(waiting, other);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, other);
    w.answer(fail_verdict());
    w.fail(&run);
    w.poll(&runner);
    w.poll(&runner);
    let expected = ParkReason::AfterEnded {
        item: other,
        end: AfterEnd::OtherFailed,
        reason: Some(Box::new(w.park_reason(other))),
    };
    assert_eq!(w.park_reason(waiting), expected);

    let mut retried = w.item(other);
    retried
        .retry(RetryOption::RunPhaseAgain, w.clock.now())
        .expect("retry");
    w.update(&retried);
    w.poll(&runner);
    assert!(!w.item(other).is_parked());
    assert_eq!(w.park_reason(waiting), expected);

    assert!(w.queue.remove(&other).expect("remove"));
    w.poll(&runner);
    assert_eq!(w.park_reason(waiting), expected);
    assert_eq!(w.parked_events(waiting), vec![expected]);
}

#[test]
fn a_chain_of_ended_after_holds_nests_the_reasons() {
    let w = world(1);
    let first = w.enqueue(&["finish"]);
    let second = w.enqueue(&["run"]);
    let third = w.enqueue(&["run"]);
    w.hold_after(second, first);
    w.hold_after(third, second);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, first);
    w.answer(fail_verdict());
    w.fail(&run);
    for _ in 0..3 {
        w.poll(&runner);
    }
    let failed = ParkReason::Failed {
        phase: Some("finish".into()),
        run_id: Some(run),
        error: "the tests don't pass".into(),
    };
    let expected = ParkReason::AfterEnded {
        item: second,
        end: AfterEnd::OtherNeedsPerson,
        reason: Some(Box::new(ParkReason::AfterEnded {
            item: first,
            end: AfterEnd::OtherFailed,
            reason: Some(Box::new(failed)),
        })),
    };
    assert_eq!(w.park_reason(third), expected);
    assert_eq!(w.parked_events(third), vec![expected]);
}

#[test]
fn a_wait_verdict_keeps_the_item_in_place_until_its_run_comes_back() {
    let w = world(1);
    let a = w.enqueue_item(NewItem::new(Value::Null, plan(&["finish"])).with_max_attempts(2));
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let before = w.item(a);
    let claim = before.claim.expect("claimed");
    w.answer(RunVerdict::Wait);
    w.fail(&run);

    // Past the claim's lease and the place's.
    for asked in 1..=11 {
        w.clock.advance(61);
        let report = w.poll(&runner);
        assert_eq!(
            report,
            PollReport::default(),
            "nothing reaped, started or moved"
        );
        assert_eq!(w.verdicts_asked(), asked);
    }
    let item = w.item(a);
    let kept = item.claim.as_ref().expect("still claimed");
    assert_eq!(
        (&kept.token, kept.generation),
        (&claim.token, claim.generation)
    );
    assert!(kept.lease_until > w.clock.now());
    assert_eq!(item.position, before.position);
    assert!(item.attempts.is_empty());
    assert!(!item.is_parked());
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));
    assert_eq!(w.run_of(a), run);
    assert!(is_item(&w.holders("merge:main")[0], a));
    assert_eq!(w.start_count(), 1);

    // The host resumes the run: it goes on as any running run.
    w.reopen(&run, &engine);
    w.poll(&runner);
    assert_eq!(w.verdicts_asked(), 11, "not asked while the run goes on");
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));

    w.answer(RunVerdict::Default);
    w.complete(&run);
    w.poll(&runner);
    let item = w.item(a);
    assert!(item.is_done());
    assert!(item.attempts.is_empty());
    assert_eq!(w.start_count(), 1);
}

#[test]
fn a_wait_verdict_takes_a_gated_item_back_to_running() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let gate = GateWait {
        run_id: run.clone(),
        step_id: None,
        gate_name: "approve".into(),
        kind: GateKind::HumanApproval,
        prompt: None,
        options: vec![],
        approvals_needed: None,
        since: w.clock.now().to_rfc3339(),
    };
    assert!(w
        .runs
        .set_run_waiting(
            &run,
            &engine.token,
            engine.generation,
            &WaitingOn::Person(gate)
        )
        .expect("set_run_waiting"));
    w.poll(&runner);
    assert!(matches!(w.step_of(a), Some(PhaseStep::Gated { .. })));

    w.answer(RunVerdict::Wait);
    w.fail(&run);
    w.poll(&runner);
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));
    assert_eq!(w.run_of(a), run);
    assert!(w.item(a).claim.is_some());
}

/// Collects the messages of the warnings logged while it is the default subscriber.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct Message<'a>(&'a mut Vec<String>);
        impl Visit for Message<'_> {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0.push(format!("{value:?}"));
                }
            }
        }
        event.record(&mut Message(&mut self.0.lock().unwrap()));
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

// One test for every ending, a missing run (`None`) too: the warning is logged only under
// its subscriber, so no parallel test can register the log call as disabled first.
#[test]
fn an_error_from_run_ended_is_logged_and_the_next_poll_asks_again() {
    let warnings = Warnings::default();
    tracing::subscriber::with_default(warnings.clone(), || {
        for status in [
            Some(WorkflowRunStatus::Completed),
            Some(WorkflowRunStatus::Failed),
            None,
        ] {
            let w = world(1);
            let a = w.enqueue_item(
                NewItem::new(Value::Null, plan(&["run", "finish"])).with_max_attempts(2),
            );
            let runner = w.runner();
            let (run, _) = w.start_phase(&runner, a);
            let (run, method) = match &status {
                Some(status) => {
                    w.end_run(&run, status.clone(), None);
                    (run, "run_ended")
                }
                None => {
                    w.lose_run(a);
                    (GONE.to_string(), "run_missing")
                }
            };
            let refused = format!("{method} refused");
            w.fail_host(method);
            let times_asked = || w.verdicts_asked() + w.missing_asked();
            warnings.0.lock().unwrap().clear();

            // Past the claim's lease.
            for asked in 1..=11 {
                w.clock.advance(61);
                assert_eq!(w.poll(&runner), PollReport::default());
                assert_eq!(times_asked(), asked);
            }
            let logged = warnings.0.lock().unwrap().clone();
            assert_eq!(logged.len(), 11, "{logged:?}");
            assert!(
                logged
                    .iter()
                    .all(|m| m.contains(&run) && m.contains(&refused)),
                "{logged:?}"
            );
            let item = w.item(a);
            assert_eq!(w.run_of(a), run);
            assert_eq!(w.step_of(a), Some(PhaseStep::Running));
            assert!(item.claim.is_some());
            assert!(item.attempts.is_empty());
            assert!(!item.is_parked());
            assert_eq!(w.start_count(), 1);

            // The healed host answers `Default`.
            w.heal_host();
            assert_eq!(w.poll(&runner).advanced, 1);
            assert_eq!(times_asked(), 12);
            let item = w.item(a);
            if status == Some(WorkflowRunStatus::Completed) {
                assert_eq!(item.current_phase().map(|p| p.as_str()), Some("finish"));
                assert!(item.attempts.is_empty());
            } else {
                assert_eq!(w.step_of(a), Some(PhaseStep::Waiting));
                assert_eq!(item.attempts.len(), 1);
            }
        }
    });
}

#[test]
fn an_advance_verdict_moves_an_item_on_from_a_stopped_run() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.answer(RunVerdict::advance());
    w.end_run(&run, WorkflowRunStatus::Stopped, Some("not ready"));
    assert_eq!(w.poll(&runner).advanced, 1);
    assert_eq!(w.verdicts_asked(), 1);
    w.assert_moved_on(a);
}

#[test]
fn a_park_or_fail_verdict_parks_a_stopped_run_below_the_attempt_cap() {
    for (verdict, expected) in parking_verdicts() {
        let w = world(1);
        let a = w.enqueue_item(NewItem::new(Value::Null, plan(&["finish"])).with_max_attempts(3));
        let runner = w.runner();
        let (run, _) = w.start_phase(&runner, a);
        w.answer(verdict);
        w.end_run(&run, WorkflowRunStatus::Stopped, Some("not ready"));
        assert_eq!(w.poll(&runner).advanced, 1);

        let (reason, options) = w.parked_with_run(a, &run);
        assert_eq!(reason, expected(&run));
        let resume = RetryOption::ResumeFrom {
            run_id: run,
            step: None,
        };
        assert_eq!(options[0], resume);
        assert!(w.places("merge:main").is_empty());
        assert_eq!(w.start_count(), 1);
    }
}

#[test]
fn a_wait_verdict_keeps_a_stopped_runs_item_until_the_run_comes_back() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    w.answer(RunVerdict::Wait);
    w.end_run(&run, WorkflowRunStatus::Stopped, None);
    // Past the claim's lease and the place's.
    for asked in 1..=11 {
        w.clock.advance(61);
        assert_eq!(w.poll(&runner), PollReport::default());
        assert_eq!(w.verdicts_asked(), asked);
    }
    let item = w.item(a);
    assert!(item.claim.is_some());
    assert!(item.attempts.is_empty());
    assert!(!item.is_parked());
    assert_eq!(w.run_of(a), run);
    assert!(is_item(&w.holders("merge:main")[0], a));

    w.reopen(&run, &engine);
    w.poll(&runner);
    assert_eq!(w.verdicts_asked(), 11, "not asked while the run goes on");
    w.answer(RunVerdict::Default);
    w.complete(&run);
    w.poll(&runner);
    w.assert_moved_on(a);
    assert_eq!(w.start_count(), 1);
}

#[test]
fn a_stopped_run_a_retry_resumed_is_asked_about_only_after_the_start_grace() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.end_run(&run, WorkflowRunStatus::Stopped, None);
    w.poll(&runner);
    assert_eq!(w.verdicts_asked(), 1);
    w.retry(
        a,
        RetryOption::ResumeFrom {
            run_id: run.clone(),
            step: None,
        },
    );
    w.answer(RunVerdict::advance());

    assert_eq!(w.poll(&runner).started, vec![run.clone()]);
    w.poll(&runner);
    assert_eq!(w.verdicts_asked(), 1, "its ending is from before the retry");
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));
    assert_eq!(w.run_of(a), run);

    // The resume never reopened it.
    w.clock.advance(11);
    w.poll(&runner);
    assert_eq!(w.verdicts_asked(), 2);
    w.assert_moved_on(a);
}

#[test]
fn a_missing_run_is_a_failed_attempt_by_default() {
    let w = world(1);
    let a = w.enqueue_item(NewItem::new(Value::Null, plan(&["finish"])).with_max_attempts(2));
    let runner = w.runner();
    w.start_phase(&runner, a);
    w.lose_run(a);
    assert_eq!(w.poll(&runner).advanced, 1);
    let item = w.item(a);
    assert_eq!(w.step_of(a), Some(PhaseStep::Waiting));
    assert_eq!(item.attempts.len(), 1);
    assert!(!item.is_parked());
    assert!(item.claim.is_none());
    assert!(w.places("merge:main").is_empty());

    // The phase runs again, up to the cap.
    w.start_phase(&runner, a);
    assert_eq!(w.start_count(), 2);
    w.lose_run(a);
    w.poll(&runner);
    let item = w.item(a);
    assert!(matches!(
        item.park.expect("parked").reason,
        ParkReason::AttemptsExhausted { attempts } if attempts.len() == 2
    ));
    assert!(item.claim.is_none());
    assert!(w.places("merge:main").is_empty());
    assert_eq!(w.missing_asked(), 2);
    assert_eq!(w.verdicts_asked(), 0);
}

#[test]
fn a_park_or_fail_verdict_parks_a_missing_run_below_the_attempt_cap() {
    for (verdict, expected) in parking_verdicts() {
        let w = world(1);
        let a = w.enqueue_item(NewItem::new(Value::Null, plan(&["finish"])).with_max_attempts(3));
        let runner = w.runner();
        w.start_phase(&runner, a);
        w.lose_run(a);
        w.answer(verdict);
        assert_eq!(w.poll(&runner).advanced, 1);

        let (reason, options) = w.parked_with_run(a, GONE);
        assert_eq!(reason, expected(GONE));
        assert_eq!(options, options_without_resume());
        assert!(w.places("merge:main").is_empty());
        w.poll(&runner);
        assert_eq!(w.missing_asked(), 1, "a parked item isn't asked about");
        assert_eq!(w.start_count(), 1);
    }
}

#[test]
fn an_advance_verdict_moves_an_item_on_from_a_missing_run() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    w.start_phase(&runner, a);
    w.lose_run(a);
    w.answer(RunVerdict::advance());
    assert_eq!(w.poll(&runner).advanced, 1);
    w.assert_moved_on(a);
}

#[test]
fn a_wait_verdict_holds_the_item_of_a_missing_run() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    w.start_phase(&runner, a);
    w.lose_run(a);
    w.answer(RunVerdict::Wait);
    // Past the claim's lease and the place's.
    for asked in 1..=11 {
        w.clock.advance(61);
        assert_eq!(w.poll(&runner), PollReport::default());
        assert_eq!(w.missing_asked(), asked);
    }
    let item = w.item(a);
    assert!(item.claim.is_some());
    assert!(item.attempts.is_empty());
    assert!(!item.is_parked());
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));
    assert!(is_item(&w.holders("merge:main")[0], a));
    assert_eq!(w.start_count(), 1);
}

#[test]
fn a_run_missing_before_an_engine_took_it_gives_the_agent_place_back() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    assert!(is_item(&w.holders("agent")[0], a), "not handed over yet");
    w.lose_run(a);
    w.answer(park_verdict());
    w.poll(&runner);
    w.parked_with_run(a, GONE);
    assert!(w.places("agent").is_empty());
}

// ---------------------------------------------------------------------------
// The host's hold on one item's start, and transient `prepare` errors
// ---------------------------------------------------------------------------

const MERGING: &str = "PR #7 is merging";

fn not_yet() -> StartGate {
    StartGate::NotYet {
        reason: MERGING.into(),
    }
}

impl World {
    /// What the host answers to `may_start` for the item, the last answer repeated.
    fn gate(&self, id: ItemId, answers: &[StartGate]) {
        self.host
            .gates
            .lock()
            .unwrap()
            .insert(id, answers.iter().cloned().collect());
    }

    fn fail_transiently(&self, method: &'static str, id: ItemId) {
        self.host.transient.lock().unwrap().insert((method, id));
    }

    /// The item waits to start its phase with no claim, no attempt, no park, and neither a
    /// place nor a waiter row in `pool`.
    fn assert_untouched(&self, id: ItemId, pool: &str) {
        let item = self.item(id);
        assert_eq!(self.step_of(id), Some(PhaseStep::Waiting));
        assert_eq!(item.claim, None);
        assert!(item.attempts.is_empty(), "{:?}", item.attempts);
        assert!(!item.is_parked());
        assert!(self.holders(pool).iter().all(|h| !is_item(h, id)));
        assert!(self.waiters(pool).iter().all(|h| !is_item(h, id)));
    }
}

fn held(id: ItemId) -> Vec<StartHold> {
    vec![StartHold {
        item: id,
        phase: "run".into(),
        reason: MERGING.into(),
    }]
}

#[test]
fn an_item_the_host_holds_lets_later_items_start_and_goes_first_once_let_go() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let b = w.enqueue(&["run"]);
    let c = w.enqueue(&["run"]);
    w.gate(a, &[not_yet()]);
    let runner = w.runner();

    assert_eq!(w.poll(&runner).started, vec![w.run_of(b)]);
    w.assert_untouched(a, "agent");
    assert!(is_item(&w.waiters("agent")[0], c));
    let holds = runner.start_holds();
    assert_eq!(holds, held(a));
    let facts = WaitFacts {
        host_hold: Some(holds[0].reason.clone()),
        ..WaitFacts::default()
    };
    assert_eq!(
        runkon_queue::wait_for(&w.item(a), &facts, w.clock.now()),
        Some(Wait::Host {
            reason: MERGING.into()
        })
    );

    let run_b = w.run_of(b);
    w.engine_takes(&run_b);
    w.complete(&run_b);
    w.gate(a, &[StartGate::Go]);
    assert_eq!(w.poll(&runner).started, vec![w.run_of(a)]);
    assert_eq!(w.step_of(c), Some(PhaseStep::Waiting));
    assert!(runner.start_holds().is_empty());
}

/// What another process reads of the items whose start the host holds.
fn stored_start_holds(w: &World) -> Vec<StartHold> {
    let record = w.queue.runner().expect("runner").expect("a record");
    record.start_holds_at(w.clock.now()).to_vec()
}

#[test]
fn a_held_start_is_stored_at_the_next_heartbeat_and_goes_once_let_go() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    w.gate(a, &[not_yet()]);
    let runner = w.runner();
    w.poll(&runner);
    assert_eq!(runner.start_holds(), held(a));
    assert!(stored_start_holds(&w).is_empty(), "the poll beat first");
    for _ in 0..2 {
        w.poll(&runner);
        assert_eq!(stored_start_holds(&w), held(a));
    }

    // The runner beats again before it records the run it starts.
    w.gate(a, &[StartGate::Go]);
    assert_eq!(w.poll(&runner).started, vec![w.run_of(a)]);
    assert!(stored_start_holds(&w).is_empty());
}

#[test]
fn stored_start_holds_end_with_their_runner() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    w.gate(a, &[not_yet()]);
    let first = w.runner();
    w.poll(&first);
    w.poll(&first);
    assert_eq!(stored_start_holds(&w), held(a));
    first.shutdown(w.clock.now()).expect("shutdown");
    let record = w.queue.runner().unwrap().expect("record");
    assert!(record.start_holds.is_empty(), "released");

    let second = w.runner();
    w.poll(&second);
    w.poll(&second);
    assert_eq!(stored_start_holds(&w), held(a));
    // It stops without giving its lease up, and another takes over once that ran out.
    w.clock.advance(61);
    assert!(stored_start_holds(&w).is_empty(), "not live");
    let third = w.runner();
    let record = w.queue.runner().unwrap().expect("record");
    assert_eq!(record.runner_id, third.info().id);
    assert!(record.start_holds.is_empty(), "taken over");
}

#[test]
fn a_long_reason_is_stored_shortened() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let reason = "é".repeat(2000);
    let gate = StartGate::NotYet {
        reason: reason.clone(),
    };
    w.gate(a, &[gate]);
    let runner = w.runner();
    w.poll(&runner);
    w.poll(&runner);
    assert_eq!(runner.start_holds()[0].reason, reason);
    let stored = stored_start_holds(&w);
    assert_eq!(stored[0].item, a);
    assert_eq!(stored[0].reason, format!("{}…", "é".repeat(499)));
}

#[test]
fn an_item_the_host_holds_holds_no_pool() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let b = w.enqueue(&["check", "run"]);
    w.gate(a, &[not_yet()]);
    let runner = w.runner();
    assert_eq!(w.poll(&runner).started, vec![w.run_of(b)]);
    w.assert_untouched(a, "agent");
    assert!(runner.holds().is_empty());
}

#[test]
fn polls_do_not_write_the_line_for_an_item_the_host_holds() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    w.gate(a, &[not_yet()]);
    let pools = counting_pools(&w.pools);
    let runner = Runner::start(
        RunnerStores {
            pools: Arc::clone(&pools) as Arc<dyn PoolStore>,
            ..w.stores()
        },
        Arc::clone(&w.host),
        RunnerInfo::new("test host"),
        config(),
        w.clock.now(),
    )
    .expect("start");
    for _ in 0..3 {
        w.poll(&runner);
    }
    assert_eq!(pools.hook.line_writes.load(Ordering::SeqCst), 0);
}

#[test]
fn an_item_in_line_leaves_it_when_the_host_holds_it() {
    let w = world(1);
    w.occupy("agent", "outside-run");
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    assert!(is_item(&w.waiters("agent")[0], a));

    w.gate(a, &[not_yet()]);
    w.poll(&runner);
    w.assert_untouched(a, "agent");
}

#[test]
fn an_interrupted_start_the_host_holds_gives_its_claim_and_place_back() {
    // The host holds it as it lines up, or only just before the claim.
    for answers in [vec![not_yet()], vec![StartGate::Go, not_yet()]] {
        let w = world(1);
        let other = w.occupy("agent", "outside-run");
        let a = w.enqueue(&["run"]);
        let runner = w.runner();
        w.poll(&runner);
        assert!(w.pools.release(&other).expect("release").is_applied());
        // What a runner that crashed before it recorded the run leaves.
        assert!(w
            .queue
            .claim(
                &a,
                &Claimant::agent(RUNNER_CLAIMANT),
                Duration::seconds(600),
                w.clock.now(),
            )
            .expect("claim")
            .into_granted()
            .is_some());
        w.pools
            .acquire(
                &PoolKey::new("agent"),
                &Holder::queue_item(a.to_string(), "run"),
                0,
                Duration::seconds(600),
                w.clock.now(),
            )
            .expect("acquire")
            .expect("the pool has room");

        w.gate(a, &answers);
        assert!(w.poll(&runner).started.is_empty());
        w.assert_untouched(a, "agent");
        assert_eq!(runner.start_holds(), held(a));

        // Past the claim's lease: still no attempt.
        w.clock.advance(601);
        assert_eq!(w.poll(&runner).reaped_claims, 0);
        w.assert_untouched(a, "agent");
    }
}

#[test]
fn the_host_is_asked_again_just_before_the_claim() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let b = w.enqueue(&["run"]);
    w.gate(a, &[StartGate::Go, not_yet()]);
    let runner = w.runner();
    assert_eq!(w.poll(&runner).started, vec![w.run_of(b)]);
    w.assert_untouched(a, "agent");
    assert_eq!(runner.start_holds(), held(a));
}

#[test]
fn an_error_from_may_start_is_logged_and_holds_the_item() {
    let warnings = Warnings::default();
    tracing::subscriber::with_default(warnings.clone(), || {
        let w = world(1);
        let a = w.enqueue(&["run"]);
        let runner = w.runner();
        w.fail_host("may_start");
        for _ in 0..2 {
            assert!(w.poll(&runner).started.is_empty());
            w.assert_untouched(a, "agent");
        }
        let logged = warnings.0.lock().unwrap().clone();
        assert_eq!(logged.len(), 2, "{logged:?}");
        assert!(
            logged
                .iter()
                .all(|m| m.contains(&a.to_string()) && m.contains("may_start refused")),
            "{logged:?}"
        );
        let holds = runner.start_holds();
        assert_eq!(holds.len(), 1);
        assert_eq!(holds[0].item, a);
        assert!(holds[0].reason.contains("may_start refused"), "{holds:?}");

        w.heal_host();
        assert_eq!(w.poll(&runner).started, vec![w.run_of(a)]);
    });
}

#[test]
fn a_transient_prepare_error_is_no_attempt_and_the_item_starts_later() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.fail_transiently("prepare", a);
    assert!(w.poll(&runner).started.is_empty());
    w.assert_untouched(a, "agent");
    assert!(w.places("agent").is_empty());

    // A later item takes the place in the same poll.
    let b = w.enqueue(&["run"]);
    assert_eq!(w.poll(&runner).started, vec![w.run_of(b)]);
    w.assert_untouched(a, "agent");

    w.heal_host();
    let run_b = w.run_of(b);
    w.engine_takes(&run_b);
    w.complete(&run_b);
    assert_eq!(w.poll(&runner).started, vec![w.run_of(a)]);
    assert!(w.item(a).attempts.is_empty());
}

#[test]
fn the_cause_of_a_may_start_or_transient_prepare_error_is_reported() {
    const CAUSE: &str = "connection reset";
    let chain = format!("queue host error: fetch: {CAUSE}");
    let warnings = Warnings::default();
    // Other tests reach these warnings with no subscriber. With a second one registered,
    // tracing asks them all, not the registering thread's, whether a log call is enabled.
    let _second = tracing::Dispatch::new(Warnings::default());
    tracing::subscriber::with_default(warnings.clone(), || {
        let w = world(1);
        let a = w.enqueue(&["run"]);
        let runner = w.runner();
        *w.host.cause.lock().unwrap() = Some(CAUSE);

        w.fail_host("may_start");
        w.poll(&runner);
        let reported = format!("queue host error: may_start refused: {chain}");
        assert_eq!(runner.start_holds()[0].reason, reported);
        let logged = std::mem::take(&mut *warnings.0.lock().unwrap());
        assert!(logged.iter().any(|m| m.ends_with(&reported)), "{logged:?}");

        w.heal_host();
        w.fail_transiently("prepare", a);
        w.poll(&runner);
        let reported = format!("transient queue host error: prepare timed out: {chain}");
        let logged = warnings.0.lock().unwrap().clone();
        assert!(logged.iter().any(|m| m.ends_with(&reported)), "{logged:?}");
    });
}

#[test]
fn a_transient_error_before_a_run_exists_is_no_attempt_and_the_item_starts_later() {
    for method in ["prepare", "launch", "create_run"] {
        let w = world(1);
        let a = w.enqueue(&["run"]);
        let runner = w.runner();
        // Not asked: the verdict would park the item.
        w.answer_start(start_park_verdict());
        w.fail_transiently(method, a);
        for _ in 0..3 {
            assert!(w.poll(&runner).started.is_empty(), "{method}");
            assert!(w.places("agent").is_empty(), "{method}");
            w.assert_untouched(a, "agent");
        }
        assert!(w.start_errors().is_empty(), "{method}");

        w.heal_host();
        assert_eq!(w.poll(&runner).started, vec![w.run_of(a)], "{method}");
        assert!(w.item(a).attempts.is_empty(), "{method}");
    }
}

// ---------------------------------------------------------------------------
// Starts that fail
// ---------------------------------------------------------------------------

/// The host methods that fail a start before its run exists.
const BEFORE_A_RUN: [&str; 3] = ["prepare", "launch", "create_run"];

impl World {
    fn enqueue_tries(&self, phases: &[&str], max_attempts: u32) -> ItemId {
        self.enqueue_item(NewItem::new(Value::Null, plan(phases)).with_max_attempts(max_attempts))
    }

    fn answer_start(&self, verdict: StartVerdict) {
        *self.host.start_verdict.lock().unwrap() = Some(verdict);
    }

    fn start_errors(&self) -> Vec<String> {
        self.host.start_errors.lock().unwrap().clone()
    }

    /// The stored count of the phase's failed starts, and whether the last one is settled.
    fn failed_starts(&self, id: ItemId) -> Option<(u32, bool)> {
        match self.item(id).phase {
            PhaseState::InPhase { memo, .. } => memo.starts.map(|s| (s.failed, s.settled)),
            _ => None,
        }
    }

    /// Past the start grace, then a poll.
    fn poll_after_grace(&self, runner: &Runner<Value, FakeHost>) -> PollReport {
        self.clock.advance(11);
        self.poll(runner)
    }

    /// The item holds no claim, and no place in any of the pools.
    fn assert_gave_back(&self, id: ItemId) {
        assert_eq!(self.item(id).claim, None);
        for pool in ["check", "agent", "merge:main"] {
            let holders = self.holders(pool);
            assert!(holders.iter().all(|h| !is_item(h, id)), "{holders:?}");
        }
    }

    /// The `queue.phase_skipped` events: the phase, the run, the error and the note.
    fn skipped(&self) -> Vec<(String, Option<String>, String, Option<String>)> {
        let events = self.host.events.lock().unwrap();
        events
            .iter()
            .filter_map(|event| match event {
                QueueEvent::PhaseSkipped {
                    phase,
                    run_id,
                    error,
                    note,
                    ..
                } => Some((
                    phase.as_str().to_string(),
                    run_id.clone(),
                    error.clone(),
                    note.clone(),
                )),
                _ => None,
            })
            .collect()
    }
}

fn start_park_verdict() -> StartVerdict {
    StartVerdict::Park {
        kind: "setup".into(),
        reason: "the checkout is gone".into(),
    }
}

fn start_fail_verdict() -> StartVerdict {
    StartVerdict::Fail {
        error: "no such workflow".into(),
    }
}

fn skip_verdict() -> StartVerdict {
    StartVerdict::Skip {
        note: Some("going on without it".into()),
    }
}

/// The verdicts that park an item, each with the reason expected in `phase` for `run`.
fn parking_start_verdicts(phase: &str, run: Option<&str>) -> [(StartVerdict, ParkReason); 2] {
    let (phase, run_id) = (Some(PhaseName::new(phase)), run.map(str::to_string));
    [
        (
            start_park_verdict(),
            ParkReason::NeedsPerson {
                phase: phase.clone(),
                run_id: run_id.clone(),
                kind: "setup".into(),
                message: "the checkout is gone".into(),
            },
        ),
        (
            start_fail_verdict(),
            ParkReason::Failed {
                phase,
                run_id,
                error: "no such workflow".into(),
            },
        ),
    ]
}

#[test]
fn a_start_that_fails_before_a_run_exists_is_tried_up_to_the_attempt_cap() {
    for method in BEFORE_A_RUN {
        let w = world(1);
        let a = w.enqueue_tries(&["run"], 2);
        let runner = w.runner();
        w.fail_host(method);
        assert!(w.poll(&runner).started.is_empty(), "{method}");
        assert_eq!(w.item(a).attempts.len(), 1, "{method}");
        assert!(!w.item(a).is_parked(), "{method}");
        assert_eq!(w.step_of(a), Some(PhaseStep::Waiting), "{method}");

        w.poll(&runner);
        let park = w.item(a).park.expect("parked");
        match park.reason {
            ParkReason::AttemptsExhausted { attempts } => assert_eq!(attempts.len(), 2),
            other => panic!("{method}: parked for {other:?}"),
        }
        w.assert_gave_back(a);
        let asked = w.start_errors();
        assert_eq!(asked.len(), 2, "{method}");
        assert!(asked.iter().all(|e| e.contains(method)), "{asked:?}");
    }
}

#[test]
fn a_counted_failed_start_keeps_the_errors_causes() {
    for method in BEFORE_A_RUN {
        let w = world(1);
        let a = w.enqueue(&["run"]);
        let runner = w.runner();
        *w.host.cause.lock().unwrap() = Some("disk on fire");
        w.fail_host(method);
        w.poll(&runner);
        match w.item(a).park.expect("parked").reason {
            ParkReason::AttemptsExhausted { attempts } => {
                let stored = format!("{attempts:?}");
                assert!(stored.contains("disk on fire"), "{method}: {stored}");
            }
            other => panic!("{method}: parked for {other:?}"),
        }
    }
}

#[test]
fn a_skip_that_is_not_stored_keeps_the_claim_and_place() {
    let w = world(1);
    let a = w.enqueue(&["run", "finish"]);
    let queue = Arc::new(StaleQueue {
        inner: Arc::clone(&w.queue),
        stale: AtomicBool::new(false),
        unreadable: AtomicBool::new(false),
        lists: AtomicUsize::new(0),
        renew_fails: AtomicBool::new(false),
        renew_rejects: AtomicBool::new(false),
    });
    let runner = Runner::start(
        RunnerStores {
            queue: Arc::clone(&queue) as Arc<dyn QueueStore>,
            ..w.stores()
        },
        Arc::clone(&w.host),
        RunnerInfo::new("test host"),
        config(),
        w.clock.now(),
    )
    .expect("start");
    // Into the phase while writes still apply, with the start held back.
    w.gate(a, &[not_yet()]);
    w.poll(&runner);
    w.gate(a, &[StartGate::Go]);
    w.fail_host("prepare");
    w.answer_start(skip_verdict());
    queue.stale.store(true, Ordering::SeqCst);

    // The poll logs the error and goes on; nothing is given back.
    w.poll(&runner);
    assert_eq!(w.start_errors().len(), 1);
    assert!(w.item(a).claim.is_some());
    assert!(w.holders("agent").iter().any(|h| is_item(h, a)));
    assert!(w.skipped().is_empty());
    assert_eq!(w.step_of(a), Some(PhaseStep::Waiting));
}

#[test]
fn a_park_or_fail_start_verdict_parks_at_once_with_no_attempt() {
    for method in BEFORE_A_RUN {
        for (verdict, expected) in parking_start_verdicts("run", None) {
            let w = world(1);
            let a = w.enqueue_tries(&["run"], 3);
            let runner = w.runner();
            w.fail_host(method);
            w.answer_start(verdict);
            assert!(w.poll(&runner).started.is_empty(), "{method}");
            let item = w.item(a);
            assert!(item.attempts.is_empty(), "{method}");
            let park = item.park.expect("parked");
            assert_eq!(park.reason, expected, "{method}");
            assert_eq!(park.options, options_without_resume(), "{method}");
            w.assert_gave_back(a);
            w.poll(&runner);
            assert_eq!(w.start_errors().len(), 1, "{method}: a parked item rests");
        }
    }
}

#[test]
fn a_skip_start_verdict_moves_the_item_on_with_no_run() {
    for method in BEFORE_A_RUN {
        let w = world(1);
        let a = w.enqueue(&["run", "finish"]);
        let runner = w.runner();
        w.fail_host(method);
        w.answer_start(skip_verdict());
        assert!(w.poll(&runner).started.is_empty(), "{method}");
        let item = w.item(a);
        assert_eq!(
            item.phase,
            PhaseState::in_phase("finish", PhaseStep::Waiting),
            "{method}"
        );
        assert!(item.attempts.is_empty() && !item.is_parked(), "{method}");
        w.assert_gave_back(a);
        let skipped = w.skipped();
        assert_eq!(skipped.len(), 1, "{method}");
        let (phase, run, error, note) = &skipped[0];
        assert_eq!((phase.as_str(), run), ("run", &None));
        assert!(error.contains(&format!("{method} refused")), "{error}");
        assert_eq!(note.as_deref(), Some("going on without it"));
        assert_eq!(w.count("queue.phase_done"), 0, "{method}");

        // Skipping the last phase finishes the item.
        w.poll(&runner);
        assert!(w.item(a).is_done(), "{method}");
        w.assert_gave_back(a);
        assert_eq!(w.start_count(), 0, "{method}");
    }
}

#[test]
fn a_start_run_that_always_fails_parks_the_item_at_the_cap() {
    for phase in ["run", "finish"] {
        let w = world(1);
        let a = w.enqueue_tries(&[phase], 3);
        let runner = w.runner();
        // An ordinary attempt, which the failed starts don't add to.
        w.fail_host("create_run");
        w.poll(&runner);
        assert_eq!(w.item(a).attempts.len(), 1);
        w.heal_host();

        w.fail_host("start_run");
        let report = w.poll(&runner);
        let run = w.run_of(a);
        assert_eq!(report.started, vec![run.clone()]);
        assert_eq!(w.failed_starts(a), Some((1, true)));
        w.poll(&runner);
        assert_eq!(w.failed_starts(a), Some((1, true)), "within the grace");

        // The error and the grace after it are one failed start.
        w.poll_after_grace(&runner);
        assert_eq!(w.failed_starts(a), Some((2, true)));
        assert!(!w.item(a).is_parked());
        assert_eq!(w.status(&run), WorkflowRunStatus::Pending);

        assert_eq!(w.poll_after_grace(&runner).advanced, 1);
        let item = w.item(a);
        assert_eq!(item.attempts.len(), 1, "not attempts");
        let park = item.park.expect("parked");
        match &park.reason {
            ParkReason::Failed { run_id, error, .. } => {
                assert_eq!(run_id.as_ref(), Some(&run));
                assert!(
                    error.contains("3 times") && error.contains("start_run refused"),
                    "{error}"
                );
            }
            other => panic!("parked for {other:?}"),
        }
        assert_eq!(park.options, options_without_resume());
        assert_eq!(w.status(&run), WorkflowRunStatus::Cancelled);
        w.assert_gave_back(a);
        assert_eq!(w.start_errors().len(), 4);
    }
}

#[test]
fn one_failed_start_parks_an_item_with_the_default_cap() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.fail_host("start_run");
    assert!(w.poll(&runner).started.is_empty());
    assert!(w.item(a).is_parked());
    assert_eq!(w.status(&w.run_of(a)), WorkflowRunStatus::Cancelled);
    w.assert_gave_back(a);
}

#[test]
fn a_run_that_stays_pending_without_an_error_parks_the_item_at_the_cap() {
    for phase in ["run", "finish"] {
        let w = world(1);
        let a = w.enqueue_tries(&[phase], 2);
        let runner = w.runner();
        w.poll(&runner);
        let run = w.run_of(a);
        assert_eq!(w.failed_starts(a), None);

        w.poll_after_grace(&runner);
        assert_eq!(w.failed_starts(a), Some((1, false)), "started again");
        assert_eq!(w.start_count(), 2);

        w.poll_after_grace(&runner);
        let item = w.item(a);
        assert!(item.is_parked() && item.attempts.is_empty());
        assert_eq!(w.start_count(), 2);
        assert_eq!(w.status(&run), WorkflowRunStatus::Cancelled);
        w.assert_gave_back(a);
        let asked = w.start_errors();
        assert_eq!(asked.len(), 2);
        assert!(asked.iter().all(|e| e.contains(&run)), "{asked:?}");
    }
}

#[test]
fn a_new_runner_goes_on_with_the_count_and_knows_the_last_start() {
    let w = world(1);
    let a = w.enqueue_tries(&["run"], 2);
    let first = w.runner();
    w.poll(&first);
    let run = w.run_of(a);
    w.poll_after_grace(&first);
    assert_eq!(w.failed_starts(a), Some((1, false)));
    first.shutdown(w.clock.now()).expect("shutdown");

    // The run was started again just now, though it was created long ago.
    let second = w.runner();
    w.poll(&second);
    assert_eq!(w.failed_starts(a), Some((1, false)));
    assert_eq!(w.start_count(), 2);
    assert_eq!(w.status(&run), WorkflowRunStatus::Pending);

    w.poll_after_grace(&second);
    assert!(w.item(a).is_parked());
    assert_eq!(w.status(&run), WorkflowRunStatus::Cancelled);
}

#[test]
fn a_run_that_starts_on_a_later_try_drops_its_failed_starts() {
    let w = world(1);
    let a = w.enqueue_tries(&["run", "finish"], 2);
    let runner = w.runner();
    w.fail_host("start_run");
    w.poll(&runner);
    let run = w.run_of(a);
    assert_eq!(w.failed_starts(a), Some((1, true)));

    w.heal_host();
    w.poll_after_grace(&runner);
    assert_eq!(w.failed_starts(a), Some((1, false)));
    w.engine_takes(&run);
    w.poll(&runner);
    assert_eq!(w.failed_starts(a), None);
    assert_eq!(w.run_of(a), run);
    assert!(!w.item(a).is_parked());

    // The next phase begins at zero: its first failed start doesn't park the item.
    w.complete(&run);
    w.poll(&runner);
    w.fail_host("start_run");
    w.poll(&runner);
    assert_ne!(w.run_of(a), run);
    assert_eq!(w.failed_starts(a), Some((1, true)));
    assert!(!w.item(a).is_parked());
}

#[test]
fn a_run_that_never_started_is_cancelled_when_its_item_parks() {
    for phase in ["run", "finish"] {
        for which in 0..2 {
            let w = world(1);
            let a = w.enqueue_tries(&[phase], 3);
            let runner = w.runner();
            w.fail_host("start_run");
            let (verdict, _) = parking_start_verdicts(phase, None)[which].clone();
            w.answer_start(verdict);
            assert!(w.poll(&runner).started.is_empty());

            let run = w.run_of(a);
            let (reason, options) = w.parked_with_run(a, &run);
            let (_, expected) = parking_start_verdicts(phase, Some(&run))[which].clone();
            assert_eq!(reason, expected);
            assert_eq!(options, options_without_resume());
            assert_eq!(w.status(&run), WorkflowRunStatus::Cancelled);
            let stored = w.runs.get_run(&run).expect("get_run").expect("the run");
            assert_eq!(stored.owner_token, None, "the runner let its lease go");
            w.assert_gave_back(a);
        }
    }
}

#[test]
fn a_run_that_never_started_is_cancelled_when_its_phase_is_skipped() {
    // Right at the failed start, and after the grace.
    for lost in [false, true] {
        for phases in [&["run", "finish"][..], &["finish"][..]] {
            let w = world(1);
            let a = w.enqueue(phases);
            let runner = w.runner();
            w.answer_start(skip_verdict());
            if lost {
                w.poll(&runner);
                assert_eq!(w.poll_after_grace(&runner).advanced, 1);
            } else {
                w.fail_host("start_run");
                assert!(w.poll(&runner).started.is_empty());
            }

            let skipped = w.skipped();
            assert_eq!(skipped.len(), 1);
            assert_eq!(skipped[0].0, phases[0]);
            let run = skipped[0].1.clone().expect("the run is named");
            assert_eq!(w.status(&run), WorkflowRunStatus::Cancelled);
            let item = w.item(a);
            match phases.len() {
                1 => assert!(item.is_done()),
                _ => assert_eq!(
                    item.phase,
                    PhaseState::in_phase("finish", PhaseStep::Waiting)
                ),
            }
            assert!(item.attempts.is_empty());
            w.assert_gave_back(a);
        }
    }
}

#[test]
fn an_engine_that_took_the_run_although_its_start_failed_keeps_it() {
    for verdict in [
        StartVerdict::Default,
        start_fail_verdict(),
        start_park_verdict(),
        skip_verdict(),
    ] {
        let w = world(1);
        let a = w.enqueue(&["run"]);
        let runner = w.runner();
        w.host.engine_on_start.store(true, Ordering::SeqCst);
        w.fail_host("start_run");
        w.answer_start(verdict);
        let report = w.poll(&runner);
        let run = w.run_of(a);
        assert_eq!(report.started, vec![run.clone()]);

        w.poll_after_grace(&runner);
        let item = w.item(a);
        assert_eq!(w.run_of(a), run);
        assert!(!item.is_parked() && item.claim.is_some());
        assert_eq!(w.status(&run), WorkflowRunStatus::Pending);
        assert_eq!(w.start_errors().len(), 1);
        assert!(w.skipped().is_empty());

        w.complete(&run);
        w.poll(&runner);
        assert!(w.item(a).is_done());
    }
}

#[test]
fn a_transient_start_run_error_is_never_counted() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let first = w.runner();
    // Not asked: the verdict would park the item.
    w.answer_start(start_park_verdict());
    w.fail_transiently("start_run", a);
    let report = w.poll(&first);
    let run = w.run_of(a);
    assert_eq!(report.started, vec![run.clone()]);
    for _ in 0..3 {
        w.poll_after_grace(&first);
        assert_eq!(w.failed_starts(a), Some((0, true)));
    }

    // A new runner knows the last start failed in passing.
    first.shutdown(w.clock.now()).expect("shutdown");
    let second = w.runner();
    w.poll_after_grace(&second);
    assert_eq!(w.failed_starts(a), Some((0, true)));
    assert!(w.start_errors().is_empty());
    assert!(!w.item(a).is_parked() && w.item(a).attempts.is_empty());

    w.heal_host();
    w.poll_after_grace(&second);
    assert_eq!(w.start_count(), 1);
    assert_eq!(w.run_of(a), run);
    w.engine_takes(&run);
    w.poll(&second);
    assert_eq!(w.failed_starts(a), None);
}

#[test]
fn a_restart_that_fails_before_its_start_gives_the_old_run_up() {
    for method in ["prepare", "launch"] {
        let w = world(1);
        let a = w.enqueue_tries(&["run"], 3);
        let runner = w.runner();
        w.poll(&runner);
        let old = w.run_of(a);

        w.fail_host(method);
        assert_eq!(w.poll_after_grace(&runner).advanced, 1, "{method}");
        // The start that timed out, then the one that failed.
        assert_eq!(w.start_errors().len(), 2, "{method}");
        assert_eq!(w.item(a).attempts.len(), 1, "{method}");
        assert_eq!(w.step_of(a), Some(PhaseStep::Waiting), "{method}");
        assert_eq!(w.status(&old), WorkflowRunStatus::Cancelled, "{method}");
        w.assert_gave_back(a);

        w.heal_host();
        w.poll(&runner);
        assert_ne!(w.run_of(a), old, "{method}");
        assert_eq!(w.failed_starts(a), None, "{method}");
    }
}

#[test]
fn an_error_from_start_failed_counts_as_default() {
    let w = world(1);
    let a = w.enqueue_tries(&["run"], 2);
    let runner = w.runner();
    w.answer_start(skip_verdict());
    w.fail_host("start_failed");
    w.fail_host("create_run");
    w.poll(&runner);
    assert_eq!(w.item(a).attempts.len(), 1);
    assert!(!w.item(a).is_parked());

    w.heal_host();
    w.fail_host("start_failed");
    w.fail_host("start_run");
    w.poll(&runner);
    assert_eq!(w.failed_starts(a), Some((1, true)));
    assert_eq!(w.item(a).attempts.len(), 1);
    assert!(w.skipped().is_empty());
}

#[test]
fn a_retry_that_fails_in_prepare_still_offers_to_resume_its_run() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.fail(&run);
    w.poll(&runner);
    let resume = RetryOption::ResumeFrom {
        run_id: run.clone(),
        step: None,
    };
    w.retry(a, resume.clone());

    w.fail_host("prepare");
    w.answer_start(start_park_verdict());
    w.poll(&runner);
    let park = w.item(a).park.expect("parked");
    assert_eq!(park.reason.run_id(), Some(run.as_str()));
    assert_eq!(park.options[0], resume);
    assert_eq!(w.status(&run), WorkflowRunStatus::Failed, "left as it was");
}

#[test]
fn a_skipped_remembered_phase_stores_nothing() {
    for method in ["create_run", "start_run"] {
        let w = world(1);
        let a = w.ticket(&["check", "run"]);
        let runner = w.runner();
        w.fail_host(method);
        w.answer_start(skip_verdict());
        w.poll(&runner);
        assert_eq!(w.stored(), None, "{method}");
        assert_eq!(w.skipped().len(), 1, "{method}");
        assert_eq!(
            w.item(a).phase,
            PhaseState::in_phase("run", PhaseStep::Waiting),
            "{method}"
        );
    }
}

// ---------------------------------------------------------------------------
// Remembered phases
// ---------------------------------------------------------------------------

const TICKET: &str = "ticket-1";

impl World {
    /// The item works on `TICKET`, and the host answers `fingerprint` for it with
    /// `answers`, the last one repeated.
    fn input(&self, id: ItemId, answers: &[&str]) {
        let mut subjects = self.host.subjects.lock().unwrap();
        subjects.insert(id, TICKET.into());
        let answers = answers.iter().map(|a| a.to_string()).collect();
        self.host.inputs.lock().unwrap().insert(id, answers);
    }

    /// An item for `TICKET` whose fingerprint is `v1`.
    fn ticket(&self, phases: &[&str]) -> ItemId {
        let id = self.enqueue(phases);
        self.input(id, &["v1"]);
        id
    }

    /// Store `outcome` for `TICKET` in `phase`, under `fingerprint`.
    fn remember(&self, phase: &str, fingerprint: &str, outcome: RememberedOutcome) {
        self.queue
            .remember(&RememberedResult {
                subject: TICKET.into(),
                phase: phase.into(),
                fingerprint: fingerprint.into(),
                outcome,
                run_id: Some("old-run".into()),
                recorded_at: self.clock.now(),
            })
            .expect("remember");
    }

    /// The whole result stored for `TICKET` in `check`.
    fn stored_result(&self) -> Option<RememberedResult> {
        self.queue
            .remembered(TICKET, &"check".into())
            .expect("remembered")
    }

    /// What is stored for `TICKET` in `check`: the fingerprint, the outcome and the run.
    fn stored(&self) -> Option<(String, RememberedOutcome, Option<String>)> {
        self.queue
            .remembered(TICKET, &"check".into())
            .expect("remembered")
            .map(|r| (r.fingerprint, r.outcome, r.run_id))
    }

    fn retry(&self, id: ItemId, option: RetryOption) {
        let mut item = self.item(id);
        item.retry(option, self.clock.now()).expect("retry");
        self.update(&item);
    }

    /// The run ids the `queue.phase_reused` events named.
    fn reused(&self) -> Vec<Option<String>> {
        let events = self.host.events.lock().unwrap();
        events
            .iter()
            .filter_map(|event| match event {
                QueueEvent::PhaseReused { run_id, .. } => Some(run_id.clone()),
                _ => None,
            })
            .collect()
    }
}

/// What `park_verdict` is remembered as.
fn park_outcome() -> RememberedOutcome {
    RememberedOutcome::Park {
        kind: "already_fixed".into(),
        reason: "fixed on main".into(),
    }
}

const NOTE: &str = "read the body and 2 comments";

/// An advance with `NOTE`.
fn noted_verdict() -> RunVerdict {
    RunVerdict::advance_with_note(NOTE)
}

/// What `noted_verdict` is remembered as.
fn noted_outcome() -> RememberedOutcome {
    RememberedOutcome::Advance {
        note: Some(NOTE.into()),
    }
}

#[test]
fn a_matching_advance_completes_the_phase_with_no_run() {
    let w = world(1);
    let a = w.ticket(&["check", "run"]);
    w.remember("check", "v1", RememberedOutcome::Advance { note: None });
    let runner = w.runner();
    w.clear_events();

    assert!(w.poll(&runner).started.is_empty());
    assert_eq!(w.item(a).current_phase().map(|p| p.as_str()), Some("run"));
    w.assert_untouched(a, "check");
    // No claim, line or place in between.
    assert_eq!(w.events(), ["queue.phase_reused", "queue.phase_done"]);
    assert_eq!(w.reused(), [Some("old-run".to_string())]);
    assert_eq!(w.start_count(), 0);

    // The next phase starts as usual.
    assert_eq!(w.poll(&runner).started, vec![w.run_of(a)]);
    assert_eq!(w.start_of(&w.run_of(a)).launch.workflow, "ticket-to-pr");
}

#[test]
fn a_matching_park_parks_the_item_as_stored_with_no_run() {
    let w = world(1);
    let a = w.ticket(&["check", "run"]);
    w.remember("check", "v1", park_outcome());
    let runner = w.runner();
    for _ in 0..3 {
        assert!(w.poll(&runner).started.is_empty());
    }
    let item = w.item(a);
    let park = item.park.expect("parked");
    assert_eq!(
        park.reason,
        ParkReason::NeedsPerson {
            phase: Some("check".into()),
            run_id: Some("old-run".into()),
            kind: "already_fixed".into(),
            message: "fixed on main".into(),
        }
    );
    assert_eq!(park.options, options_without_resume());
    assert!(item.attempts.is_empty() && item.claim.is_none());
    assert!(w.places("check").is_empty() && w.waiters("check").is_empty());
    assert_eq!(w.start_count(), 0);
    assert_eq!(w.reused().len(), 1);
    assert_eq!(w.count("queue.item_parked"), 1);
}

#[test]
fn a_different_fingerprint_runs_the_phase_and_replaces_the_result() {
    let w = world(1);
    let a = w.ticket(&["check"]);
    w.input(a, &["v2"]);
    w.remember("check", "v1", RememberedOutcome::Advance { note: None });
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    assert_eq!(w.start_count(), 1);
    w.answer(park_verdict());
    w.complete(&run);
    w.poll(&runner);
    w.parked_with_run(a, &run);
    assert_eq!(w.stored(), Some(("v2".into(), park_outcome(), Some(run))));
    assert!(w.reused().is_empty());
}

#[test]
fn no_fingerprint_runs_the_phase_and_stores_nothing() {
    let w = world(1);
    let a = w.ticket(&["check"]);
    w.input(a, &[]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.answer(park_verdict());
    w.complete(&run);
    w.poll(&runner);
    assert_eq!(w.stored(), None);

    // Not a remembered park, so a fingerprint later doesn't undo it.
    w.input(a, &["v1"]);
    w.poll(&runner);
    w.parked_with_run(a, &run);
    assert_eq!(w.start_count(), 1);
}

#[test]
fn a_subject_queued_again_reuses_its_result_with_a_new_runner() {
    let w = world(1);
    let a = w.ticket(&["check"]);
    let first = w.runner();
    let (run, _) = w.start_phase(&first, a);
    w.complete(&run);
    w.poll(&first);
    assert!(w.item(a).is_done());
    assert!(w.queue.remove(&a).expect("remove"));
    first.shutdown(w.clock.now()).expect("shutdown");

    let b = w.ticket(&["check"]);
    let second = w.runner();
    w.poll(&second);
    assert!(w.item(b).is_done());
    assert_eq!(w.start_count(), 1);
    assert_eq!(w.reused(), [Some(run)]);
}

#[test]
fn an_advance_verdicts_note_is_stored_and_a_reuse_leaves_it() {
    let w = world(1);
    let a = w.ticket(&["check"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.answer(noted_verdict());
    w.complete(&run);
    w.poll(&runner);
    assert!(w.item(a).is_done());
    let read = || w.queue.remembered(TICKET, &"check".into());
    let stored = read().expect("remembered").expect("stored");
    assert_eq!(stored.outcome, noted_outcome());
    assert_eq!(stored.run_id, Some(run));

    assert!(w.queue.remove(&a).expect("remove"));
    w.clock.advance(5);
    let b = w.ticket(&["check"]);
    w.clear_events();
    assert!(w.poll(&runner).started.is_empty());
    assert!(w.item(b).is_done());
    assert_eq!(w.start_count(), 1);
    let events = w.host.events.lock().unwrap();
    assert!(events.iter().any(|event| matches!(
        event,
        QueueEvent::PhaseReused { outcome, .. } if *outcome == noted_outcome()
    )));
    assert_eq!(read().expect("remembered"), Some(stored), "unchanged");
}

#[test]
fn a_default_verdict_on_a_completed_run_stores_no_note() {
    let w = world(1);
    let a = w.ticket(&["check"]);
    w.remember("check", "v0", noted_outcome());
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.answer(RunVerdict::Default);
    w.complete(&run);
    w.poll(&runner);
    assert!(w.item(a).is_done());
    let advance = RememberedOutcome::Advance { note: None };
    assert_eq!(w.stored(), Some(("v1".into(), advance, Some(run))));
}

#[test]
fn a_note_on_a_phase_that_is_not_remembered_is_ignored() {
    let w = world(1);
    let a = w.ticket(&["run", "finish"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.answer(noted_verdict());
    w.complete(&run);
    w.poll(&runner);
    let item = w.item(a);
    assert_eq!(item.current_phase().map(|p| p.as_str()), Some("finish"));
    let stored = w.queue.remembered(TICKET, &"run".into());
    assert_eq!(stored.expect("remembered"), None);
}

#[test]
fn an_unremembered_advance_stores_nothing_and_the_same_input_runs_again() {
    let w = world(1);
    let a = w.ticket(&["check", "run"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.answer(RunVerdict::Advance {
        note: Some(NOTE.into()),
        remember: false,
    });
    w.complete(&run);
    assert_eq!(w.poll(&runner).advanced, 1);
    let item = w.item(a);
    assert_eq!(item.current_phase().map(|p| p.as_str()), Some("run"));
    assert!(item.attempts.is_empty() && !item.is_parked());
    assert_eq!(w.stored(), None);

    assert!(w.queue.remove(&a).expect("remove"));
    let started = w.start_count();
    let b = w.ticket(&["check", "run"]);
    let (again, _) = w.start_phase(&runner, b);
    assert_ne!(again, run);
    assert_eq!(w.start_count(), started + 1);
    assert_eq!(w.start_of(&again).launch.workflow, "check-ticket");
    assert!(w.reused().is_empty());
}

#[test]
fn an_unremembered_advance_leaves_an_earlier_result_as_it_was() {
    let w = world(1);
    let a = w.ticket(&["check"]);
    w.remember("check", "v0", noted_outcome());
    let before = w.stored_result();
    assert!(before.is_some());
    w.clock.advance(5);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.answer(RunVerdict::advance_unremembered());
    w.complete(&run);
    w.poll(&runner);
    assert!(w.item(a).is_done());
    assert_eq!(w.stored_result(), before);
}

#[test]
fn an_unremembered_advance_after_a_persons_retry_leaves_the_stored_park() {
    let w = world(1);
    let a = w.ticket(&["check"]);
    w.remember("check", "v1", park_outcome());
    let before = w.stored_result();
    assert!(before.is_some());
    w.clock.advance(5);
    let runner = w.runner();
    w.poll(&runner);
    assert!(w.item(a).is_parked());

    w.retry(a, RetryOption::RunPhaseAgain);
    let (run, _) = w.start_phase(&runner, a);
    w.answer(RunVerdict::advance_unremembered());
    w.complete(&run);
    w.poll(&runner);
    assert!(w.item(a).is_done());
    assert_eq!(w.stored_result(), before);
}

#[test]
fn an_unremembered_advance_changes_nothing_in_a_phase_that_is_not_remembered() {
    for verdict in [RunVerdict::advance(), RunVerdict::advance_unremembered()] {
        let case = format!("{verdict:?}");
        let w = world(1);
        let a = w.ticket(&["run", "finish"]);
        let runner = w.runner();
        let (run, _) = w.start_phase(&runner, a);
        w.answer(verdict);
        w.complete(&run);
        assert_eq!(w.poll(&runner).advanced, 1, "{case}");
        let item = w.item(a);
        assert_eq!(
            item.current_phase().map(|p| p.as_str()),
            Some("finish"),
            "{case}"
        );
        assert!(item.attempts.is_empty() && !item.is_parked(), "{case}");
        let stored = w.queue.remembered(TICKET, &"run".into());
        assert_eq!(stored.expect("remembered"), None, "{case}");
    }
}

#[test]
fn a_parked_item_is_checked_again_only_when_its_fingerprint_changes() {
    let w = world(1);
    let a = w.ticket(&["check"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.answer(park_verdict());
    w.complete(&run);
    w.poll(&runner);
    w.parked_with_run(a, &run);
    w.clear_events();

    // Unchanged, no fingerprint, and an error: still parked, with no event.
    w.poll(&runner);
    w.input(a, &[]);
    w.poll(&runner);
    w.input(a, &["v2"]);
    w.fail_host("fingerprint");
    w.poll(&runner);
    w.parked_with_run(a, &run);
    assert!(w.events().is_empty(), "{:?}", w.events());

    w.heal_host();
    let started = w.poll(&runner).started;
    let again = w.run_of(a);
    assert_eq!(started, vec![again.clone()]);
    assert_ne!(again, run);
    assert!(w.item(a).attempts.is_empty());
    assert_eq!(w.events()[0], "queue.phase_rechecked");
    assert_eq!(w.count("queue.phase_rechecked"), 1);

    w.engine_takes(&again);
    w.answer(RunVerdict::Default);
    w.complete(&again);
    w.poll(&runner);
    assert!(w.item(a).is_done());
    let advance = RememberedOutcome::Advance { note: None };
    assert_eq!(w.stored(), Some(("v2".into(), advance, Some(again))));
}

#[test]
fn a_reused_park_is_checked_again_too() {
    let w = world(1);
    let a = w.ticket(&["check"]);
    w.remember("check", "v1", park_outcome());
    let runner = w.runner();
    w.poll(&runner);
    assert!(w.item(a).is_parked());

    w.input(a, &["v2"]);
    assert_eq!(w.poll(&runner).started, vec![w.run_of(a)]);
    assert_eq!(w.count("queue.phase_rechecked"), 1);
}

#[test]
fn a_persons_retry_runs_the_phase_even_when_the_result_matches() {
    for option in [RetryOption::RunPhaseAgain, RetryOption::StartOver] {
        let w = world(1);
        let a = w.ticket(&["check"]);
        w.remember("check", "v1", park_outcome());
        let runner = w.runner();
        w.poll(&runner);
        assert!(w.item(a).is_parked());

        w.retry(a, option);
        let (run, _) = w.start_phase(&runner, a);
        assert_eq!(w.start_count(), 1);
        w.complete(&run);
        w.poll(&runner);
        assert!(w.item(a).is_done());
        let advance = RememberedOutcome::Advance { note: None };
        assert_eq!(w.stored(), Some(("v1".into(), advance, Some(run))));
    }
}

#[test]
fn a_retry_forces_only_the_phase_it_lands_on() {
    let phases = Phases::new(vec![
        PhaseDef::new("check", "check-ticket", "check").remembered(),
        PhaseDef::new("run", "ticket-to-pr", "agent").remembered(),
    ])
    .expect("valid phases");
    let w = world_with(1, phases);
    let a = w.ticket(&["check", "run"]);
    w.remember("check", "v1", park_outcome());
    w.remember("run", "v1", RememberedOutcome::Advance { note: None });
    let runner = w.runner();
    w.poll(&runner);
    w.retry(a, RetryOption::StartOver);
    let (check, _) = w.start_phase(&runner, a);
    w.complete(&check);
    w.poll(&runner);
    w.poll(&runner);
    assert!(w.item(a).is_done());
    assert_eq!(w.start_count(), 1, "only the check ran");
}

#[test]
fn a_forced_run_that_fails_below_the_cap_runs_again() {
    let w = world(1);
    let a = w.enqueue_item(NewItem::new(Value::Null, plan(&["check"])).with_max_attempts(2));
    w.input(a, &["v1"]);
    w.remember("check", "v1", park_outcome());
    let runner = w.runner();
    w.poll(&runner);
    w.retry(a, RetryOption::RunPhaseAgain);
    let (run, _) = w.start_phase(&runner, a);
    w.fail(&run);
    w.poll(&runner);
    assert_eq!(w.item(a).attempts.len(), 1);
    assert_eq!(w.poll(&runner).started, vec![w.run_of(a)]);
    assert_ne!(w.run_of(a), run);
    assert_eq!(w.reused().len(), 1, "only before the retry");
}

#[test]
fn other_endings_store_nothing_and_their_parks_stay() {
    let unremembered = RunVerdict::advance_unremembered;
    for (verdict, status) in [
        (fail_verdict(), WorkflowRunStatus::Completed),
        (RunVerdict::Wait, WorkflowRunStatus::Completed),
        (RunVerdict::Default, WorkflowRunStatus::Failed),
        (RunVerdict::Default, WorkflowRunStatus::Cancelled),
        (RunVerdict::Default, WorkflowRunStatus::Stopped),
        (noted_verdict(), WorkflowRunStatus::Failed),
        (park_verdict(), WorkflowRunStatus::Failed),
        (park_verdict(), WorkflowRunStatus::Cancelled),
        (noted_verdict(), WorkflowRunStatus::Stopped),
        (park_verdict(), WorkflowRunStatus::Stopped),
        (unremembered(), WorkflowRunStatus::Failed),
        (unremembered(), WorkflowRunStatus::Cancelled),
        (unremembered(), WorkflowRunStatus::Stopped),
    ] {
        let case = format!("{verdict:?} on {status}");
        let w = world(1);
        let a = w.ticket(&["check"]);
        let runner = w.runner();
        let (run, _) = w.start_phase(&runner, a);
        w.answer(verdict);
        w.end_run(&run, status, None);
        w.poll(&runner);
        assert_eq!(w.stored(), None, "{case}");
        let parked = w.item(a).is_parked();

        w.input(a, &["v2"]);
        w.poll(&runner);
        assert_eq!(w.item(a).is_parked(), parked, "{case}");
        assert_eq!(w.count("queue.phase_rechecked"), 0, "{case}");
        assert_eq!(w.start_count(), 1, "{case}");
    }
}

#[test]
fn a_missing_run_stores_nothing_and_its_park_stays() {
    for (verdict, parks) in [
        (noted_verdict(), false),
        (RunVerdict::advance_unremembered(), false),
        (park_verdict(), true),
    ] {
        let w = world(1);
        let a = w.ticket(&["check"]);
        let runner = w.runner();
        w.start_phase(&runner, a);
        w.lose_run(a);
        w.answer(verdict);
        w.poll(&runner);
        assert_eq!(w.missing_asked(), 1);
        assert_eq!(w.stored(), None);
        assert_eq!(w.item(a).is_parked(), parks);
        assert_eq!(w.item(a).is_done(), !parks);

        w.input(a, &["v2"]);
        w.poll(&runner);
        assert_eq!(w.item(a).is_parked(), parks);
        assert_eq!(w.count("queue.phase_rechecked"), 0);
        assert_eq!(w.start_count(), 1);
    }
}

#[test]
fn an_input_that_changes_during_the_run_is_checked_again() {
    let w = world(1);
    let a = w.ticket(&["check"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.input(a, &["v2"]);
    w.answer(park_verdict());
    w.complete(&run);
    w.poll(&runner);
    let stored = ("v1".to_string(), park_outcome(), Some(run.clone()));
    assert_eq!(w.stored(), Some(stored), "what the run's start saw");
    w.parked_with_run(a, &run);

    assert_eq!(w.poll(&runner).started, vec![w.run_of(a)]);
    assert_ne!(w.run_of(a), run);
}

#[test]
fn a_run_a_person_resumes_keeps_its_start_fingerprint() {
    for after_another in [false, true] {
        let w = world(1);
        let a = w.ticket(&["check"]);
        let runner = w.runner();
        let (run, engine) = w.start_phase(&runner, a);
        w.fail(&run);
        w.poll(&runner);
        assert!(w.item(a).is_parked());
        w.input(a, &["v2"]);

        let resume = RetryOption::ResumeFrom {
            run_id: run.clone(),
            step: None,
        };
        if after_another {
            let other = w.enqueue(&["finish"]);
            let mut held = w.item(a);
            held.retry_after(
                resume,
                other,
                |id| Ok(w.queue.get(id)?.map(|i| AfterTarget::of(&i))),
                w.clock.now(),
            )
            .expect("retry_after");
            w.update(&held);
            let mut done = w.item(other);
            done.close_as_done(w.clock.now()).expect("close");
            w.update(&done);
            // Releases the hold; the next poll starts the phase.
            w.poll(&runner);
        } else {
            w.retry(a, resume);
        }
        assert_eq!(w.poll(&runner).started, vec![run.clone()]);
        assert_eq!(w.resumes().len(), 1);

        w.reopen(&run, &engine);
        w.complete(&run);
        w.poll(&runner);
        assert!(w.item(a).is_done());
        let advance = RememberedOutcome::Advance { note: None };
        assert_eq!(w.stored(), Some(("v1".into(), advance, Some(run))));
    }
}

#[test]
fn a_fingerprint_error_holds_the_item_and_lets_later_ones_start() {
    let w = world(1);
    let a = w.ticket(&["check"]);
    let b = w.enqueue(&["check"]);
    w.fail_transiently("fingerprint", a);
    let runner = w.runner();
    assert_eq!(w.poll(&runner).started, vec![w.run_of(b)]);
    w.assert_untouched(a, "check");
    let holds = runner.start_holds();
    assert_eq!(holds.len(), 1);
    assert_eq!((holds[0].item, holds[0].phase.as_str()), (a, "check"));
    assert!(holds[0].reason.contains("fingerprint timed out"));

    w.heal_host();
    let run_b = w.run_of(b);
    w.engine_takes(&run_b);
    w.complete(&run_b);
    assert_eq!(w.poll(&runner).started, vec![w.run_of(a)]);
    assert!(runner.start_holds().is_empty());
}

#[test]
fn a_result_that_cannot_be_read_holds_only_its_item() {
    let w = world(1);
    let a = w.ticket(&["check"]);
    let b = w.enqueue(&["check"]);
    let queue = Arc::new(StaleQueue {
        inner: Arc::clone(&w.queue),
        stale: AtomicBool::new(false),
        unreadable: AtomicBool::new(true),
        lists: AtomicUsize::new(0),
        renew_fails: AtomicBool::new(false),
        renew_rejects: AtomicBool::new(false),
    });
    let runner = Runner::start(
        RunnerStores {
            queue: Arc::clone(&queue) as Arc<dyn QueueStore>,
            ..w.stores()
        },
        Arc::clone(&w.host),
        RunnerInfo::new("test host"),
        config(),
        w.clock.now(),
    )
    .expect("start");
    // `b` has no fingerprint, so nothing is read for it.
    assert_eq!(w.poll(&runner).started, vec![w.run_of(b)]);
    w.assert_untouched(a, "check");
    assert!(runner.start_holds()[0].reason.contains("unreadable result"));
}

#[test]
fn a_result_found_just_before_the_claim_is_reused() {
    let w = world(1);
    let a = w.ticket(&["check"]);
    // The input changes back between lining up and the claim.
    w.input(a, &["v1", "v2"]);
    w.remember("check", "v2", RememberedOutcome::Advance { note: None });
    let runner = w.runner();
    assert!(w.poll(&runner).started.is_empty());
    assert!(w.item(a).is_done());
    assert_eq!(w.count("pool.waiting"), 1);
    assert_eq!(w.count("queue.claim_started"), 0);
    assert!(w.waiters("check").is_empty() && w.places("check").is_empty());
}

#[test]
fn a_reuse_leaves_the_line_and_gives_an_interrupted_start_back() {
    for interrupted in [false, true] {
        let w = world(1);
        let other = w.occupy("check", "outside-run");
        let a = w.ticket(&["check"]);
        let runner = w.runner();
        w.poll(&runner);
        assert!(is_item(&w.waiters("check")[0], a));
        if interrupted {
            assert!(w.pools.release(&other).expect("release").is_applied());
            // What a runner that crashed before it recorded the run leaves.
            let claimant = Claimant::agent(RUNNER_CLAIMANT);
            let lease = Duration::seconds(600);
            let claimed = w.queue.claim(&a, &claimant, lease, w.clock.now());
            assert!(claimed.expect("claim").into_granted().is_some());
            w.pools
                .acquire(
                    &PoolKey::new("check"),
                    &Holder::queue_item(a.to_string(), "check"),
                    0,
                    lease,
                    w.clock.now(),
                )
                .expect("acquire")
                .expect("the pool has room");
        }

        w.remember("check", "v1", park_outcome());
        assert!(w.poll(&runner).started.is_empty());
        let item = w.item(a);
        assert!(item.is_parked() && item.claim.is_none());
        assert!(item.attempts.is_empty());
        assert!(w.waiters("check").is_empty());
        assert!(w.holders("check").iter().all(|h| !is_item(h, a)));
    }
}

#[test]
fn a_pause_holds_a_reuse_but_not_the_check_of_a_parked_item() {
    let w = world(1);
    let a = w.ticket(&["check"]);
    w.remember("check", "v1", park_outcome());
    w.pause(PauseAllow::Nothing);
    let runner = w.runner();
    w.poll(&runner);
    assert!(!w.item(a).is_parked());
    w.unpause();
    w.poll(&runner);
    assert!(w.item(a).is_parked());

    w.pause(PauseAllow::Nothing);
    w.input(a, &["v2"]);
    assert!(w.poll(&runner).started.is_empty());
    w.assert_untouched(a, "check");
    assert_eq!(w.count("queue.phase_rechecked"), 1);
}

// ---------------------------------------------------------------------------
// An item's own pool
// ---------------------------------------------------------------------------

impl World {
    /// The host answers `pool` for the item in `phase`.
    fn choose_pool(&self, id: ItemId, phase: &str, pool: &str) {
        self.host
            .pools
            .lock()
            .unwrap()
            .insert((id, phase.into()), PoolKey::new(pool));
    }

    /// An item of one phase, whose pool for it is `pool`.
    fn enqueue_in(&self, phase: &str, pool: &str) -> ItemId {
        let id = self.enqueue(&[phase]);
        self.choose_pool(id, phase, pool);
        id
    }

    /// The run waits at a gate for a person, and its engine ends.
    fn wait_at_gate(&self, run: &str, engine: &Engine) {
        let gate = GateWait {
            run_id: run.to_string(),
            step_id: None,
            gate_name: "approve".into(),
            kind: GateKind::HumanApproval,
            prompt: None,
            options: vec![],
            approvals_needed: None,
            since: self.clock.now().to_rfc3339(),
        };
        assert!(self
            .runs
            .set_run_waiting(
                run,
                &engine.token,
                engine.generation,
                &WaitingOn::Person(gate)
            )
            .expect("set_run_waiting"));
        assert!(self
            .runs
            .release_lease(run, &engine.token, engine.generation)
            .expect("release_lease"));
    }

    /// The pools named by the `pool.waiting` and `pool.granted` events of the item.
    fn pools_announced(&self, id: ItemId) -> Vec<(&'static str, String)> {
        self.host
            .events
            .lock()
            .unwrap()
            .iter()
            .filter_map(|event| match event {
                QueueEvent::PoolWaiting { pool, item, .. }
                | QueueEvent::PoolGranted { pool, item, .. }
                    if *item == Some(id) =>
                {
                    Some((event.name(), pool.to_string()))
                }
                _ => None,
            })
            .collect()
    }
}

#[test]
fn items_with_different_pools_run_the_same_phase_at_once() {
    let w = world(1);
    let a = w.enqueue_in("finish", "merge:a");
    let b = w.enqueue_in("finish", "merge:b");
    let runner = w.runner();
    assert_eq!(w.poll(&runner).started.len(), 2);
    assert!(is_item(&w.holders("merge:a")[0], a));
    assert!(is_item(&w.holders("merge:b")[0], b));
    assert!(w.places("merge:main").is_empty());
}

#[test]
fn items_with_the_same_pool_run_one_after_the_other_in_queue_order() {
    let w = world(1);
    let a = w.enqueue_in("finish", "merge:a");
    let b = w.enqueue_in("finish", "merge:a");
    let runner = w.runner();
    assert_eq!(w.poll(&runner).started, vec![w.run_of(a)]);
    assert_eq!(w.step_of(b), Some(PhaseStep::Waiting));
    assert!(is_item(&w.waiters("merge:a")[0], b));

    let run = w.run_of(a);
    w.engine_takes(&run);
    w.complete(&run);
    w.poll(&runner);
    assert_eq!(w.poll(&runner).started, vec![w.run_of(b)]);
    let expected = vec![
        ("pool.waiting", "merge:a".to_string()),
        ("pool.granted", "merge:a".to_string()),
    ];
    assert_eq!(w.pools_announced(a), expected);
    assert_eq!(w.pools_announced(b), expected);
}

#[test]
fn an_admission_hold_on_one_key_does_not_hold_another() {
    let w = world(1);
    let a = w.enqueue_in("run", "agent:a");
    let b = w.enqueue_in("run", "agent:b");
    w.refuse_admission("agent:a", 60);
    let runner = w.runner();
    assert_eq!(w.poll(&runner).started, vec![w.run_of(b)]);
    assert_eq!(w.step_of(a), Some(PhaseStep::Waiting));
    let held: Vec<PoolKey> = runner.holds().into_iter().map(|h| h.pool).collect();
    assert_eq!(held, vec![PoolKey::new("agent:a")]);
}

#[test]
fn a_gated_items_place_keeps_its_key_until_the_phase_ends() {
    // With a steady answer, and with one that changes during the phase.
    for later in ["merge:a", "merge:b"] {
        let w = world(1);
        let a = w.enqueue_in("finish", "merge:a");
        let runner = w.runner();
        let (run, engine) = w.start_phase(&runner, a);
        w.wait_at_gate(&run, &engine);
        w.choose_pool(a, "finish", later);

        // Past the lease the place was taken with.
        for _ in 0..4 {
            w.clock.advance(60);
            w.poll(&runner);
            assert!(matches!(w.step_of(a), Some(PhaseStep::Gated { .. })));
            let holders = w.holders("merge:a");
            assert!(holders.len() == 1 && is_item(&holders[0], a), "{holders:?}");
            assert!(w.places("merge:b").is_empty());
        }

        w.complete(&run);
        w.poll(&runner);
        assert!(w.item(a).is_done());
        assert!(w.places("merge:a").is_empty());
    }
}

#[test]
fn an_item_in_line_moves_when_its_pool_changes() {
    let w = world(1);
    w.occupy("merge:a", "outside-a");
    w.occupy("merge:b", "outside-b");
    let a = w.enqueue_in("finish", "merge:a");
    let runner = w.runner();
    w.poll(&runner);
    assert!(is_item(&w.waiters("merge:a")[0], a));

    w.choose_pool(a, "finish", "merge:b");
    w.poll(&runner);
    assert!(w.waiters("merge:a").is_empty());
    assert!(is_item(&w.waiters("merge:b")[0], a));
}

#[test]
fn an_interrupted_start_goes_on_with_the_place_it_took() {
    let w = world(1);
    let a = w.enqueue_in("run", "agent:a");
    // What a runner that crashed before it recorded the run leaves.
    w.pools
        .acquire(
            &PoolKey::new("agent:a"),
            &Holder::queue_item(a.to_string(), "run"),
            0,
            Duration::seconds(600),
            w.clock.now(),
        )
        .expect("acquire")
        .expect("the pool has room");
    w.choose_pool(a, "run", "agent:b");
    w.poll(&w.runner());
    let start = w.start_of(&w.run_of(a));
    assert_eq!(
        start.start_place.expect("a start place").pool,
        PoolKey::new("agent:a")
    );
    assert_eq!(start.agent_pool, Some(PoolKey::new("agent:a")));
    assert!(w.places("agent:b").is_empty());
}

#[test]
fn an_agent_phase_in_the_items_pool_is_admitted_and_its_suspended_run_granted_again() {
    let key = PoolKey::new("agent:a");
    // The suspended run is granted by the runner that started it, or by a new one.
    for restarted in [false, true] {
        let w = world(1);
        let a = w.enqueue_in("run", "agent:a");
        w.refuse_admission("agent:a", 30);
        let mut runner = w.runner();
        assert!(w.poll(&runner).started.is_empty());
        assert_eq!(runner.holds()[0].pool, key);

        w.host.admission.lock().unwrap().clear();
        w.clock.advance(31);
        let (run, engine) = w.start_phase(&runner, a);
        let start = w.start_of(&run);
        assert_eq!(start.start_place.expect("a start place").pool, key);
        assert_eq!(start.agent_pool, Some(key.clone()));

        w.release_run_places(&run);
        let other = w.occupy("agent:a", "outside-run");
        w.suspend(&run, &engine, "agent:a", "review");
        assert!(w.pools.release(&other).expect("release").is_applied());
        if restarted {
            runner.shutdown(w.clock.now()).expect("shutdown");
            runner = w.runner();
        }
        w.refuse_admission("agent:a", 30);
        assert!(w.poll(&runner).resumed.is_empty());
        assert_eq!(runner.holds()[0].pool, key);

        w.host.admission.lock().unwrap().clear();
        w.clock.advance(31);
        assert_eq!(w.poll(&runner).resumed, vec![run.clone()]);
        let (_, resume) = w.resumes().pop().expect("a resume");
        assert_eq!(resume.agent_pool, Some(key.clone()));
        assert_eq!(resume.reason, ResumeReason::Granted { pool: key.clone() });
        assert!(is_run(&w.holders("agent:a")[0], &run));
    }
}

#[test]
fn a_dead_run_is_admitted_in_its_items_pool() {
    let w = world(1);
    let a = w.enqueue_in("run", "agent:a");
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    run_dies(&w);
    w.refuse_admission("agent:a", 100);
    assert!(w.poll(&runner).resumed_dead.is_empty());
    assert_eq!(runner.holds()[0].pool, PoolKey::new("agent:a"));

    w.host.admission.lock().unwrap().clear();
    w.clock.advance(101);
    assert_eq!(w.poll(&runner).resumed_dead, vec![run]);
    assert_eq!(w.resumes()[0].1.agent_pool, Some(PoolKey::new("agent:a")));
}

#[test]
fn wait_for_names_the_items_pool_and_its_place_in_line() {
    let w = world(1);
    let key = PoolKey::new("merge:a");
    w.enqueue_in("finish", "merge:a");
    let b = w.enqueue_in("finish", "merge:a");
    let wait = || {
        let statuses = w.pools.status(w.clock.now()).expect("status");
        let facts = WaitFacts {
            pool_line: runkon_queue::pool_line(&statuses, &key, &b),
            ..WaitFacts::default()
        };
        runkon_queue::wait_for(&w.item(b), &facts, w.clock.now())
    };
    let slot = |place_in_line| {
        Some(Wait::Slot {
            pool: key.clone(),
            place_in_line,
        })
    };
    assert_eq!(wait(), slot(None), "nobody uses the pool yet");
    w.poll(&w.runner());
    assert_eq!(wait(), slot(Some(1)));
}

// The only test in which lining an item up meets an error from `pool`: the warning is
// logged only under its subscriber, so no parallel test can register the log call as
// disabled first.
#[test]
fn an_error_from_pool_is_logged_and_holds_only_that_item() {
    let warnings = Warnings::default();
    tracing::subscriber::with_default(warnings.clone(), || {
        let w = world(1);
        let other = w.occupy("agent", "outside-run");
        let a = w.enqueue(&["run"]);
        let b = w.enqueue(&["run"]);
        let runner = w.runner();
        w.poll(&runner);
        assert!(is_item(&w.waiters("agent")[0], a));
        // What an interrupted start leaves.
        let claimant = Claimant::agent(RUNNER_CLAIMANT);
        let lease = Duration::seconds(600);
        let claimed = w.queue.claim(&a, &claimant, lease, w.clock.now());
        assert!(claimed.expect("claim").into_granted().is_some());
        assert!(w.pools.release(&other).expect("release").is_applied());

        w.fail_transiently("pool", a);
        assert_eq!(w.poll(&runner).started, vec![w.run_of(b)]);
        w.assert_untouched(a, "agent");
        let run_b = w.run_of(b);
        w.engine_takes(&run_b);
        w.complete(&run_b);
        assert!(w.poll(&runner).started.is_empty());
        w.assert_untouched(a, "agent");

        let logged = warnings.0.lock().unwrap().clone();
        assert_eq!(logged.len(), 2, "one per poll: {logged:?}");
        assert!(
            logged
                .iter()
                .all(|m| m.contains(&a.to_string()) && m.contains("pool timed out")),
            "{logged:?}"
        );
        let holds = runner.start_holds();
        assert_eq!(holds.len(), 1);
        assert_eq!(holds[0].item, a);
        assert!(holds[0].reason.contains("pool timed out"), "{holds:?}");

        w.heal_host();
        assert_eq!(w.poll(&runner).started, vec![w.run_of(a)]);
        assert!(w.item(a).attempts.is_empty());
        assert!(runner.start_holds().is_empty());
    });
}

#[test]
fn an_error_from_pool_holds_a_suspended_run_but_not_those_behind_it() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (run_a, engine) = w.start_phase(&runner, a);
    w.release_run_places(&run_a);
    let other = w.occupy("agent", "outside-run");
    w.suspend(&run_a, &engine, "agent", "review");
    let b = w.enqueue(&["run"]);
    w.poll(&runner);
    assert!(is_run(&w.waiters("agent")[0], &run_a), "a's run is first");

    w.fail_transiently("pool", a);
    assert!(w.pools.release(&other).expect("release").is_applied());
    let report = w.poll(&runner);
    assert_eq!(report.started, vec![w.run_of(b)]);
    assert!(report.resumed.is_empty());
    w.poll(&runner);
    assert!(w.waiters("agent").is_empty(), "out of line until it heals");

    let run_b = w.run_of(b);
    w.engine_takes(&run_b);
    w.complete(&run_b);
    w.heal_host();
    assert_eq!(w.poll(&runner).resumed, vec![run_a]);
    assert!(w.item(a).attempts.is_empty());
}

#[test]
fn an_error_from_pool_uses_up_no_resume_of_a_dead_run() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    run_dies(&w);
    w.fail_transiently("pool", a);
    assert!(w.poll(&runner).resumed_dead.is_empty());
    assert_eq!(w.queue.run_resumes(&run).unwrap(), 0);
    assert_eq!(w.status(&run), WorkflowRunStatus::NeedsResume);

    w.heal_host();
    assert_eq!(w.poll(&runner).resumed_dead, vec![run]);
}

#[test]
fn an_error_from_pool_does_not_keep_a_dead_run_from_being_given_up() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner_with(RunnerConfig {
        max_resumes: 0,
        ..config()
    });
    let (run, _) = w.start_phase(&runner, a);
    run_dies(&w);
    w.fail_transiently("pool", a);
    assert_eq!(w.poll(&runner).failed_dead, vec![run.clone()]);
    assert_eq!(w.status(&run), WorkflowRunStatus::Failed);
    let item = w.item(a);
    let reason = &item.park.as_ref().expect("parked").reason;
    assert!(matches!(reason, ParkReason::RunDied { .. }), "{reason:?}");
}

#[test]
fn a_pattern_in_extra_agent_pools_covers_its_keys() {
    let w = world(1);
    let runner = w.runner_with(RunnerConfig {
        extra_agent_pools: vec![PoolKey::new("agent:*")],
        ..config()
    });
    let other = w.occupy("agent:x", "outside-run");
    let run = w.manual_run();
    let engine = w.engine_takes(&run);
    w.suspend(&run, &engine, "agent:x", "review");
    assert!(w.pools.release(&other).expect("release").is_applied());
    w.refuse_admission("agent:x", 30);

    w.poll(&runner);
    assert!(w.resumes().is_empty());
    assert_eq!(runner.holds()[0].pool, PoolKey::new("agent:x"));

    w.host.admission.lock().unwrap().clear();
    w.clock.advance(31);
    assert_eq!(w.poll(&runner).resumed, vec![run]);
}

// ---------------------------------------------------------------------------
// Deaths of a run that waits for a person
// ---------------------------------------------------------------------------

impl World {
    /// The run waits at a gate of `kind`, and its engine keeps polling there, with its lease.
    fn stay_at_gate(&self, run: &str, engine: &Engine, kind: GateKind) {
        let gate = GateWait {
            run_id: run.to_string(),
            step_id: None,
            gate_name: "approve".into(),
            kind,
            prompt: None,
            options: vec![],
            approvals_needed: None,
            since: self.clock.now().to_rfc3339(),
        };
        assert!(self
            .runs
            .set_run_waiting(
                run,
                &engine.token,
                engine.generation,
                &WaitingOn::for_gate(gate)
            )
            .expect("set_run_waiting"));
    }

    fn stay_at_persons_gate(&self, run: &str, engine: &Engine) {
        self.stay_at_gate(run, engine, GateKind::HumanApproval);
    }

    /// A waiting step row for the run's gate, for a person to answer; returns its id.
    fn gate_row(&self, run: &str, engine: &Engine) -> String {
        self.gate_row_of(run, engine, "approve", 0)
    }

    /// A waiting gate row for the step `name` in its round `iteration`; returns its id.
    fn gate_row_of(&self, run: &str, engine: &Engine, name: &str, iteration: i64) -> String {
        let now = self.clock.now();
        let step = self
            .runs
            .insert_step(
                NewStep {
                    generation: engine.generation,
                    workflow_run_id: run.to_string(),
                    step_name: name.into(),
                    role: "gate".into(),
                    can_commit: false,
                    position: 0,
                    iteration,
                    retry_count: None,
                    gate: Some(GateStepInfo {
                        gate_type: GateKind::HumanApproval,
                        prompt: None,
                        timeout_secs: None,
                        options: vec![],
                    }),
                    script: None,
                },
                now,
            )
            .expect("insert_step");
        let waiting = StepUpdate::new(engine.generation, WorkflowStepStatus::Waiting);
        self.runs
            .update_step(&step, waiting, now)
            .expect("update_step");
        step
    }

    /// A person approves the gate, and the engine goes on with the run.
    fn answer_gate(&self, step: &str, run: &str, engine: &Engine) {
        assert_eq!(
            self.runs
                .approve_gate(run, step, "a person", None, None, self.clock.now())
                .expect("approve_gate"),
            GateAnswer::Recorded
        );
        assert!(self
            .runs
            .clear_run_waiting(run, &engine.token, engine.generation)
            .expect("clear_run_waiting"));
    }

    /// A run nested in `parent`.
    fn child_of(&self, parent: &str) -> String {
        self.runs
            .create_run(
                NewRun {
                    workflow_name: "child".into(),
                    parent_run_id: parent.to_string(),
                    dry_run: false,
                    trigger: "test".into(),
                    definition_snapshot: None,
                    parent_workflow_run_id: Some(parent.to_string()),
                },
                self.clock.now(),
            )
            .expect("create child")
            .id
    }

    /// The engine renews its lease on the run.
    fn renew_lease(&self, run: &str, engine: &Engine) {
        assert_eq!(
            self.runs
                .acquire_lease(run, &engine.token, RUN_TTL, self.clock.now())
                .expect("acquire_lease"),
            Some(engine.generation)
        );
    }

    /// The run's counted resumes.
    fn counted(&self, run: &str) -> u32 {
        self.queue.run_resumes(run).expect("run_resumes")
    }

    fn gate_death(&self, run: &str) -> Option<GateDeath> {
        self.queue.gate_death(run).expect("gate_death")
    }

    /// The item is parked because its run died; returns the resumes and the last error.
    fn died(&self, id: ItemId) -> (u32, Option<String>) {
        match self.item(id).park.expect("parked").reason {
            ParkReason::RunDied {
                resumes,
                last_error,
                ..
            } => (resumes, last_error),
            other => panic!("parked for {other:?}"),
        }
    }
}

#[test]
fn a_run_that_waits_for_a_person_is_resumed_after_every_death() {
    let w = world(1);
    let a = w.enqueue(&["run", "finish"]);
    let runner = w.runner();
    let (run, mut engine) = w.start_phase(&runner, a);
    let step = w.gate_row(&run, &engine);
    w.stay_at_persons_gate(&run, &engine);

    for death in 1..=5 {
        run_dies(&w);
        let report = w.poll(&runner);
        assert_eq!(report.resumed_dead, vec![run.clone()], "death {death}");
        assert!(report.failed_dead.is_empty());
        assert_eq!(w.counted(&run), 0);
        assert_eq!(w.resumes().len(), death);
        engine = w.engine_takes(&run);
        w.stay_at_persons_gate(&run, &engine);
    }
    w.poll(&runner);
    assert!(!w.item(a).is_parked());
    assert_eq!(w.gate_death(&run), None, "seen back at its gate");

    w.answer_gate(&step, &run, &engine);
    w.complete(&run);
    w.poll(&runner);
    assert_eq!(w.item(a).current_phase(), Some(&"finish".into()));
}

#[test]
fn a_gate_in_a_nested_run_counts_as_the_tree_waiting() {
    let w = world(1);
    let a = w.enqueue(&["run", "finish"]);
    let runner = w.runner();
    let (root, _) = w.start_phase(&runner, a);
    let child = w.child_of(&root);
    let mut engine = w.engine_takes(&child);
    let step = w.gate_row(&child, &engine);
    w.stay_at_persons_gate(&child, &engine);

    for death in 1..=5 {
        run_dies(&w);
        let report = w.poll(&runner);
        assert_eq!(report.resumed_dead, vec![root.clone()], "death {death}");
        assert_eq!(w.status(&child), WorkflowRunStatus::NeedsResume);
        assert_eq!(w.counted(&root), 0);
        w.engine_takes(&root);
        engine = w.engine_takes(&child);
        w.stay_at_persons_gate(&child, &engine);
        assert_eq!(w.status(&root), WorkflowRunStatus::Waiting);
    }
    assert_eq!(w.resumes().len(), 5, "only the root is resumed");
    assert!(!w.item(a).is_parked());

    w.answer_gate(&step, &child, &engine);
    w.complete(&child);
    w.complete(&root);
    w.poll(&runner);
    assert_eq!(w.item(a).current_phase(), Some(&"finish".into()));
}

#[test]
fn leases_that_run_out_at_different_polls_are_one_death() {
    for child_first in [true, false] {
        let w = world(1);
        let a = w.enqueue(&["run"]);
        let runner = w.runner();
        let (root, mut root_engine) = w.start_phase(&runner, a);
        let child = w.child_of(&root);
        let mut child_engine = w.engine_takes(&child);

        for death in 1..=5 {
            w.stay_at_persons_gate(&child, &child_engine);
            w.clock.advance(5);
            match child_first {
                true => w.renew_lease(&root, &root_engine),
                false => w.renew_lease(&child, &child_engine),
            }

            w.clock.advance(RUN_TTL - 4);
            assert!(w.poll(&runner).resumed_dead.is_empty());
            for run in [&root, &child] {
                assert_eq!(w.status(run), WorkflowRunStatus::Waiting, "left alone");
            }
            w.clock.advance(5);
            assert_eq!(w.poll(&runner).resumed_dead, vec![root.clone()]);
            assert_eq!(w.resumes().len(), death, "child first: {child_first}");
            assert_eq!(w.counted(&root), 0);

            root_engine = w.engine_takes(&root);
            child_engine = w.engine_takes(&child);
        }
    }
}

#[test]
fn leases_that_run_out_at_different_polls_are_one_death_in_a_step() {
    for child_first in [true, false] {
        let w = world(1);
        let a = w.enqueue(&["run"]);
        let runner = w.runner();
        let (root, mut root_engine) = w.start_phase(&runner, a);
        let child = w.child_of(&root);
        let mut child_engine = w.engine_takes(&child);

        // Three resumes, then the death that gives the run up.
        for death in 1..=4 {
            w.clock.advance(5);
            match child_first {
                true => w.renew_lease(&root, &root_engine),
                false => w.renew_lease(&child, &child_engine),
            }

            w.clock.advance(RUN_TTL - 4);
            let report = w.poll(&runner);
            assert!(report.resumed_dead.is_empty() && report.failed_dead.is_empty());
            for run in [&root, &child] {
                assert_eq!(w.status(run), WorkflowRunStatus::Running, "left alone");
            }
            assert_eq!(w.counted(&root), death - 1, "child first: {child_first}");

            w.clock.advance(5);
            let report = w.poll(&runner);
            if death == 4 {
                assert_eq!(report.failed_dead, vec![root.clone()]);
                break;
            }
            assert_eq!(report.resumed_dead, vec![root.clone()], "death {death}");
            assert!(w.poll(&runner).resumed_dead.is_empty(), "resumed once");
            assert_eq!(w.resumes().len(), death as usize);
            assert_eq!(w.counted(&root), death, "child first: {child_first}");

            root_engine = w.engine_takes(&root);
            child_engine = w.engine_takes(&child);
        }
        assert_eq!(w.resumes().len(), 3, "no fourth resume");
        assert_eq!(w.died(a).0, 3);
    }
}

#[test]
fn a_tree_that_waits_for_its_leases_holds_up_no_other() {
    let w = world(3);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (root, engine) = w.start_phase(&runner, a);
    w.engine_takes(&w.child_of(&root));
    let b = w.enqueue(&["run"]);
    let (alone, _) = w.start_phase(&runner, b);
    w.clock.advance(5);
    w.renew_lease(&root, &engine);
    w.clock.advance(RUN_TTL - 4);
    let c = w.enqueue(&["run"]);

    let report = w.poll(&runner);
    assert_eq!(report.resumed_dead, vec![alone], "the first tree waits");
    assert_eq!(report.started, vec![w.run_of(c)]);

    w.clock.advance(5);
    assert_eq!(w.poll(&runner).resumed_dead, vec![root]);
}

#[test]
fn a_refused_admission_starts_no_second_wait_for_the_leases() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (root, engine) = w.start_phase(&runner, a);
    let child = w.child_of(&root);
    w.engine_takes(&child);

    w.clock.advance(20);
    w.renew_lease(&root, &engine);
    w.clock.advance(RUN_TTL - 19);
    assert!(w.poll(&runner).resumed_dead.is_empty());
    assert_eq!(w.status(&child), WorkflowRunStatus::Running, "left alone");

    // Past the wait, but not admitted.
    w.renew_lease(&root, &engine);
    w.clock.advance(20);
    w.refuse_admission("agent", 5);
    assert!(w.poll(&runner).resumed_dead.is_empty());
    assert_eq!(w.status(&child), WorkflowRunStatus::NeedsResume);
    assert_eq!(w.counted(&root), 0);

    w.host.admission.lock().unwrap().clear();
    w.renew_lease(&root, &engine);
    w.clock.advance(6);
    assert_eq!(w.poll(&runner).resumed_dead, vec![root.clone()]);
    assert_eq!(w.counted(&root), 1);
}

#[test]
fn a_run_that_keeps_its_lease_holds_a_dead_tree_for_one_lease_at_most() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (root, engine) = w.start_phase(&runner, a);
    let child = w.child_of(&root);
    let child_engine = w.engine_takes(&child);
    w.stay_at_persons_gate(&child, &child_engine);

    w.clock.advance(20);
    w.renew_lease(&root, &engine);
    w.clock.advance(RUN_TTL - 19);
    assert!(w.poll(&runner).resumed_dead.is_empty());
    w.renew_lease(&root, &engine);
    // Past the lease the root had when the child was found dead, not past its new one.
    w.clock.advance(20);
    assert_eq!(w.poll(&runner).resumed_dead, vec![root]);
    assert_eq!(w.status(&child), WorkflowRunStatus::NeedsResume);
}

#[test]
fn a_run_at_a_gate_that_cannot_be_resumed_parks_at_the_limit() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    w.stay_at_persons_gate(&run, &engine);
    run_dies(&w);
    w.fail_host("resume_run");

    // The first resume is counted once the second death shows it never started.
    for counted in [0, 2, 3] {
        let report = w.poll(&runner);
        assert!(report.resumed_dead.is_empty() && report.failed_dead.is_empty());
        assert_eq!(w.counted(&run), counted);
        w.clock.advance(11);
    }
    assert_eq!(w.poll(&runner).failed_dead, vec![run.clone()]);
    assert_eq!(w.status(&run), WorkflowRunStatus::Failed);
    let (resumes, last_error) = w.died(a);
    assert_eq!(resumes, 3);
    assert!(last_error.expect("error").contains("resume_run refused"));
}

#[test]
fn a_resumed_run_that_dies_before_its_gate_parks_at_the_limit() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    w.stay_at_persons_gate(&run, &engine);

    for counted in [0, 2, 3] {
        run_dies(&w);
        assert_eq!(w.poll(&runner).resumed_dead, vec![run.clone()]);
        assert_eq!(w.counted(&run), counted);
        w.engine_takes(&run);
    }
    run_dies(&w);
    assert_eq!(w.poll(&runner).failed_dead, vec![run]);
    assert_eq!(w.resumes().len(), 3);
    assert_eq!(w.died(a), (3, None));
}

#[test]
fn deaths_in_a_step_after_an_answered_gate_count() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let step = w.gate_row(&run, &engine);
    w.stay_at_persons_gate(&run, &engine);
    run_dies(&w);
    assert_eq!(w.poll(&runner).resumed_dead, vec![run.clone()]);
    assert_eq!(w.gate_death(&run), Some(GateDeath::Resumed));
    let engine = w.engine_takes(&run);
    w.stay_at_persons_gate(&run, &engine);
    w.poll(&runner);
    w.answer_gate(&step, &run, &engine);

    for resume in 1..=3 {
        run_dies(&w);
        assert_eq!(w.poll(&runner).resumed_dead, vec![run.clone()]);
        assert_eq!(w.counted(&run), resume, "the gate's resume isn't counted");
        w.engine_takes(&run);
    }
    run_dies(&w);
    assert_eq!(w.poll(&runner).failed_dead, vec![run]);
    assert_eq!(w.died(a), (3, None));
}

#[test]
fn a_death_at_a_gate_is_resumed_with_the_count_at_the_limit() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner_with(RunnerConfig {
        max_resumes: 1,
        ..config()
    });
    let (run, _) = w.start_phase(&runner, a);
    run_dies(&w);
    assert_eq!(w.poll(&runner).resumed_dead, vec![run.clone()]);
    assert_eq!(w.counted(&run), 1);

    for _ in 0..2 {
        let engine = w.engine_takes(&run);
        w.stay_at_persons_gate(&run, &engine);
        run_dies(&w);
        assert_eq!(w.poll(&runner).resumed_dead, vec![run.clone()]);
        assert_eq!(w.counted(&run), 1);
    }
    assert!(!w.item(a).is_parked());
}

#[test]
fn a_death_counts_while_another_nested_run_works() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (root, _) = w.start_phase(&runner, a);
    let gated = w.child_of(&root);
    let engine = w.engine_takes(&gated);
    w.stay_at_persons_gate(&gated, &engine);
    let working = w.child_of(&root);
    w.engine_takes(&working);
    assert_eq!(w.status(&root), WorkflowRunStatus::Waiting);

    run_dies(&w);
    assert_eq!(w.poll(&runner).resumed_dead, vec![root.clone()]);
    assert_eq!(w.counted(&root), 1);
    assert_eq!(w.gate_death(&root), None);
}

#[test]
fn a_death_at_an_automatic_gate_counts() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    w.stay_at_gate(&run, &engine, GateKind::PrChecks);
    run_dies(&w);
    assert_eq!(w.poll(&runner).resumed_dead, vec![run.clone()]);
    assert_eq!(w.counted(&run), 1);
    assert_eq!(w.gate_death(&run), None);
}

#[test]
fn a_new_runner_knows_a_dead_run_waited_for_a_person() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let first = w.runner();
    let (run, engine) = w.start_phase(&first, a);
    w.stay_at_persons_gate(&run, &engine);
    run_dies(&w);
    w.refuse_admission("agent", 100);
    assert!(w.poll(&first).resumed_dead.is_empty());
    assert_eq!(w.status(&run), WorkflowRunStatus::NeedsResume);
    assert_eq!(w.gate_death(&run), Some(GateDeath::Waiting));
    first.shutdown(w.clock.now()).expect("shutdown");

    w.host.admission.lock().unwrap().clear();
    let second = w.runner();
    assert_eq!(w.poll(&second).resumed_dead, vec![run.clone()]);
    assert_eq!(w.counted(&run), 0);
    assert_eq!(w.gate_death(&run), Some(GateDeath::Resumed));
}

// ---------------------------------------------------------------------------
// A gated item follows the gate its run waits at
// ---------------------------------------------------------------------------

impl World {
    /// The run opens a gate at the step `name` in its round `iteration`, and its engine
    /// keeps polling there; returns the wait.
    fn open_gate(&self, run: &str, engine: &Engine, name: &str, iteration: i64) -> GateWait {
        let gate = GateWait {
            run_id: run.to_string(),
            step_id: Some(self.gate_row_of(run, engine, name, iteration)),
            gate_name: name.into(),
            kind: GateKind::HumanApproval,
            prompt: None,
            options: vec![],
            approvals_needed: None,
            since: self.clock.now().to_rfc3339(),
        };
        self.wait_at(&gate, engine);
        gate
    }

    /// The engine of the gate's run waits at `gate`.
    fn wait_at(&self, gate: &GateWait, engine: &Engine) {
        assert!(self
            .runs
            .set_run_waiting(
                &gate.run_id,
                &engine.token,
                engine.generation,
                &WaitingOn::Person(gate.clone())
            )
            .expect("set_run_waiting"));
    }

    /// A person approves `gate`, and its engine goes on.
    fn approve(&self, gate: &GateWait, engine: &Engine) {
        let step = gate.step_id.as_deref().expect("a step id");
        self.answer_gate(step, &gate.run_id, engine);
    }

    /// The gates of the item's `queue.item_gated` events, in order.
    fn gates_announced(&self, id: ItemId) -> Vec<GateWait> {
        self.host
            .events
            .lock()
            .unwrap()
            .iter()
            .filter_map(|event| match event {
                QueueEvent::ItemGated { item, gate, .. } if *item == id => gate.clone(),
                _ => None,
            })
            .collect()
    }

    /// The item is gated at `gate`, keeps its claim, and asks a person for that gate.
    fn assert_gated_at(&self, id: ItemId, gate: &GateWait) {
        let item = self.item(id);
        assert!(item.claim.is_some(), "the claim is kept");
        assert_eq!(
            self.step_of(id),
            Some(PhaseStep::Gated {
                gate: Some(Box::new(gate.clone()))
            })
        );
        let asked = runkon_queue::wait_for(&item, &WaitFacts::default(), self.clock.now());
        assert_eq!(
            asked,
            Some(Wait::Person(PersonRequest::Gate {
                phase: item.current_phase().expect("in a phase").clone(),
                gate: Some(gate.clone()),
            }))
        );
    }
}

#[test]
fn a_second_gate_opened_between_two_polls_replaces_the_first() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let first = w.open_gate(&run, &engine, "plan", 0);
    w.poll(&runner);
    w.assert_gated_at(a, &first);

    w.approve(&first, &engine);
    w.clock.advance(1);
    let second = w.open_gate(&run, &engine, "ship", 0);
    w.poll(&runner);
    w.assert_gated_at(a, &second);
    assert_eq!(w.gates_announced(a), vec![first, second]);
    assert!(is_item(&w.holders("merge:main")[0], a), "the place is kept");
}

#[test]
fn a_second_gate_in_a_nested_run_replaces_the_first() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (root, engine) = w.start_phase(&runner, a);
    let first = w.open_gate(&root, &engine, "approve", 0);
    w.poll(&runner);

    w.approve(&first, &engine);
    let child = w.child_of(&root);
    let child_engine = w.engine_takes(&child);
    let second = w.open_gate(&child, &child_engine, "approve", 0);
    assert_eq!(w.status(&root), WorkflowRunStatus::Waiting);
    w.poll(&runner);
    w.assert_gated_at(a, &second);
    assert_eq!(w.gates_announced(a), vec![first, second]);
}

#[test]
fn a_later_round_of_the_same_gate_step_is_another_gate() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let first = w.open_gate(&run, &engine, "approve", 0);
    w.poll(&runner);

    w.approve(&first, &engine);
    let second = w.open_gate(&run, &engine, "approve", 1);
    assert_eq!(first.since, second.since, "only the step row differs");
    w.poll(&runner);
    w.assert_gated_at(a, &second);
    assert_eq!(w.gates_announced(a), vec![first, second]);
}

#[test]
fn polls_at_the_same_gate_write_and_announce_nothing() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let gate = w.open_gate(&run, &engine, "approve", 0);
    w.poll(&runner);

    // Renewing the claim leaves the revision; `QueueStore::update` raises it.
    let revision = w.item(a).revision;
    for _ in 0..3 {
        w.poll(&runner);
    }
    assert_eq!(w.item(a).revision, revision);
    assert_eq!(w.gates_announced(a), vec![gate]);
}

#[test]
fn a_gate_stored_without_a_step_id_is_the_same_gate_by_run_name_and_since() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let gate = w.open_gate(&run, &engine, "approve", 0);
    // As an earlier version stored it.
    let old = GateWait {
        step_id: None,
        ..gate.clone()
    };
    w.wait_at(&old, &engine);
    w.poll(&runner);
    w.assert_gated_at(a, &old);

    w.wait_at(&gate, &engine);
    let revision = w.item(a).revision;
    w.poll(&runner);
    assert_eq!(w.item(a).revision, revision);
    assert_eq!(w.gates_announced(a), vec![old]);
}

#[test]
fn a_gated_item_whose_run_then_waits_for_a_pool_goes_back_to_running() {
    let w = world(1);
    let other = w.occupy("agent", "outside-run");
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let gate = w.open_gate(&run, &engine, "approve", 0);
    w.poll(&runner);
    w.assert_gated_at(a, &gate);

    w.approve(&gate, &engine);
    w.suspend(&run, &engine, "agent", "review");
    assert!(w.poll(&runner).resumed.is_empty(), "the pool is full");
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));
    assert_eq!(w.count("run.suspended"), 1);

    assert!(w.pools.release(&other).expect("release").is_applied());
    assert_eq!(w.poll(&runner).resumed, vec![run.clone()]);
    assert!(is_run(&w.holders("agent")[0], &run));
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));
    assert_eq!(w.gates_announced(a), vec![gate]);
}

#[test]
fn an_engine_that_dies_at_a_gate_leaves_the_item_gated() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let gate = w.open_gate(&run, &engine, "approve", 0);
    w.poll(&runner);

    run_dies(&w);
    assert_eq!(w.poll(&runner).resumed_dead, vec![run.clone()]);
    assert_eq!(w.status(&run), WorkflowRunStatus::NeedsResume);
    w.assert_gated_at(a, &gate);

    // The new engine runs, and isn't back at the gate yet.
    let engine = w.engine_takes(&run);
    assert_eq!(w.status(&run), WorkflowRunStatus::Running);
    w.poll(&runner);
    w.assert_gated_at(a, &gate);

    w.wait_at(&gate, &engine);
    w.poll(&runner);
    w.assert_gated_at(a, &gate);
    assert_eq!(w.gates_announced(a), vec![gate.clone()], "announced once");

    w.approve(&gate, &engine);
    w.poll(&runner);
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));
}

#[test]
fn an_engine_that_dies_after_its_gate_was_answered_takes_the_item_out_of_gated() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let gate = w.open_gate(&run, &engine, "approve", 0);
    w.poll(&runner);

    w.approve(&gate, &engine);
    run_dies(&w);
    assert_eq!(w.poll(&runner).resumed_dead, vec![run.clone()]);
    assert_eq!(w.status(&run), WorkflowRunStatus::NeedsResume);
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));
}

// ---------------------------------------------------------------------------
// What live items hold over a gap in polling
// ---------------------------------------------------------------------------

/// Seconds without a poll, longer than the lease of a claim and of a place.
const GAP: i64 = 700;

impl World {
    /// The item's claim and its place in the merge lane.
    fn held_by(&self, id: ItemId) -> (Claim, Place) {
        let claim = self.item(id).claim.expect("claimed");
        let place = self
            .places("merge:main")
            .into_iter()
            .find(|p| is_item(&p.holder, id))
            .expect("the item holds a place");
        (claim, place)
    }

    /// The item still has the claim and place it had, renewed, and no attempt.
    fn assert_kept(&self, id: ItemId, (claim, place): &(Claim, Place)) {
        let item = self.item(id);
        assert!(item.attempts.is_empty(), "{:?}", item.attempts);
        assert!(!item.is_parked());
        let now = self.clock.now();
        let (claim_now, place_now) = self.held_by(id);
        assert!(claim_now.lease_until > now && place_now.lease_until > now);
        assert_eq!(
            claim_now,
            Claim {
                lease_until: claim_now.lease_until,
                ..claim.clone()
            }
        );
        assert_eq!(
            place_now,
            Place {
                lease_until: place_now.lease_until,
                ..place.clone()
            }
        );
    }

    /// Give the item's place in the merge lane back behind the runner's back.
    fn drop_place(&self, id: ItemId) {
        let (_, place) = self.held_by(id);
        assert!(self.pools.release(&place).expect("release").is_applied());
    }
}

#[test]
fn a_running_item_keeps_its_claim_and_place_over_a_gap_in_polling() {
    for new_runner in [false, true] {
        let w = world(1);
        let a = w.enqueue(&["finish"]);
        let b = w.enqueue(&["finish"]);
        let mut runner = w.runner();
        let (run, engine) = w.start_phase(&runner, a);
        let held = w.held_by(a);
        assert!(is_item(&w.waiters("merge:main")[0], b));

        w.clock.advance(GAP);
        w.renew_lease(&run, &engine);
        if new_runner {
            runner = w.runner();
        }
        assert_eq!(w.poll(&runner), PollReport::default());
        w.assert_kept(a, &held);
        assert_eq!(w.run_of(a), run);
        assert_eq!(w.step_of(b), Some(PhaseStep::Waiting));
        assert_eq!(w.holders("merge:main").len(), 1);
        assert_eq!(w.start_count(), 1);
    }
}

#[test]
fn a_gated_item_keeps_its_claim_and_place_over_more_gaps_than_its_attempts() {
    for max_attempts in [1, 2] {
        let w = world(1);
        let a = w.enqueue_tries(&["finish"], max_attempts);
        let b = w.enqueue(&["finish"]);
        let mut runner = w.runner();
        let (run, engine) = w.start_phase(&runner, a);
        w.wait_at_gate(&run, &engine);
        w.poll(&runner);
        let held = w.held_by(a);

        for gap in 0..4 {
            w.clock.advance(GAP);
            if gap % 2 == 1 {
                runner = w.runner();
            }
            assert_eq!(w.poll(&runner), PollReport::default());
            w.assert_kept(a, &held);
            assert!(matches!(w.step_of(a), Some(PhaseStep::Gated { .. })));
            assert_eq!(w.step_of(b), Some(PhaseStep::Waiting));
        }

        w.complete(&run);
        w.poll(&runner);
        assert!(w.item(a).is_done());
        assert_eq!(w.poll(&runner).started, vec![w.run_of(b)]);
    }
}

#[test]
fn a_running_item_with_no_place_gets_one_before_any_grant() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["finish"]);
    let runner = w.runner();
    w.start_phase(&runner, a);
    w.drop_place(a);
    w.clear_events();

    // The lane is free and b is first in line.
    assert_eq!(w.poll(&runner), PollReport::default());
    let holders = w.holders("merge:main");
    assert!(holders.len() == 1 && is_item(&holders[0], a), "{holders:?}");
    assert_eq!(w.step_of(b), Some(PhaseStep::Waiting));
    assert_eq!(w.count("pool.granted"), 0, "nothing waited for it");
}

#[test]
fn a_place_taken_again_may_put_the_pool_over_its_capacity() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.drop_place(a);
    let outside = w.occupy("merge:main", "outside-run");
    let b = w.enqueue(&["finish"]);

    w.poll(&runner);
    assert_eq!(w.places("merge:main").len(), 2);
    assert_eq!(w.step_of(b), Some(PhaseStep::Waiting));

    assert!(w.pools.release(&outside).expect("release").is_applied());
    assert!(
        w.poll(&runner).started.is_empty(),
        "a still holds its place"
    );
    w.complete(&run);
    w.poll(&runner);
    assert!(w.item(a).is_done());
    assert_eq!(w.poll(&runner).started, vec![w.run_of(b)]);
}

#[test]
fn an_item_a_host_put_in_a_running_phase_gets_a_claim_and_a_place() {
    let w = world(1);
    let a = w.enqueue_tries(&["finish"], 2);
    let b = w.enqueue(&["finish"]);
    let run = w.manual_run();
    w.engine_takes(&run);
    let mut item = w.item(a);
    let now = w.clock.now();
    item.advance(now).expect("enter the phase");
    item.phase_started(run.clone(), now).expect("running");
    w.update(&item);

    let runner = w.runner();
    w.clear_events();
    assert!(w.poll(&runner).started.is_empty());
    let (claim, _) = w.held_by(a);
    assert_eq!(claim.claimant, Claimant::agent(RUNNER_CLAIMANT));
    assert_eq!(claim.run_id, Some(run.clone()));
    assert!(w.item(a).attempts.is_empty());
    assert_eq!(w.count("queue.claim_started"), 1);
    assert_eq!(w.step_of(b), Some(PhaseStep::Waiting));

    // A failure of its run is an attempt that names it.
    w.fail(&run);
    w.poll(&runner);
    let attempts = w.item(a).attempts;
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].run_id, Some(run));
}

#[test]
fn an_item_whose_run_ended_during_the_gap_moves_on() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.complete(&run);
    w.clock.advance(GAP);
    let report = w.poll(&runner);
    assert_eq!((report.reaped_claims, report.reaped_places), (0, 0));
    assert_eq!(report.advanced, 1);
    w.assert_moved_on(a);
    assert_eq!(w.poll(&runner).started, vec![w.run_of(b)]);
}

#[test]
fn an_item_whose_run_failed_during_the_gap_has_one_failed_attempt() {
    let w = world(1);
    let a = w.enqueue_tries(&["finish"], 2);
    let runner = w.runner();
    let (run, _) = w.start_phase(&runner, a);
    w.fail(&run);
    w.clock.advance(GAP);
    let report = w.poll(&runner);
    assert_eq!((report.reaped_claims, report.reaped_places), (0, 0));
    let item = w.item(a);
    assert_eq!(item.attempts.len(), 1);
    assert!(matches!(item.attempts[0].end, AttemptEnd::Failed { .. }));
    assert!(!item.is_parked());
    assert_eq!(w.step_of(a), Some(PhaseStep::Waiting));
    w.assert_gave_back(a);
}

#[test]
fn an_expired_place_of_a_holder_outside_the_queue_is_still_reaped() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let held = w.held_by(a);
    w.occupy("agent", "outside-run");
    w.clock.advance(GAP);
    w.renew_lease(&run, &engine);
    let report = w.poll(&runner);
    assert_eq!((report.reaped_claims, report.reaped_places), (0, 1));
    assert!(w.places("agent").is_empty());
    w.assert_kept(a, &held);
}

#[test]
fn an_item_another_claimant_holds_still_loses_its_expired_claim_and_place() {
    let w = world(1);
    let a = w.enqueue_tries(&["finish"], 2);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let (claim, _) = w.held_by(a);
    let now = w.clock.now();
    let ended = w.queue.end_claim(&claim, ClaimEnd::Succeeded, now);
    assert!(ended.expect("end_claim").is_applied());
    let other = Claimant::agent("other");
    let claimed = w.queue.claim(&a, &other, Duration::seconds(60), now);
    assert!(claimed.expect("claim").into_granted().is_some());

    w.clock.advance(GAP);
    w.renew_lease(&run, &engine);
    let report = w.poll(&runner);
    assert_eq!((report.reaped_claims, report.reaped_places), (1, 1));
    let item = w.item(a);
    assert_eq!(item.attempts.len(), 1);
    assert_eq!(item.attempts[0].claimant, other);
    assert_eq!(item.attempts[0].end, AttemptEnd::Expired);

    // Nobody holds the item any more: the runner takes it over.
    w.poll(&runner);
    let (claim, _) = w.held_by(a);
    assert_eq!(claim.claimant, Claimant::agent(RUNNER_CLAIMANT));
    assert_eq!(w.item(a).attempts.len(), 1);
}

#[test]
fn a_parked_items_expired_claim_and_place_are_still_reaped() {
    let w = world(1);
    let a = w.enqueue_tries(&["finish"], 3);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let mut item = w.item(a);
    let reason = ParkReason::NeedsPerson {
        phase: Some("finish".into()),
        run_id: Some(run.clone()),
        kind: "sign_off".into(),
        message: "look at this".into(),
    };
    item.park(reason, w.clock.now()).expect("park");
    w.update(&item);

    w.clock.advance(GAP);
    w.renew_lease(&run, &engine);
    let report = w.poll(&runner);
    assert_eq!((report.reaped_claims, report.reaped_places), (1, 1));
    assert_eq!(w.item(a).attempts[0].end, AttemptEnd::Expired);
    w.assert_gave_back(a);
}

#[test]
fn an_interrupted_starts_expired_claim_and_place_are_still_reaped() {
    let w = world(1);
    let a = w.enqueue_tries(&["finish"], 2);
    let claimant = Claimant::agent(RUNNER_CLAIMANT);
    let (lease, now) = (Duration::seconds(60), w.clock.now());
    let claimed = w.queue.claim(&a, &claimant, lease, now);
    assert!(claimed.expect("claim").into_granted().is_some());
    let holder = Holder::queue_item(a.to_string(), "finish");
    let place = w
        .pools
        .acquire(&PoolKey::new("merge:main"), &holder, 0, lease, now);
    assert!(place.expect("acquire").is_some());

    w.clock.advance(GAP);
    let report = w.poll(&w.runner());
    assert_eq!((report.reaped_claims, report.reaped_places), (1, 1));
    assert_eq!(w.item(a).attempts[0].end, AttemptEnd::Expired);
    assert_eq!(report.started, vec![w.run_of(a)], "it starts again");
}

#[test]
fn an_item_whose_run_holds_the_place_gets_none_of_its_own() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let claim = w.item(a).claim.expect("claimed");
    assert!(is_run(&w.holders("agent")[0], &run));

    w.clock.advance(GAP);
    w.renew_lease(&run, &engine);
    let report = w.poll(&runner);
    // The run's own place, which its engine renews and here didn't.
    assert_eq!((report.reaped_claims, report.reaped_places), (0, 1));
    assert!(w.places("agent").is_empty());
    let item = w.item(a);
    assert!(item.attempts.is_empty());
    assert_eq!(item.claim.expect("claimed").token, claim.token);
}

#[test]
fn an_agent_place_a_missing_run_never_took_is_kept_over_a_gap() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let place = w.places("agent").remove(0);
    assert!(is_item(&place.holder, a), "not handed over yet");
    w.lose_run(a);
    w.answer(RunVerdict::Wait);
    w.clock.advance(GAP);
    assert_eq!(w.poll(&runner), PollReport::default());
    let places = w.places("agent");
    assert_eq!(places.len(), 1);
    assert_eq!(places[0].token, place.token);
    assert!(places[0].lease_until > w.clock.now());
    assert!(w.item(a).attempts.is_empty());
}

// The only test that logs this warning, so no parallel test can register the log call as
// disabled first.
#[test]
fn an_error_from_pool_is_logged_and_the_claim_is_still_renewed() {
    let warnings = Warnings::default();
    tracing::subscriber::with_default(warnings.clone(), || {
        let w = world(1);
        let a = w.enqueue(&["finish"]);
        let runner = w.runner();
        let (run, engine) = w.start_phase(&runner, a);
        let (claim, _) = w.held_by(a);
        w.drop_place(a);
        w.fail_transiently("pool", a);

        w.clock.advance(GAP);
        w.renew_lease(&run, &engine);
        assert_eq!(w.poll(&runner), PollReport::default());
        let item = w.item(a);
        let renewed = item.claim.expect("claimed");
        assert_eq!(renewed.token, claim.token);
        assert!(renewed.lease_until > w.clock.now());
        assert!(item.attempts.is_empty());
        assert!(w.places("merge:main").is_empty());
        let logged = warnings.0.lock().unwrap().clone();
        let id = a.to_string();
        let parts = ["could not renew", id.as_str(), "pool timed out"];
        let told = |m: &String| parts.iter().all(|part| m.contains(*part));
        assert!(logged.iter().any(told), "{logged:?}");

        w.heal_host();
        w.poll(&runner);
        assert!(is_item(&w.holders("merge:main")[0], a));
    });
}

#[test]
fn nothing_is_reaped_while_the_pools_cannot_be_read() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["finish"]);
    let pools = counting_pools(&w.pools);
    let runner = Runner::start(
        RunnerStores {
            pools: Arc::clone(&pools) as Arc<dyn PoolStore>,
            ..w.stores()
        },
        Arc::clone(&w.host),
        RunnerInfo::new("test host"),
        config(),
        w.clock.now(),
    )
    .expect("start");
    let (run, engine) = w.start_phase(&runner, a);
    let held = w.held_by(a);

    w.clock.advance(GAP);
    w.renew_lease(&run, &engine);
    pools.hook.unreadable.store(true, Ordering::SeqCst);
    assert_eq!(w.poll(&runner), PollReport::default());
    assert_eq!(w.held_by(a), held, "neither reaped nor renewed");

    pools.hook.unreadable.store(false, Ordering::SeqCst);
    assert_eq!(w.poll(&runner), PollReport::default());
    w.assert_kept(a, &held);
    assert_eq!(w.step_of(b), Some(PhaseStep::Waiting));
}

#[test]
fn what_a_store_failed_to_renew_is_not_reaped() {
    for claim_fails in [true, false] {
        let w = world(1);
        let a = w.enqueue_tries(&["finish"], 1);
        let b = w.enqueue(&["finish"]);
        let queue = Arc::new(StaleQueue {
            inner: Arc::clone(&w.queue),
            stale: AtomicBool::new(false),
            unreadable: AtomicBool::new(false),
            lists: AtomicUsize::new(0),
            renew_fails: AtomicBool::new(false),
            renew_rejects: AtomicBool::new(false),
        });
        let pools = counting_pools(&w.pools);
        let runner = Runner::start(
            RunnerStores {
                queue: Arc::clone(&queue) as Arc<dyn QueueStore>,
                pools: Arc::clone(&pools) as Arc<dyn PoolStore>,
                ..w.stores()
            },
            Arc::clone(&w.host),
            RunnerInfo::new("test host"),
            config(),
            w.clock.now(),
        )
        .expect("start");
        let (run, engine) = w.start_phase(&runner, a);
        let held = w.held_by(a);

        w.clock.advance(GAP);
        w.renew_lease(&run, &engine);
        queue.renew_fails.store(claim_fails, Ordering::SeqCst);
        pools
            .hook
            .reinstate_fails
            .store(!claim_fails, Ordering::SeqCst);
        assert_eq!(w.poll(&runner), PollReport::default());
        assert!(w.item(a).attempts.is_empty());
        let (claim, place) = w.held_by(a);
        assert_eq!(claim.token, held.0.token);
        assert_eq!(place.token, held.1.token);
        // Only the half that failed is left expired.
        assert_eq!(claim.lease_until < w.clock.now(), claim_fails);
        assert_eq!(place.lease_until < w.clock.now(), !claim_fails);
        assert_eq!(w.step_of(b), Some(PhaseStep::Waiting));

        queue.renew_fails.store(false, Ordering::SeqCst);
        pools.hook.reinstate_fails.store(false, Ordering::SeqCst);
        assert_eq!(w.poll(&runner), PollReport::default());
        w.assert_kept(a, &held);
    }
}

#[test]
fn a_renewal_error_that_is_not_the_stores_holds_back_no_reaping() {
    // The claim renewal is rejected, or the place renewal meets an unknown phase.
    for claim_fails in [true, false] {
        let w = world(1);
        let queue = Arc::new(StaleQueue {
            inner: Arc::clone(&w.queue),
            stale: AtomicBool::new(false),
            unreadable: AtomicBool::new(false),
            lists: AtomicUsize::new(0),
            renew_fails: AtomicBool::new(false),
            renew_rejects: AtomicBool::new(false),
        });
        let runner = Runner::start(
            RunnerStores {
                queue: Arc::clone(&queue) as Arc<dyn QueueStore>,
                ..w.stores()
            },
            Arc::clone(&w.host),
            RunnerInfo::new("test host"),
            config(),
            w.clock.now(),
        )
        .expect("start");
        let (run, engine) = if claim_fails {
            let a = w.enqueue(&["finish"]);
            w.start_phase(&runner, a)
        } else {
            let a = w.enqueue(&["ghost"]);
            let run = w.manual_run();
            let engine = w.engine_takes(&run);
            let mut item = w.item(a);
            let now = w.clock.now();
            item.advance(now).expect("enter the phase");
            item.phase_started(run.clone(), now).expect("running");
            w.update(&item);
            (run, engine)
        };
        let other = w.enqueue(&["run"]);
        let claimant = Claimant::agent("other");
        let claimed = w
            .queue
            .claim(&other, &claimant, Duration::seconds(60), w.clock.now());
        assert!(claimed.expect("claim").into_granted().is_some());
        w.occupy("check", "outside-run");

        w.clock.advance(GAP);
        w.renew_lease(&run, &engine);
        queue.renew_rejects.store(claim_fails, Ordering::SeqCst);
        let report = w.poll(&runner);
        // The item whose claim was rejected loses it too.
        let claims = if claim_fails { 2 } else { 1 };
        assert_eq!((report.reaped_claims, report.reaped_places), (claims, 1));
        assert_eq!(w.item(other).attempts[0].end, AttemptEnd::Expired);
        assert!(w.places("check").is_empty());
    }
}

#[test]
fn another_claimants_claim_and_place_are_renewed_while_its_phase_goes_on() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run, engine) = w.start_phase(&runner, a);
    let (claim, _) = w.held_by(a);
    let now = w.clock.now();
    let ended = w.queue.end_claim(&claim, ClaimEnd::Succeeded, now);
    assert!(ended.expect("end_claim").is_applied());
    let other = Claimant::agent("other");
    let claimed = w.queue.claim(&a, &other, Duration::seconds(100), now);
    assert!(claimed.expect("claim").into_granted().is_some());
    let held = w.held_by(a);

    // Both leases still run.
    w.clock.advance(60);
    w.renew_lease(&run, &engine);
    assert_eq!(w.poll(&runner), PollReport::default());
    w.assert_kept(a, &held);
    let (claim, place) = w.held_by(a);
    assert!(claim.lease_until > held.0.lease_until);
    assert!(place.lease_until > held.1.lease_until);
}

// ---------------------------------------------------------------------------
// Dead runs under an ended root, and cancelling runs with no engine
// ---------------------------------------------------------------------------

impl World {
    /// Give the run an agent place that outlasts its own lease, so only ending the run
    /// frees it, not the reaping of expired places.
    fn long_place(&self, run: &str) {
        self.pools
            .acquire(
                &PoolKey::new("agent"),
                &Holder::run(run, "build"),
                0,
                Duration::seconds(1000),
                self.clock.now(),
            )
            .expect("acquire")
            .expect("the pool has room");
    }

    /// A run nested in `parent` that an engine runs, with a [`long_place`](Self::long_place).
    fn working_child(&self, parent: &str) -> String {
        let child = self.child_of(parent);
        self.engine_takes(&child);
        self.long_place(&child);
        child
    }

    /// Ask for the run to be cancelled, as `FlowEngine::cancel_run` does.
    fn ask_cancel(&self, run: &str, error: Option<&str>) {
        let _ = self
            .runs
            .update_run_status(
                run,
                WorkflowRunStatus::Cancelling,
                None,
                error,
                self.clock.now(),
            )
            .expect("update_run_status");
    }

    fn error_of(&self, run: &str) -> Option<String> {
        self.runs
            .get_run(run)
            .expect("get_run")
            .expect("the run exists")
            .error
    }
}

#[test]
fn dead_runs_under_an_ended_root_are_ended_and_nothing_is_resumed() {
    for (ended, expected) in [
        (WorkflowRunStatus::Completed, WorkflowRunStatus::Cancelled),
        (WorkflowRunStatus::Failed, WorkflowRunStatus::Failed),
        (WorkflowRunStatus::Cancelled, WorkflowRunStatus::Cancelled),
        (WorkflowRunStatus::Stopped, WorkflowRunStatus::Failed),
    ] {
        let w = world(3);
        let a = w.enqueue(&["run"]);
        let runner = w.runner();
        let (root, _) = w.start_phase(&runner, a);
        let child = w.working_child(&root);
        let grandchild = w.working_child(&child);
        w.end_run(&root, ended.clone(), None);
        w.poll(&runner);
        let item = w.item(a);
        assert!(item.is_done() || item.is_parked(), "{ended}: moved on");

        run_dies(&w);
        assert_eq!(w.poll(&runner), PollReport::default(), "{ended}");
        assert!(w.resumes().is_empty(), "{ended}");
        assert_eq!(w.counted(&root), 0, "{ended}");
        for run in [&child, &grandchild] {
            assert_eq!(w.status(run), expected, "{ended}");
            assert_eq!(
                w.error_of(run),
                Some(format!("its parent run {root} had ended ({ended})"))
            );
        }
        assert!(w.places("agent").is_empty(), "{ended}: places are free");
        assert_eq!(w.status(&root), ended);
        assert_eq!(w.item(a), item, "{ended}: the item is unchanged");
    }
}

#[test]
fn a_dead_run_under_an_ended_root_is_not_given_up_at_the_resume_limit() {
    let w = world(2);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (root, _) = w.start_phase(&runner, a);
    let child = w.working_child(&root);
    for _ in 0..3 {
        w.queue
            .record_resume(&root, w.clock.now())
            .expect("record_resume");
    }
    w.fail(&root);
    run_dies(&w);

    let report = w.poll(&runner);
    assert!(report.failed_dead.is_empty() && report.resumed_dead.is_empty());
    assert_eq!(w.status(&child), WorkflowRunStatus::Failed);
    assert_eq!(w.error_of(&root).as_deref(), Some("boom"), "kept");
    assert!(matches!(
        w.item(a).park.expect("parked").reason,
        ParkReason::AttemptsExhausted { .. }
    ));
}

#[test]
fn a_suspended_run_ends_with_the_dead_one_beside_it_under_an_ended_root() {
    let w = world(1);
    w.occupy("agent", "outside-run");
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (root, _) = w.start_phase(&runner, a);
    let dead = w.child_of(&root);
    w.engine_takes(&dead);
    let suspended = w.child_of(&root);
    let engine = w.engine_takes(&suspended);
    w.suspend(&suspended, &engine, "agent", "build");
    w.fail(&root);
    run_dies(&w);

    w.poll(&runner);
    assert_eq!(w.status(&dead), WorkflowRunStatus::Failed);
    assert_eq!(w.status(&suspended), WorkflowRunStatus::Failed);
    assert!(w.waiters("agent").is_empty(), "out of line");
    assert!(w.resumes().is_empty());
}

#[test]
fn a_dead_child_of_a_live_root_is_resumed_through_the_root() {
    let w = world(2);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (root, engine) = w.start_phase(&runner, a);
    let child = w.working_child(&root);
    w.clock.advance(20);
    w.renew_lease(&root, &engine);
    w.clock.advance(RUN_TTL - 19);
    assert!(w.poll(&runner).resumed_dead.is_empty());
    w.renew_lease(&root, &engine);
    // Past the lease the root had when the child was found dead, not past its new one.
    w.clock.advance(20);

    assert_eq!(w.poll(&runner).resumed_dead, vec![root.clone()]);
    assert_eq!(w.resumes().len(), 1);
    assert_eq!(w.counted(&root), 1);
    assert_eq!(w.status(&child), WorkflowRunStatus::NeedsResume);
    assert_eq!(w.status(&root), WorkflowRunStatus::Running);
}

#[test]
fn a_dead_child_is_left_alone_while_a_retry_reopens_its_root() {
    let w = world(2);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (root, _) = w.start_phase(&runner, a);
    let child = w.working_child(&root);
    w.fail(&root);
    w.poll(&runner);
    w.clock.advance(RUN_TTL - 5);
    let mut retried = w.item(a);
    let option = RetryOption::ResumeFrom {
        run_id: root.clone(),
        step: None,
    };
    retried.retry(option, w.clock.now()).expect("retry");
    w.update(&retried);
    assert_eq!(w.poll(&runner).started, vec![root.clone()]);

    w.clock.advance(6);
    assert!(w.poll(&runner).resumed_dead.is_empty());
    assert_eq!(w.status(&child), WorkflowRunStatus::Running, "left alone");

    // No engine reopened the root within the start grace.
    w.clock.advance(5);
    assert!(w.poll(&runner).resumed_dead.is_empty());
    assert_eq!(w.status(&child), WorkflowRunStatus::Failed);
}

#[test]
fn a_dead_child_is_left_alone_while_its_ended_root_has_a_lease() {
    let w = world(2);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (root, engine) = w.start_phase(&runner, a);
    let child = w.working_child(&root);
    w.clock.advance(20);
    w.renew_lease(&root, &engine);
    w.complete(&root);

    w.clock.advance(RUN_TTL - 19);
    w.poll(&runner);
    assert_eq!(w.status(&child), WorkflowRunStatus::Running, "left alone");
    w.clock.advance(20);
    w.poll(&runner);
    assert_eq!(w.status(&child), WorkflowRunStatus::Cancelled);
    assert!(w.resumes().is_empty());
}

#[test]
fn a_cancelling_run_whose_engine_died_ends_and_its_item_has_a_failed_attempt() {
    for phase in ["run", "finish"] {
        let w = world(2);
        let a = w.enqueue(&[phase]);
        let runner = w.runner();
        let (root, _) = w.start_phase(&runner, a);
        let child = w.working_child(&root);
        let pending = w.child_of(&child);
        for place in w.places("agent") {
            let renewed = w
                .pools
                .renew(&place, Duration::seconds(1000), w.clock.now());
            assert!(renewed.expect("renew").is_applied());
        }
        w.ask_cancel(&root, None);
        w.poll(&runner);
        assert_eq!(w.status(&root), WorkflowRunStatus::Cancelling, "{phase}");
        assert_eq!(w.status(&child), WorkflowRunStatus::Running, "{phase}");
        assert!(!w.item(a).is_parked(), "{phase}");

        run_dies(&w);
        let report = w.poll(&runner);
        assert!(report.resumed_dead.is_empty() && report.failed_dead.is_empty());
        assert!(w.resumes().is_empty(), "{phase}");
        assert_eq!(w.status(&root), WorkflowRunStatus::Cancelled, "{phase}");
        for run in [&child, &pending] {
            assert_eq!(w.status(run), WorkflowRunStatus::Cancelled, "{phase}");
            assert_eq!(
                w.error_of(run),
                Some(format!("its parent run {root} was cancelled"))
            );
        }
        assert!(w.places("agent").is_empty(), "{phase}");
        assert!(w.places("merge:main").is_empty(), "{phase}");
        let item = w.item(a);
        assert!(item.is_parked() && item.claim.is_none(), "{phase}");
        assert_eq!(item.attempts.len(), 1, "{phase}");
        assert_eq!(
            item.attempts[0].end,
            AttemptEnd::Failed {
                why: "the run was cancelled, and no engine was left to finish it".into()
            }
        );
    }
}

#[test]
fn a_cancelling_run_outside_the_queue_whose_engine_died_ends_too() {
    let w = world(1);
    let runner = w.runner();
    let run = w.manual_run();
    w.engine_takes(&run);
    w.long_place(&run);
    w.ask_cancel(&run, None);
    w.poll(&runner);
    assert_eq!(w.status(&run), WorkflowRunStatus::Cancelling);

    run_dies(&w);
    w.poll(&runner);
    assert_eq!(w.status(&run), WorkflowRunStatus::Cancelled);
    assert!(w.places("agent").is_empty());
    assert!(w.resumes().is_empty());
}

#[test]
fn a_run_cancelled_while_suspended_ends_at_the_next_poll_and_leaves_the_line() {
    let w = world(1);
    w.occupy("agent", "outside-run");
    let runner = w.runner();
    let run = w.manual_run();
    let engine = w.engine_takes(&run);
    w.suspend(&run, &engine, "agent", "build");
    w.ask_cancel(&run, Some("a person cancelled it"));

    w.poll(&runner);
    assert_eq!(w.status(&run), WorkflowRunStatus::Cancelled);
    assert_eq!(w.error_of(&run).as_deref(), Some("a person cancelled it"));
    assert!(w.waiters("agent").is_empty(), "out of line");
    assert!(w.resumes().is_empty());
}

#[test]
fn a_cancelling_run_with_a_live_engine_is_left_alone() {
    for with_dead_child in [false, true] {
        let w = world(1);
        let a = w.enqueue(&["finish"]);
        let runner = w.runner();
        let (root, engine) = w.start_phase(&runner, a);
        let child = with_dead_child.then(|| w.working_child(&root));
        w.ask_cancel(&root, None);
        w.clock.advance(20);
        w.renew_lease(&root, &engine);
        w.clock.advance(RUN_TTL - 19);

        assert_eq!(w.poll(&runner), PollReport::default());
        assert!(w.resumes().is_empty());
        assert_eq!(w.status(&root), WorkflowRunStatus::Cancelling);
        assert_eq!(w.step_of(a), Some(PhaseStep::Running));
        if let Some(child) = child {
            assert_eq!(w.status(&child), WorkflowRunStatus::Running);
            assert!(is_run(&w.holders("agent")[0], &child));
        }
    }
}

#[test]
fn a_dead_cancelling_child_ends_and_its_live_root_goes_on() {
    let w = world(3);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    let (root, engine) = w.start_phase(&runner, a);
    let child = w.working_child(&root);
    let grandchild = w.working_child(&child);
    w.ask_cancel(&child, None);
    w.clock.advance(20);
    w.renew_lease(&root, &engine);
    w.clock.advance(RUN_TTL - 19);

    assert!(w.poll(&runner).resumed_dead.is_empty());
    assert_eq!(w.status(&child), WorkflowRunStatus::Cancelled);
    assert_eq!(w.status(&grandchild), WorkflowRunStatus::Cancelled);
    assert_eq!(w.status(&root), WorkflowRunStatus::Running);
    assert_eq!(w.counted(&root), 0);
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));
}

#[test]
fn finishing_a_cancelling_run_leaves_abandoned_runs_outside_it_alone() {
    let w = world(1);
    w.occupy_long("agent", "outside-run");
    let runner = w.runner();
    let cancelling = w.manual_run();
    w.engine_takes(&cancelling);
    let child = w.child_of(&cancelling);
    let suspended = w.manual_run();
    let engine = w.engine_takes(&suspended);
    w.suspend(&suspended, &engine, "agent", "build");
    let pending = w.child_of(&suspended);
    let waiters = w.waiters("agent");
    w.ask_cancel(&cancelling, None);
    run_dies(&w);

    w.poll(&runner);
    assert_eq!(w.status(&cancelling), WorkflowRunStatus::Cancelled);
    assert_eq!(w.status(&child), WorkflowRunStatus::Cancelled);
    assert_eq!(w.status(&suspended), WorkflowRunStatus::Waiting);
    assert_eq!(w.status(&pending), WorkflowRunStatus::Pending);
    assert_eq!(w.waiters("agent"), waiters, "still in line");
}

#[test]
fn suspended_and_pending_runs_under_an_ended_root_stay_while_the_tree_is_held() {
    let w = world(1);
    w.occupy_long("agent", "outside-run");
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (root, _) = w.start_phase(&runner, a);
    let dead = w.child_of(&root);
    w.engine_takes(&dead);
    let suspended = w.child_of(&root);
    let engine = w.engine_takes(&suspended);
    w.suspend(&suspended, &engine, "agent", "build");
    let pending = w.child_of(&root);
    let held = w.child_of(&root);
    let holder = w.engine_takes(&held);
    w.fail(&root);
    w.clock.advance(20);
    w.renew_lease(&held, &holder);
    w.clock.advance(RUN_TTL - 19);
    let waiters = w.waiters("agent");

    w.poll(&runner);
    assert_eq!(w.status(&dead), WorkflowRunStatus::Failed);
    assert_eq!(w.status(&suspended), WorkflowRunStatus::Waiting);
    assert_eq!(w.status(&pending), WorkflowRunStatus::Pending);
    assert_eq!(w.status(&held), WorkflowRunStatus::Running);
    assert_eq!(w.waiters("agent"), waiters, "still in line");

    // The held run's engine dies too.
    w.clock.advance(20);
    w.poll(&runner);
    for run in [&held, &suspended, &pending] {
        assert_eq!(w.status(run), WorkflowRunStatus::Failed);
    }
    assert!(w.waiters("agent").is_empty(), "out of line");
    assert!(w.resumes().is_empty());
}

/// How a root ends, and how the runs left under it end then.
const ENDINGS: [(WorkflowRunStatus, WorkflowRunStatus); 4] = [
    (WorkflowRunStatus::Completed, WorkflowRunStatus::Cancelled),
    (WorkflowRunStatus::Failed, WorkflowRunStatus::Failed),
    (WorkflowRunStatus::Cancelled, WorkflowRunStatus::Cancelled),
    (WorkflowRunStatus::Stopped, WorkflowRunStatus::Failed),
];

impl World {
    /// A run nested in `parent` that is suspended at `build` on the full agent pool.
    fn suspended_child(&self, parent: &str) -> String {
        let child = self.child_of(parent);
        let engine = self.engine_takes(&child);
        self.suspend(&child, &engine, "agent", "build");
        child
    }

    /// `run` was ended as `expected` because `root` had ended as `ended`, with no resume.
    fn assert_ended_under(
        &self,
        root: &str,
        ended: &WorkflowRunStatus,
        run: &str,
        expected: &WorkflowRunStatus,
    ) {
        assert_eq!(self.status(run), *expected, "{ended}");
        assert_eq!(
            self.error_of(run),
            Some(format!("its parent run {root} had ended ({ended})"))
        );
        assert_eq!(self.status(root), *ended);
        assert!(self.resumes().is_empty(), "{ended}");
        assert_eq!(self.counted(root), 0, "{ended}");
    }
}

#[test]
fn a_suspended_run_under_an_ended_root_ends_with_no_dead_run_in_the_tree() {
    for (ended, expected) in ENDINGS {
        let w = world(1);
        w.occupy_long("agent", "outside-run");
        let a = w.enqueue(&["finish"]);
        let runner = w.runner();
        let (root, _) = w.start_phase(&runner, a);
        let child = w.suspended_child(&root);
        w.end_run(&root, ended.clone(), None);
        w.poll(&runner);
        assert_eq!(w.status(&child), WorkflowRunStatus::Waiting, "{ended}");
        let item = w.item(a);

        run_dies(&w);
        assert_eq!(w.poll(&runner), PollReport::default(), "{ended}");
        w.assert_ended_under(&root, &ended, &child, &expected);
        assert!(w.waiters("agent").is_empty(), "{ended}: out of line");
        assert_eq!(w.item(a), item, "{ended}: the item is unchanged");
    }
}

#[test]
fn a_suspended_run_with_a_granted_place_under_an_ended_root_gives_it_back() {
    for (ended, expected) in ENDINGS {
        let w = world(1);
        let outside = w.occupy("agent", "outside-run");
        let a = w.enqueue(&["finish"]);
        let runner = w.runner();
        let (root, _) = w.start_phase(&runner, a);
        let child = w.suspended_child(&root);
        w.end_run(&root, ended.clone(), None);
        w.poll(&runner);
        let item = w.item(a);
        let released = w.pools.release(&outside).expect("release");
        assert!(released.is_applied());
        w.long_place(&child);
        assert!(is_run(&w.holders("agent")[0], &child));

        run_dies(&w);
        w.poll(&runner);
        w.assert_ended_under(&root, &ended, &child, &expected);
        assert!(w.places("agent").is_empty(), "{ended}: the place is free");
        assert!(w.waiters("agent").is_empty(), "{ended}");
        assert_eq!(w.item(a), item, "{ended}: the item is unchanged");
    }
}

#[test]
fn a_pending_run_under_an_ended_root_ends_once_older_than_the_start_grace() {
    for (ended, expected) in ENDINGS {
        let w = world(1);
        let a = w.enqueue(&["finish"]);
        let runner = w.runner();
        let (root, _) = w.start_phase(&runner, a);
        w.end_run(&root, ended.clone(), None);
        w.poll(&runner);
        let item = w.item(a);
        run_dies(&w);
        let child = w.child_of(&root);

        w.poll(&runner);
        assert_eq!(w.status(&child), WorkflowRunStatus::Pending, "{ended}");
        w.clock.advance(9);
        w.poll(&runner);
        assert_eq!(w.status(&child), WorkflowRunStatus::Pending, "{ended}");

        w.clock.advance(1);
        w.poll(&runner);
        w.assert_ended_under(&root, &ended, &child, &expected);
        assert_eq!(w.item(a), item, "{ended}: the item is unchanged");
    }
}

#[test]
fn a_suspended_run_under_an_ended_root_stays_while_an_engine_holds_a_run_of_the_tree() {
    for (cancelling, with_dead) in [(false, false), (true, false), (true, true)] {
        let w = world(1);
        w.occupy_long("agent", "outside-run");
        let a = w.enqueue(&["finish"]);
        let runner = w.runner();
        let (root, _) = w.start_phase(&runner, a);
        let child = w.suspended_child(&root);
        let dead = with_dead.then(|| w.child_of(&root));
        if let Some(dead) = &dead {
            w.engine_takes(dead);
        }
        let held = w.child_of(&root);
        let holder = w.engine_takes(&held);
        if cancelling {
            w.ask_cancel(&held, None);
        }
        w.fail(&root);
        w.clock.advance(20);
        w.renew_lease(&held, &holder);
        w.clock.advance(RUN_TTL - 19);
        let held_as = w.status(&held);

        w.poll(&runner);
        assert_eq!(w.status(&child), WorkflowRunStatus::Waiting);
        assert!(is_run(&w.waiters("agent")[0], &child), "still in line");
        assert_eq!(w.status(&held), held_as);
        if let Some(dead) = &dead {
            assert_eq!(w.status(dead), WorkflowRunStatus::Failed);
        }

        w.end_run(&held, WorkflowRunStatus::Cancelled, None);
        w.poll(&runner);
        assert_eq!(w.status(&child), WorkflowRunStatus::Failed);
        assert!(w.waiters("agent").is_empty(), "out of line");
        assert!(w.resumes().is_empty());
    }
}

#[test]
fn a_suspended_run_is_left_alone_while_its_ended_root_has_a_lease() {
    let w = world(1);
    w.occupy_long("agent", "outside-run");
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (root, engine) = w.start_phase(&runner, a);
    let child = w.suspended_child(&root);
    w.clock.advance(20);
    w.renew_lease(&root, &engine);
    w.complete(&root);

    w.clock.advance(RUN_TTL - 19);
    w.poll(&runner);
    assert_eq!(w.status(&child), WorkflowRunStatus::Waiting, "left alone");
    w.clock.advance(20);
    w.poll(&runner);
    assert_eq!(w.status(&child), WorkflowRunStatus::Cancelled);
}

#[test]
fn a_suspended_run_is_left_alone_while_a_retry_reopens_its_root() {
    let w = world(1);
    w.occupy_long("agent", "outside-run");
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (root, _) = w.start_phase(&runner, a);
    let child = w.suspended_child(&root);
    w.fail(&root);
    w.poll(&runner);
    w.clock.advance(RUN_TTL - 5);
    let mut retried = w.item(a);
    let option = RetryOption::ResumeFrom {
        run_id: root.clone(),
        step: None,
    };
    retried.retry(option, w.clock.now()).expect("retry");
    w.update(&retried);
    assert_eq!(w.poll(&runner).started, vec![root.clone()]);

    w.clock.advance(6);
    w.poll(&runner);
    assert_eq!(w.status(&child), WorkflowRunStatus::Waiting, "left alone");

    // No engine reopened the root within the start grace.
    w.clock.advance(5);
    w.poll(&runner);
    assert_eq!(w.status(&child), WorkflowRunStatus::Failed);
    assert!(w.waiters("agent").is_empty(), "out of line");
}

#[test]
fn suspended_runs_whose_root_has_not_ended_stay_in_line() {
    let w = world(1);
    w.occupy_long("agent", "outside-run");
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (root, engine) = w.start_phase(&runner, a);
    let child = w.suspended_child(&root);
    let between = w.child_of(&root);
    let grandchild = w.suspended_child(&between);
    w.complete(&between);
    let suspended_root = w.manual_run();
    let holder = w.engine_takes(&suspended_root);
    w.suspend(&suspended_root, &holder, "agent", "build");
    w.clock.advance(20);
    w.renew_lease(&root, &engine);
    w.clock.advance(RUN_TTL - 19);

    w.poll(&runner);
    let waiters = w.waiters("agent");
    for run in [&child, &grandchild, &suspended_root] {
        assert_eq!(w.status(run), WorkflowRunStatus::Waiting);
        assert!(waiters.iter().any(|h| is_run(h, run)), "still in line");
    }
    assert!(w.resumes().is_empty());
}

#[test]
fn an_unheld_run_waiting_for_a_person_under_an_ended_root_ends() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (root, _) = w.start_phase(&runner, a);
    let child = w.child_of(&root);
    let engine = w.engine_takes(&child);
    w.open_gate(&child, &engine, "sign-off", 0);
    assert!(w
        .runs
        .release_lease(&child, &engine.token, engine.generation)
        .expect("release_lease"));
    w.complete(&root);
    run_dies(&w);

    w.poll(&runner);
    w.assert_ended_under(
        &root,
        &WorkflowRunStatus::Completed,
        &child,
        &WorkflowRunStatus::Cancelled,
    );
}

// ---------------------------------------------------------------------------
// Phases that give their place back at gates (#335)
// ---------------------------------------------------------------------------

const MERGE: &str = "merge:main";

/// One phase, `finish`, whose runs give their place back at gates.
fn yielding_world() -> World {
    let finish = PhaseDef::new("finish", "verify-and-merge", MERGE);
    let phases = Phases::new(vec![finish.finishing().yielding_at_gates()]);
    world_with(1, phases.expect("valid phases"))
}

impl World {
    /// Give `id`'s place in the merge pool back, as its run's engine does at a gate.
    fn give_back(&self, id: ItemId) {
        let mut places = self.places(MERGE).into_iter();
        let place = places.find(|p| is_item(&p.holder, id));
        let released = self.pools.release(&place.expect("the item has the place"));
        assert!(released.expect("release").is_applied());
    }

    /// Start `id`'s phase, and take its run to a gate for a person, with the place free.
    fn start_to_gate(
        &self,
        runner: &Runner<Value, FakeHost>,
        id: ItemId,
    ) -> (String, Engine, GateWait) {
        let (run, engine) = self.start_phase(runner, id);
        let gate = self.open_gate(&run, &engine, "sign-off", 0);
        self.give_back(id);
        (run, engine, gate)
    }

    /// The gate was answered, the pool is full, and `id`'s run suspends for the item's place.
    fn suspend_for_item(&self, id: ItemId, run: &str, engine: &Engine) {
        let now = self.clock.now();
        let gate = self.item(id).gate_place().expect("a gate place");
        let lease = Duration::seconds(RUN_TTL);
        let taken = self
            .pools
            .acquire(&gate.pool, &gate.holder, gate.priority, lease, now);
        assert!(taken.expect("acquire").is_none(), "the pool is full");
        let waiting = WaitingOn::Resource {
            run_id: run.to_string(),
            pool: gate.pool,
            step: "merge".into(),
            since: now.to_rfc3339(),
        };
        assert!(self
            .runs
            .set_run_waiting(run, &engine.token, engine.generation, &waiting)
            .expect("set_run_waiting"));
        assert!(self
            .runs
            .release_lease(run, &engine.token, engine.generation)
            .expect("release_lease"));
    }

    /// `a`'s run is suspended after its answered gate, and `b`'s works with the place.
    /// Returns the two runs.
    fn suspended_behind(
        &self,
        runner: &Runner<Value, FakeHost>,
        a: ItemId,
        b: ItemId,
    ) -> (String, String) {
        let (run_a, engine, gate) = self.start_to_gate(runner, a);
        let (run_b, _) = self.start_phase(runner, b);
        self.approve(&gate, &engine);
        self.suspend_for_item(a, &run_a, &engine);
        (run_a, run_b)
    }

    /// The items with a place in the merge pool.
    fn merging(&self) -> Vec<String> {
        let holders = self.holders(MERGE).into_iter();
        holders.map(|h| h.id().to_string()).collect()
    }

    /// The items in line for the merge pool, the next one first.
    fn merge_line(&self) -> Vec<String> {
        let waiters = self.waiters(MERGE).into_iter();
        waiters.map(|h| h.id().to_string()).collect()
    }
}

fn ids(items: &[ItemId]) -> Vec<String> {
    items.iter().map(ItemId::to_string).collect()
}

#[test]
fn answered_runs_go_on_in_queue_order_ahead_of_items_still_to_start() {
    let w = yielding_world();
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["finish"]);
    let c = w.enqueue(&["finish"]);
    let d = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run_a, engine_a, gate_a) = w.start_to_gate(&runner, a);
    let start = w.start_of(&run_a);
    assert_eq!(start.gate_place, w.item(a).gate_place());
    assert!(start.gate_place.is_some());
    assert_eq!(start.start_place, None, "the place stays the item's");
    assert_eq!(start.agent_pool, no_agent_pool());
    let (run_b, engine_b, gate_b) = w.start_to_gate(&runner, b);
    let (run_c, _) = w.start_phase(&runner, c);
    assert_eq!(w.merging(), ids(&[c]));

    // b's gate is answered first; a still goes before it.
    w.approve(&gate_b, &engine_b);
    w.suspend_for_item(b, &run_b, &engine_b);
    w.poll(&runner);
    assert_eq!(w.merge_line(), ids(&[b, d]));
    w.approve(&gate_a, &engine_a);
    w.suspend_for_item(a, &run_a, &engine_a);
    w.poll(&runner);
    assert_eq!(w.merge_line(), ids(&[a, b, d]));
    assert!(w.resumes().is_empty(), "c has the place");

    w.complete(&run_c);
    // A poll grants before it moves ended runs on, so c's place is free from the next one.
    let report = w.poll(&runner);
    assert!(report.started.is_empty() && report.resumed.is_empty());
    assert_eq!(w.poll(&runner).resumed, vec![run_a.clone()]);
    assert_eq!(w.merging(), ids(&[a]));
    let (resumed, resume) = w.resumes().remove(0);
    assert_eq!(resumed, run_a);
    assert_eq!(resume.gate_place, w.item(a).gate_place());
    assert_eq!(resume.agent_pool, no_agent_pool());
    let pool = PoolKey::new(MERGE);
    assert_eq!(resume.reason, ResumeReason::Granted { pool });

    w.engine_takes(&run_a);
    w.complete(&run_a);
    let report = w.poll(&runner);
    assert!(report.started.is_empty() && report.resumed.is_empty());
    let report = w.poll(&runner);
    assert_eq!(report.resumed, vec![run_b]);
    assert!(report.started.is_empty(), "d waits behind b");
    assert_eq!(w.merge_line(), ids(&[d]));
}

#[test]
fn an_answered_run_keeps_its_turn_and_gets_no_place_from_the_runner() {
    let w = yielding_world();
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["finish"]);
    let c = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run_a, engine_a, gate_a) = w.start_to_gate(&runner, a);
    let (run_b, _) = w.start_phase(&runner, b);
    assert_eq!(w.merge_line(), ids(&[c]), "a needs no place at its gate");

    // Answered, and its engine hasn't come to the next step yet.
    w.approve(&gate_a, &engine_a);
    for _ in 0..3 {
        w.clock.advance(1);
        w.poll(&runner);
        assert_eq!(w.merging(), ids(&[b]), "never over capacity");
        assert_eq!(w.merge_line(), ids(&[a, c]));
    }

    w.complete(&run_b);
    let report = w.poll(&runner);
    assert!(report.started.is_empty(), "c doesn't overtake a");
    assert!(report.resumed.is_empty(), "a's engine has its run");
    assert!(w.merging().is_empty(), "a's engine takes the place itself");
    assert_eq!(w.status(&run_a), WorkflowRunStatus::Running);
    assert_eq!(w.merge_line(), ids(&[a, c]));
}

#[test]
fn a_pause_that_lets_phases_finish_lets_an_answered_run_go_on() {
    let w = yielding_world();
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run_a, run_b) = w.suspended_behind(&runner, a, b);
    w.pause(PauseAllow::FinishPhases);
    w.poll(&runner);
    w.complete(&run_b);
    // b's item moves on in this poll; its place is granted in the next.
    w.poll(&runner);
    assert_eq!(w.poll(&runner).resumed, vec![run_a]);
}

#[test]
fn a_pause_that_allows_started_runs_lets_an_answered_run_go_on() {
    let w = yielding_world();
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run_a, run_b) = w.suspended_behind(&runner, a, b);
    w.pause(PauseAllow::StartedRuns);
    let c = w.enqueue(&["finish"]);
    w.poll(&runner);
    assert_eq!(w.merge_line(), ids(&[a]), "c, not started, stays out");
    w.complete(&run_b);
    // b's item moves on in this poll; its place is granted in the next.
    w.poll(&runner);
    assert_eq!(w.poll(&runner).resumed, vec![run_a]);
    w.assert_held(c, "finish");
}

#[test]
fn a_full_pause_holds_a_suspended_answered_run_out_of_line() {
    let w = yielding_world();
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run_a, run_b) = w.suspended_behind(&runner, a, b);
    w.pause(PauseAllow::Nothing);
    w.complete(&run_b);
    for _ in 0..2 {
        assert!(w.poll(&runner).resumed.is_empty());
        assert!(w.merge_line().is_empty(), "out of line");
        assert!(w.merging().is_empty());
    }

    w.unpause();
    w.poll(&runner);
    w.poll(&runner);
    let resumed: Vec<String> = w.resumes().into_iter().map(|(run, _)| run).collect();
    assert_eq!(resumed, vec![run_a], "resumed once");
    assert_eq!(w.merging(), ids(&[a]));
}

#[test]
fn an_answered_run_that_cannot_be_resumed_goes_back_in_line() {
    let w = yielding_world();
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["finish"]);
    let c = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run_a, run_b) = w.suspended_behind(&runner, a, b);
    w.complete(&run_b);
    w.fail_host("resume_run");
    let report = w.poll(&runner);
    assert!(report.resumed.is_empty());
    assert!(report.started.is_empty(), "c doesn't overtake a");
    assert!(w.merging().is_empty(), "the place is given back");
    assert_eq!(w.merge_line(), ids(&[a, c]));

    w.heal_host();
    assert_eq!(w.poll(&runner).resumed, vec![run_a]);
    assert_eq!(w.merging(), ids(&[a]));
}

#[test]
fn a_run_that_dies_at_its_gate_is_resumed_with_its_gate_place_and_gets_no_place() {
    let w = yielding_world();
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run_a, _, _) = w.start_to_gate(&runner, a);
    w.poll(&runner);
    run_dies(&w);
    w.poll(&runner);
    let resumes = w.resumes();
    assert_eq!(resumes.len(), 1);
    assert_eq!(resumes[0].0, run_a);
    assert_eq!(resumes[0].1.reason, ResumeReason::Died);
    assert!(resumes[0].1.gate_place.is_some());
    assert_eq!(resumes[0].1.gate_place, w.item(a).gate_place());
    assert_eq!(resumes[0].1.agent_pool, no_agent_pool());
    assert!(w.merging().is_empty(), "its gate is still open");
    assert!(w.merge_line().is_empty());
}

#[test]
fn a_place_is_kept_at_gates_when_the_host_says_so_or_cannot_say() {
    let w = yielding_world();
    let runner = w.runner();
    for failing in [false, true] {
        let a = w.enqueue(&["finish"]);
        if failing {
            w.fail_host("keeps_place_at_gates");
        } else {
            w.host.exempt.lock().unwrap().insert(a);
        }
        let (run_a, engine) = w.start_phase(&runner, a);
        assert_eq!(w.start_of(&run_a).gate_place, None);
        assert_eq!(w.item(a).gate_place(), None);

        // The answer holds for the run, whatever the host says later.
        w.heal_host();
        w.host.exempt.lock().unwrap().clear();
        w.open_gate(&run_a, &engine, "sign-off", 0);
        w.clock.advance(1);
        w.poll(&runner);
        assert_eq!(w.item(a).gate_place(), None);
        assert_eq!(w.merging(), ids(&[a]));
        w.complete(&run_a);
        w.poll(&runner);
    }
}

#[test]
fn a_cancelled_or_parked_run_leaves_the_line_for_its_place() {
    for cancelled in [true, false] {
        let w = yielding_world();
        // One attempt, so the cancelled run's item parks and doesn't line up to start again.
        let item = NewItem::new(Value::Null, plan(&["finish"])).with_max_attempts(1);
        let a = w.enqueue_item(item);
        let b = w.enqueue(&["finish"]);
        let runner = w.runner();
        let (run_a, run_b) = w.suspended_behind(&runner, a, b);
        w.poll(&runner);
        assert_eq!(w.merge_line(), ids(&[a]));

        if cancelled {
            w.ask_cancel(&run_a, None);
        } else {
            let mut item = w.item(a);
            let note = "wait".to_string();
            item.park(ParkReason::Held { note }, w.clock.now())
                .expect("park");
            w.update(&item);
        }
        w.poll(&runner);
        w.poll(&runner);
        assert!(w.item(a).is_parked());
        assert!(w.merge_line().is_empty(), "cancelled: {cancelled}");
        w.complete(&run_b);
        assert!(w.poll(&runner).resumed.is_empty());
        assert!(w.merging().is_empty());
    }
}

impl World {
    /// The holders the `queue.pool_waiting` events named for `pool`.
    fn waiting_holders(&self, pool: &str) -> Vec<Holder> {
        let events = self.host.events.lock().unwrap();
        events
            .iter()
            .filter_map(|event| match event {
                QueueEvent::PoolWaiting {
                    pool: waited,
                    holder,
                    ..
                } if waited.as_str() == pool => Some(holder.clone()),
                _ => None,
            })
            .collect()
    }
}

#[test]
fn a_suspension_for_the_items_place_names_the_item_as_waiting() {
    let w = yielding_world();
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["finish"]);
    let runner = w.runner();
    w.suspended_behind(&runner, a, b);
    w.clear_events();
    w.poll(&runner);
    let gate = w.item(a).gate_place().expect("a gate place");
    assert_eq!(w.waiting_holders(MERGE), vec![gate.holder]);
}

#[test]
fn a_run_granted_an_agent_place_is_resumed_with_its_gate_place() {
    let w = yielding_world();
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run_a, engine) = w.start_phase(&runner, a);
    let other = w.occupy("agent", "outside-run");
    w.suspend(&run_a, &engine, "agent", "review");
    w.clear_events();
    w.poll(&runner);
    assert_eq!(
        w.waiting_holders("agent"),
        vec![Holder::run(run_a.clone(), "review")]
    );

    assert!(w.pools.release(&other).expect("release").is_applied());
    assert_eq!(w.poll(&runner).resumed, vec![run_a]);
    let (_, resume) = w.resumes().remove(0);
    assert_eq!(resume.agent_pool, no_agent_pool());
    assert!(resume.gate_place.is_some());
    assert_eq!(resume.gate_place, w.item(a).gate_place());
}

#[test]
fn a_run_that_suspends_in_the_poll_that_started_it_is_resumed_with_its_gate_place() {
    let w = yielding_world();
    let a = w.enqueue(&["finish"]);
    // A start interrupted before its run was recorded: the item has its place already, so
    // the run starts after the poll has read the items and before it grants.
    let holder = Holder::queue_item(a.to_string(), "finish");
    let lease = Duration::seconds(RUN_TTL);
    let taken = w
        .pools
        .acquire(&PoolKey::new(MERGE), &holder, 0, lease, w.clock.now());
    assert!(taken.expect("acquire").is_some());

    let other = w.occupy("agent", "outside-run");
    let (pools, runs, clock) = (w.pools.clone(), w.runs.clone(), w.clock.clone());
    *w.host.on_start.lock().unwrap() = Some(Box::new(move |run_id: &str| {
        let now = clock.now();
        let generation = runs
            .acquire_lease(run_id, "engine", RUN_TTL, now)
            .expect("acquire_lease")
            .expect("the lease is free");
        let pool = PoolKey::new("agent");
        let holder = Holder::run(run_id, "review");
        let taken = pools.acquire(&pool, &holder, 0, lease, now);
        assert!(taken.expect("acquire").is_none(), "the pool is full");
        let waiting = WaitingOn::Resource {
            run_id: run_id.to_string(),
            pool,
            step: "review".into(),
            since: now.to_rfc3339(),
        };
        assert!(runs
            .set_run_waiting(run_id, "engine", generation, &waiting)
            .expect("set_run_waiting"));
        assert!(runs
            .release_lease(run_id, "engine", generation)
            .expect("release_lease"));
        assert!(pools.release(&other).expect("release").is_applied());
    }));

    let runner = w.runner();
    let report = w.poll(&runner);
    let run_a = w.run_of(a);
    assert_eq!(report.resumed, vec![run_a]);
    let (_, resume) = w.resumes().remove(0);
    assert!(resume.gate_place.is_some());
    assert_eq!(resume.gate_place, w.item(a).gate_place());
}

#[test]
fn a_retried_run_is_resumed_with_its_gate_place() {
    let w = yielding_world();
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run_a, _) = w.start_phase(&runner, a);
    w.fail(&run_a);
    w.poll(&runner);
    w.retry(
        a,
        RetryOption::ResumeFrom {
            run_id: run_a.clone(),
            step: None,
        },
    );
    assert_eq!(w.poll(&runner).started, vec![run_a]);
    let (_, resume) = w.resumes().remove(0);
    assert_eq!(resume.reason, ResumeReason::Retried { step: None });
    assert_eq!(resume.agent_pool, no_agent_pool());
    assert!(resume.gate_place.is_some());
    assert_eq!(resume.gate_place, w.item(a).gate_place());
}

#[test]
fn a_run_still_pending_is_started_again_with_its_gate_place() {
    let w = yielding_world();
    let a = w.enqueue_tries(&["finish"], 2);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    w.clock.advance(11);
    w.poll(&runner);
    assert_eq!(w.start_count(), 2);
    let again = w.start_of(&run_a);
    assert!(again.gate_place.is_some());
    assert_eq!(again.gate_place, w.item(a).gate_place());
    assert_eq!(again.agent_pool, no_agent_pool());
}

#[test]
fn a_refused_admission_for_the_merge_pool_holds_no_run_of_a_phase_without_agents() {
    let w = yielding_world();
    w.refuse_admission(MERGE, 1000);
    w.refuse_admission(NO_AGENT_POOL, 1000);
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["finish"]);
    let runner = w.runner();
    let (run_a, run_b) = w.suspended_behind(&runner, a, b);
    w.complete(&run_b);
    // A poll grants before it moves ended runs on, so b's place is free from the next one.
    w.poll(&runner);
    assert_eq!(w.poll(&runner).resumed, vec![run_a.clone()]);

    w.engine_takes(&run_a);
    run_dies(&w);
    assert_eq!(w.poll(&runner).resumed_dead, vec![run_a]);
    assert!(runner.holds().is_empty());
}

#[test]
fn a_phase_that_runs_agents_keeps_its_place_at_gates() {
    let run = PhaseDef::new("run", "ticket-to-pr", "agent")
        .running_agents()
        .yielding_at_gates();
    let w = world_with(1, Phases::new(vec![run]).expect("valid phases"));
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    assert_eq!(w.start_of(&w.run_of(a)).gate_place, None);
    assert_eq!(w.item(a).gate_place(), None);
}

// ---------------------------------------------------------------------------
// Rounds and waking (#390)
// ---------------------------------------------------------------------------

#[test]
fn an_ended_phase_moves_on_and_its_next_phase_starts_in_the_same_poll() {
    let w = world(1);
    let a = w.enqueue(&["run", "finish"]);
    let runner = w.runner_with(rounds_config());
    let (run, _) = w.start_phase(&runner, a);

    w.complete(&run);
    let report = w.poll(&runner);
    let finish = w.run_of(a);
    assert_ne!(finish, run);
    assert_eq!(report.started, vec![finish]);
    assert_eq!(report.advanced, 1);
    assert_eq!(
        w.item(a).current_phase().map(|p| p.as_str()),
        Some("finish")
    );
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));
}

#[test]
fn the_place_an_ended_phase_gives_back_goes_to_the_next_item_in_the_same_poll() {
    // A `finish` phase keeps its item's place, which the runner gives back as it moves
    // the item on: a later round grants it.
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    let b = w.enqueue(&["finish"]);
    let runner = w.runner_with(rounds_config());
    let (run_a, _) = w.start_phase(&runner, a);
    assert_eq!(w.step_of(b), Some(PhaseStep::Waiting));

    w.complete(&run_a);
    let report = w.poll(&runner);
    assert!(w.item(a).is_done());
    assert_eq!(report.started, vec![w.run_of(b)]);
}

#[test]
fn with_one_round_an_ended_phase_starts_its_next_phase_at_the_next_poll() {
    let w = world(1);
    let a = w.enqueue(&["run", "finish"]);
    let runner = w.runner_with(RunnerConfig {
        max_rounds: 1,
        ..rounds_config()
    });
    let (run, _) = w.start_phase(&runner, a);

    w.complete(&run);
    let report = w.poll(&runner);
    assert!(report.started.is_empty());
    assert_eq!(report.advanced, 1);
    assert_eq!(w.step_of(a), Some(PhaseStep::Waiting));
    let report = w.poll(&runner);
    assert_eq!(report.started, vec![w.run_of(a)]);
}

#[test]
fn rounds_stop_when_nothing_moves() {
    // Zero rounds count as one, and a poll that moves nothing ends after its first round.
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner_with(RunnerConfig {
        max_rounds: 0,
        ..rounds_config()
    });
    let (run, _) = w.start_phase(&runner, a);
    let report = w.poll(&runner);
    assert_eq!(report.advanced, 0);
    assert!(report.started.is_empty());
    w.complete(&run);
    assert_eq!(w.poll(&runner).advanced, 1);
    assert!(w.item(a).is_done());
}

/// A real-time setting: an interval far longer than any test waits, and the default wake
/// settings.
fn waking_config() -> RunnerConfig {
    RunnerConfig {
        poll_interval: std::time::Duration::from_secs(60),
        wake_check: RunnerConfig::default().wake_check,
        min_poll_gap: RunnerConfig::default().min_poll_gap,
        ..rounds_config()
    }
}

/// A world whose clock reads the real time, for a runner driven by [`Runner::run`], which
/// polls at the real time.
fn real_time_world(agent_capacity: u32) -> World {
    let w = world(agent_capacity);
    w.clock.set(chrono::Utc::now());
    w
}

/// Whether `done` holds within `limit`, looking every 20 ms.
fn within(limit: std::time::Duration, done: impl Fn() -> bool) -> bool {
    let deadline = std::time::Instant::now() + limit;
    loop {
        if done() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// How long a woken runner may take to act on an event, by the ticket's measure.
const WAKE_LIMIT: std::time::Duration = std::time::Duration::from_secs(2);

/// Stops the runner when dropped, also when the test panics, so the thread ends.
struct StopOnDrop(runkon_queue::RunnerStop);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// Run `runner` with [`Runner::run`] on a thread while `body` runs, then stop it.
fn while_running<R>(runner: &Runner<Value, FakeHost>, body: impl FnOnce() -> R) -> R {
    std::thread::scope(|scope| {
        let thread = scope.spawn(|| runner.run());
        let out = {
            let _stop = StopOnDrop(runner.stop_handle());
            body()
        };
        thread
            .join()
            .expect("the runner thread")
            .expect("the runner ends cleanly");
        out
    })
}

/// A runner of `w` with a 60 s interval, watching the world's wake counter.
fn watching_runner(w: &World) -> Runner<Value, FakeHost> {
    w.runner_with(waking_config())
        .watch(Arc::clone(&w.wake) as Arc<dyn WakeSignal>)
}

#[test]
fn a_waiting_item_starts_soon_after_a_place_is_given_back() {
    let w = real_time_world(1);
    let outside = w.occupy("agent", "outside-run");
    let a = w.enqueue(&["run"]);
    let runner = watching_runner(&w);
    w.poll(&runner);
    assert_eq!(w.step_of(a), Some(PhaseStep::Waiting));

    while_running(&runner, || {
        assert!(w.pools.release(&outside).expect("release").is_applied());
        assert!(
            within(WAKE_LIMIT, || w.step_of(a) == Some(PhaseStep::Running)),
            "a starts"
        );
    });
}

#[test]
fn a_suspended_run_goes_on_soon_after_a_place_is_given_back() {
    let w = real_time_world(1);
    let runner = watching_runner(&w);
    let (run, other) = w.suspended_item(&runner);
    w.poll(&runner);
    assert!(w.resumes().is_empty());

    while_running(&runner, || {
        assert!(w.pools.release(&other).expect("release").is_applied());
        assert!(
            within(WAKE_LIMIT, || w.resumes().iter().any(|(r, _)| *r == run)),
            "the run is resumed"
        );
    });
}

#[test]
fn an_ended_run_moves_its_item_on_soon_after() {
    let w = real_time_world(1);
    let a = w.enqueue(&["run", "finish"]);
    let runner = watching_runner(&w);
    let (run, _) = w.start_phase(&runner, a);

    while_running(&runner, || {
        w.complete(&run);
        assert!(
            within(WAKE_LIMIT, || {
                w.item(a).current_phase() == Some(&"finish".into())
                    && w.step_of(a) == Some(PhaseStep::Running)
            }),
            "a's next phase starts"
        );
    });
}

#[test]
fn an_answered_gate_is_seen_soon_after() {
    let w = real_time_world(1);
    let a = w.enqueue(&["run"]);
    let runner = watching_runner(&w);
    let (run, engine) = w.start_phase(&runner, a);
    let step = w.gate_row(&run, &engine);
    // The gate names its step row, so the runner sees it open until it is answered.
    let gate = GateWait {
        run_id: run.clone(),
        step_id: Some(step.clone()),
        gate_name: "approve".into(),
        kind: GateKind::HumanApproval,
        prompt: None,
        options: vec![],
        approvals_needed: None,
        since: w.clock.now().to_rfc3339(),
    };
    assert!(w
        .runs
        .set_run_waiting(
            &run,
            &engine.token,
            engine.generation,
            &WaitingOn::Person(gate)
        )
        .expect("set_run_waiting"));
    w.poll(&runner);
    assert!(matches!(w.step_of(a), Some(PhaseStep::Gated { .. })));

    while_running(&runner, || {
        // The engine goes on first, so a poll in between still sees the gate open, and
        // the answer is what wakes the runner.
        assert!(w
            .runs
            .clear_run_waiting(&run, &engine.token, engine.generation)
            .expect("clear_run_waiting"));
        assert_eq!(
            w.runs
                .approve_gate(&run, &step, "a person", None, None, w.clock.now())
                .expect("approve_gate"),
            GateAnswer::Recorded
        );
        assert!(
            within(WAKE_LIMIT, || w.step_of(a) == Some(PhaseStep::Running)),
            "a goes on from its gate"
        );
    });
}

#[test]
fn an_added_item_starts_soon_after() {
    let w = real_time_world(1);
    let runner = watching_runner(&w);
    w.poll(&runner);

    while_running(&runner, || {
        // Past the first poll of `run`, so only a wake-up starts the item before the interval.
        std::thread::sleep(std::time::Duration::from_millis(300));
        let a = w.enqueue(&["run"]);
        assert!(
            within(WAKE_LIMIT, || w.step_of(a) == Some(PhaseStep::Running)),
            "a starts"
        );
    });
}

#[test]
fn a_waiting_item_starts_soon_after_its_pool_is_made_larger() {
    let w = real_time_world(1);
    w.occupy("agent", "outside-run");
    let a = w.enqueue(&["run"]);
    let runner = watching_runner(&w);
    w.poll(&runner);
    assert_eq!(w.step_of(a), Some(PhaseStep::Waiting));

    while_running(&runner, || {
        w.pools
            .set_capacity(&PoolKey::new("agent"), 2, None, chrono::Utc::now())
            .expect("set_capacity");
        assert!(
            within(WAKE_LIMIT, || w.step_of(a) == Some(PhaseStep::Running)),
            "a starts"
        );
    });
}

/// Raises the wake counter once when an armed method is called, as an event in another
/// process during that step of a poll.
struct Raiser {
    wake: Arc<WakeCounter>,
    armed: Mutex<HashSet<&'static str>>,
}

impl PoolHook for Raiser {
    fn before(&self, method: &'static str) -> Result<(), PoolError> {
        // A renewal that finds its place gone reinstates it: the same step of a poll.
        let step = if method == "reinstate" {
            "renew"
        } else {
            method
        };
        if self.armed.lock().unwrap().remove(step) {
            self.wake.raise();
        }
        Ok(())
    }
}

/// Where in a poll a signal is raised, for [`a_signal_raised_at_any_step_of_a_poll_is_not_lost`].
#[derive(Debug, Clone, Copy)]
enum RaiseAt {
    /// After the mark, before the heartbeat.
    BeforeHeartbeat,
    /// While the runner renews the place of a running phase.
    Renew,
    /// While it reaps expired places.
    Reap,
    /// While it grants: in the pool's line, in the host's admission, `prepare` and start.
    GrantLine,
    GrantAdmit,
    GrantPrepare,
    GrantStart,
    /// While it advances: as it gives back the place of a phase that ended.
    Advance,
    /// Right after the poll.
    AfterPoll,
}

#[test]
fn a_signal_raised_at_any_step_of_a_poll_is_not_lost() {
    use RaiseAt::*;
    for at in [
        BeforeHeartbeat,
        Renew,
        Reap,
        GrantLine,
        GrantAdmit,
        GrantPrepare,
        GrantStart,
        Advance,
        AfterPoll,
    ] {
        let w = world(1);
        let pools = Arc::new(HookedPools {
            inner: Arc::clone(&w.pools),
            hook: Raiser {
                wake: Arc::clone(&w.wake),
                armed: Mutex::default(),
            },
        });
        let runner = Runner::start(
            RunnerStores {
                pools: Arc::clone(&pools) as Arc<dyn PoolStore>,
                ..w.stores()
            },
            Arc::clone(&w.host),
            RunnerInfo::new("test host"),
            RunnerConfig {
                min_poll_gap: std::time::Duration::from_millis(50),
                max_rounds: 1,
                ..waking_config()
            },
            w.clock.now(),
        )
        .expect("start")
        .watch(Arc::clone(&w.wake) as Arc<dyn WakeSignal>);

        // A `finish` phase keeps its item's place, which the runner renews each poll.
        let a = w.enqueue(&["finish"]);
        let (run, _) = w.start_phase(&runner, a);
        match at {
            GrantLine | GrantAdmit | GrantPrepare | GrantStart => {
                w.enqueue(&["run"]);
            }
            Advance => w.complete(&run),
            _ => {}
        }

        let mark = runner.wake_mark();
        let started = std::time::Instant::now();
        match at {
            BeforeHeartbeat => w.wake.raise(),
            Renew => {
                pools.hook.armed.lock().unwrap().insert("renew");
            }
            Reap => {
                pools.hook.armed.lock().unwrap().insert("reap_expired");
            }
            GrantLine => {
                pools.hook.armed.lock().unwrap().insert("join");
            }
            GrantAdmit => {
                let wake = Arc::clone(&w.wake);
                *w.host.on_admit.lock().unwrap() = Some(Box::new(move || wake.raise()));
            }
            GrantPrepare => {
                let wake = Arc::clone(&w.wake);
                *w.host.on_prepare.lock().unwrap() = Some(Box::new(move || wake.raise()));
            }
            GrantStart => {
                let wake = Arc::clone(&w.wake);
                *w.host.on_start_run.lock().unwrap() = Some(Box::new(move || wake.raise()));
            }
            Advance => {
                pools.hook.armed.lock().unwrap().insert("release");
            }
            AfterPoll => {}
        }
        w.poll(&runner);
        if matches!(at, AfterPoll) {
            w.wake.raise();
        }
        assert!(
            pools.hook.armed.lock().unwrap().is_empty(),
            "{at:?}: the step ran"
        );
        assert!(!runner.wait_for_next_poll(&mark, started), "{at:?}");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "{at:?}: woken, not by the interval"
        );
    }
}

#[test]
fn a_poll_that_changes_nothing_does_not_raise_the_signal() {
    let w = world(1);
    let a = w.enqueue(&["finish"]);
    w.enqueue_item(
        NewItem::new(Value::Null, plan(&["run"])).depending_on(vec![ItemRef::external("pr", "1")]),
    );
    let runner = watching_runner(&w);
    w.start_phase(&runner, a);
    w.poll(&runner);

    let mark = runner.wake_mark();
    w.clock.advance(5);
    w.poll(&runner);
    w.poll(&runner);
    assert_eq!(
        runner.wake_mark(),
        mark,
        "the runner's own idle polls raise nothing"
    );
}

/// The world's runner store, counting heartbeats: one per poll.
struct CountingBeats {
    inner: Arc<InMemoryQueueStore>,
    beats: AtomicUsize,
}

impl RunnerStore for CountingBeats {
    fn acquire_runner(
        &self,
        info: &RunnerInfo,
        lease: Duration,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<runkon_queue::RunnerClaim, QueueError> {
        self.inner.acquire_runner(info, lease, now)
    }
    fn heartbeat(
        &self,
        lease: &runkon_queue::RunnerLease,
        ttl: Duration,
        holds: &[runkon_queue::PoolHold],
        start_holds: &[StartHold],
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<runkon_queue::RunnerBeat>, QueueError> {
        self.beats.fetch_add(1, Ordering::SeqCst);
        self.inner.heartbeat(lease, ttl, holds, start_holds, now)
    }
    fn request_stop(&self, now: chrono::DateTime<chrono::Utc>) -> Result<bool, QueueError> {
        self.inner.request_stop(now)
    }
    fn cancel_stop(&self, now: chrono::DateTime<chrono::Utc>) -> Result<bool, QueueError> {
        self.inner.cancel_stop(now)
    }
    fn drop_holds(&self, now: chrono::DateTime<chrono::Utc>) -> Result<bool, QueueError> {
        self.inner.drop_holds(now)
    }
    fn release_runner(
        &self,
        lease: &runkon_queue::RunnerLease,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<()>, QueueError> {
        self.inner.release_runner(lease, now)
    }
    fn runner(&self) -> Result<Option<runkon_queue::RunnerRecord>, QueueError> {
        self.inner.runner()
    }
    fn set_paused(
        &self,
        paused: Option<Pause>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<Pause>, QueueError> {
        self.inner.set_paused(paused, now)
    }
    fn pause(&self) -> Result<Option<Pause>, QueueError> {
        self.inner.pause()
    }
    fn run_resumes(&self, run_id: &str) -> Result<u32, QueueError> {
        self.inner.run_resumes(run_id)
    }
    fn record_resume(
        &self,
        run_id: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<u32, QueueError> {
        self.inner.record_resume(run_id, now)
    }
    fn clear_resumes(&self, run_id: &str) -> Result<bool, QueueError> {
        self.inner.clear_resumes(run_id)
    }
    fn gate_death(&self, run_id: &str) -> Result<Option<GateDeath>, QueueError> {
        self.inner.gate_death(run_id)
    }
    fn set_gate_death(
        &self,
        run_id: &str,
        death: Option<GateDeath>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), QueueError> {
        self.inner.set_gate_death(run_id, death, now)
    }
}

/// A runner of `w` with `config`, watching the world's counter, whose heartbeats `beats`
/// counts.
fn counted_runner(
    w: &World,
    config: RunnerConfig,
) -> (Runner<Value, FakeHost>, Arc<CountingBeats>) {
    let beats = Arc::new(CountingBeats {
        inner: Arc::clone(&w.queue),
        beats: AtomicUsize::new(0),
    });
    let runner = Runner::start(
        RunnerStores {
            runner: Arc::clone(&beats) as Arc<dyn RunnerStore>,
            ..w.stores()
        },
        Arc::clone(&w.host),
        RunnerInfo::new("test host"),
        config,
        w.clock.now(),
    )
    .expect("start")
    .watch(Arc::clone(&w.wake) as Arc<dyn WakeSignal>);
    (runner, beats)
}

#[test]
fn an_idle_runner_polls_no_more_often_than_its_interval() {
    let w = real_time_world(1);
    let (runner, beats) = counted_runner(
        &w,
        RunnerConfig {
            poll_interval: std::time::Duration::from_secs(1),
            ..waking_config()
        },
    );
    let before = w.wake.wake_count().expect("count");
    while_running(&runner, || {
        std::thread::sleep(std::time::Duration::from_millis(2_500));
    });
    // Polls at 0 s, after 1 s and after 2 s at the most.
    let polls = beats.beats.load(Ordering::SeqCst);
    assert!((1..=3).contains(&polls), "{polls} polls");
    assert_eq!(w.wake.wake_count().expect("count"), before);
}

#[test]
fn a_thousand_signals_in_a_second_give_a_few_polls() {
    let w = real_time_world(1);
    let (runner, beats) = counted_runner(&w, waking_config());
    while_running(&runner, || {
        assert!(within(WAKE_LIMIT, || beats.beats.load(Ordering::SeqCst) >= 1));
        let start = std::time::Instant::now();
        for i in 0..1_000u32 {
            w.wake.raise();
            let next = start + std::time::Duration::from_micros(900) * (i + 1);
            std::thread::sleep(next.saturating_duration_since(std::time::Instant::now()));
        }
        // Let every poll the signals cause run.
        std::thread::sleep(std::time::Duration::from_millis(1_600));
    });
    // The first poll, one after the minimum gap, and one more when signals came during it.
    let polls = beats.beats.load(Ordering::SeqCst);
    assert!((2..=3).contains(&polls), "{polls} polls");
}

#[test]
fn a_runner_with_no_signal_waits_its_interval() {
    let w = world(1);
    let runner = w.runner_with(RunnerConfig {
        poll_interval: std::time::Duration::from_millis(200),
        ..waking_config()
    });
    let mark = runner.wake_mark();
    let started = std::time::Instant::now();
    w.wake.raise();
    assert!(!runner.wait_for_next_poll(&mark, started));
    assert!(started.elapsed() >= std::time::Duration::from_millis(200));
}

#[test]
fn a_stop_ends_the_wait_for_the_next_poll() {
    let w = world(1);
    let runner = watching_runner(&w);
    let stop = runner.stop_handle();
    let mark = runner.wake_mark();
    let started = std::time::Instant::now();
    let stopper = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(100));
        stop.stop();
    });
    assert!(runner.wait_for_next_poll(&mark, started));
    stopper.join().expect("stopper");
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
}

#[test]
fn a_signal_never_starts_a_poll_before_the_minimum_gap() {
    let w = world(1);
    let runner = w
        .runner_with(RunnerConfig {
            min_poll_gap: std::time::Duration::from_millis(300),
            ..waking_config()
        })
        .watch(Arc::clone(&w.wake) as Arc<dyn WakeSignal>);
    let mark = runner.wake_mark();
    let started = std::time::Instant::now();
    w.wake.raise();
    assert!(!runner.wait_for_next_poll(&mark, started));
    let waited = started.elapsed();
    assert!(
        waited >= std::time::Duration::from_millis(300),
        "{waited:?}"
    );
    assert!(waited < std::time::Duration::from_secs(10), "{waited:?}");
}

/// The SQLite stores on one file, as two processes open them: the runner's, and another
/// that makes the events.
#[cfg(feature = "sqlite")]
mod across_processes {
    use super::*;
    use runkon_pool::{SchemaStore as PoolSchemaStore, SqlitePoolStore, SqliteWakeSignal};
    use runkon_queue::{SchemaStore as QueueSchemaStore, SqliteQueueStore};
    use runkon_test_support::sql::file_shared;

    struct Database {
        _dir: tempfile::TempDir,
        path: std::path::PathBuf,
    }

    fn database() -> Database {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("queue.db");
        let pools = SqlitePoolStore::open(&path, pool_specs(1)).expect("open the pools");
        PoolSchemaStore::migrate(&pools).expect("migrate the pools");
        let queue = SqliteQueueStore::open(&path).expect("open the queue");
        QueueSchemaStore::migrate(&queue).expect("migrate the queue");
        Database { _dir: dir, path }
    }

    /// The other process's stores, each on a connection of its own as `open` makes it, whose
    /// SQL the query plan check records.
    fn other(db: &Database) -> (SqlitePoolStore, SqliteQueueStore) {
        (
            SqlitePoolStore::open_checked(file_shared(&db.path), pool_specs(1))
                .expect("open the pools"),
            SqliteQueueStore::open_checked(file_shared(&db.path)).expect("open the queue"),
        )
    }

    /// The runner's process: its own stores on the file, the world's runs and host, and the
    /// wake signal of the file.
    fn sqlite_runner(w: &World, db: &Database) -> Runner<Value, FakeHost> {
        let queue = Arc::new(
            SqliteQueueStore::open_checked(file_shared(&db.path)).expect("open the queue"),
        );
        let pools = SqlitePoolStore::open_checked(file_shared(&db.path), pool_specs(1))
            .expect("open the pools");
        Runner::start(
            RunnerStores {
                queue: Arc::clone(&queue) as Arc<dyn QueueStore>,
                runner: queue as Arc<dyn RunnerStore>,
                pools: Arc::new(pools) as Arc<dyn PoolStore>,
                runs: Arc::clone(&w.runs) as Arc<dyn WorkflowPersistence>,
            },
            Arc::clone(&w.host),
            RunnerInfo::new("test host"),
            waking_config(),
            chrono::Utc::now(),
        )
        .expect("start")
        .watch(Arc::new(
            SqliteWakeSignal::open(&db.path).expect("open the signal"),
        ))
    }

    fn step_of(queue: &SqliteQueueStore, id: ItemId) -> Option<PhaseStep> {
        match queue.get(&id).expect("get").expect("the item").phase {
            PhaseState::InPhase { step, .. } => Some(step),
            _ => None,
        }
    }

    fn enqueue(queue: &SqliteQueueStore, phases: &[&str]) -> ItemId {
        queue
            .enqueue(NewItem::new(Value::Null, plan(phases)), chrono::Utc::now())
            .expect("enqueue")
            .id
    }

    #[test]
    fn a_later_item_the_host_ranks_first_gets_the_next_place_in_sqlite_stores() {
        let w = world(1);
        let db = database();
        let (pools, queue) = other(&db);
        let (pools, queue) = (Arc::new(pools), Arc::new(queue));
        let now = w.clock.now();
        let runner = Runner::start(
            RunnerStores {
                queue: Arc::clone(&queue) as Arc<dyn QueueStore>,
                runner: Arc::clone(&queue) as Arc<dyn RunnerStore>,
                pools: Arc::clone(&pools) as Arc<dyn PoolStore>,
                runs: Arc::clone(&w.runs) as Arc<dyn WorkflowPersistence>,
            },
            Arc::clone(&w.host),
            RunnerInfo::new("test host"),
            config(),
            now,
        )
        .expect("start");
        let agent = PoolKey::new("agent");
        let outside = pools
            .acquire(
                &agent,
                &Holder::run("outside-run", "elsewhere"),
                0,
                Duration::seconds(RUN_TTL),
                now,
            )
            .expect("acquire")
            .expect("the pool has room");
        let add = || {
            let item = NewItem::new(Value::Null, plan(&["run"]));
            queue.enqueue(item, now).expect("enqueue").id
        };
        let (a, b) = (add(), add());
        w.rank(move |item, _, _, _| if item.id == b { -1 } else { item.position });

        runner.poll_once(now).expect("poll");
        let line: Vec<_> = pools
            .status(now)
            .expect("status")
            .into_iter()
            .filter(|s| s.pool == agent)
            .flat_map(|s| s.waiters)
            .collect();
        assert!(is_item(&line[0].holder, b), "b waits ahead of a");
        assert_eq!(line[0].priority, -1);

        assert!(pools.release(&outside).expect("release").is_applied());
        let report = runner.poll_once(now).expect("poll");
        assert_eq!(report.started.len(), 1);
        assert_eq!(step_of(&queue, b), Some(PhaseStep::Running));
        assert_eq!(step_of(&queue, a), Some(PhaseStep::Waiting));
    }

    #[test]
    fn another_process_wakes_the_runner_with_a_place_an_item_and_a_larger_pool() {
        let w = real_time_world(1);
        let db = database();
        let (pools, queue) = other(&db);
        let agent = PoolKey::new("agent");
        let outside = pools
            .acquire(
                &agent,
                &Holder::run("outside-run", "elsewhere"),
                0,
                Duration::minutes(10),
                chrono::Utc::now(),
            )
            .expect("acquire")
            .expect("the pool has room");
        let a = enqueue(&queue, &["run"]);
        let runner = sqlite_runner(&w, &db);

        while_running(&runner, || {
            assert!(
                within(WAKE_LIMIT, || step_of(&queue, a)
                    == Some(PhaseStep::Waiting)),
                "a waits for the agent pool"
            );
            // A place given back.
            assert!(pools.release(&outside).expect("release").is_applied());
            assert!(
                within(WAKE_LIMIT, || step_of(&queue, a)
                    == Some(PhaseStep::Running)),
                "a starts"
            );

            // An item added, in a pool with room.
            let b = enqueue(&queue, &["finish"]);
            assert!(
                within(WAKE_LIMIT, || step_of(&queue, b)
                    == Some(PhaseStep::Running)),
                "b starts"
            );

            // A pool made larger: a holds the agent pool's one place.
            let c = enqueue(&queue, &["run"]);
            assert!(
                within(WAKE_LIMIT, || step_of(&queue, c)
                    == Some(PhaseStep::Waiting)),
                "c waits for the agent pool"
            );
            pools
                .set_capacity(&agent, 2, None, chrono::Utc::now())
                .expect("set_capacity");
            assert!(
                within(WAKE_LIMIT, || step_of(&queue, c)
                    == Some(PhaseStep::Running)),
                "c starts"
            );
        });
    }

    fn run_in(queue: &SqliteQueueStore, id: ItemId) -> String {
        match queue.get(&id).expect("get").expect("the item").phase {
            PhaseState::InPhase {
                run_id: Some(run_id),
                ..
            } => run_id,
            other => panic!("item {id} has no phase run: {other:?}"),
        }
    }

    /// What an engine does when it takes `run_id`, as [`World::engine_takes`], with the
    /// start place in `pools`.
    fn engine_takes_in(w: &World, pools: &SqlitePoolStore, run_id: &str) {
        let now = w.clock.now();
        let token = ulid::Ulid::new().to_string();
        let generation = w
            .runs
            .acquire_lease(run_id, &token, RUN_TTL, now)
            .expect("acquire_lease")
            .expect("the lease is free");
        let _ = w
            .runs
            .update_run_status_fenced(
                run_id,
                &token,
                generation,
                WorkflowRunStatus::Running,
                None,
                None,
                now,
            )
            .expect("mark running");
        let start = w
            .host
            .starts
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(id, _)| id == run_id)
            .and_then(|(_, start)| start.start_place.clone());
        if let Some(place) = start {
            let _ = pools
                .transfer(
                    &place,
                    &Holder::run(run_id, "<start>"),
                    Duration::seconds(RUN_TTL),
                    now,
                )
                .expect("transfer");
        }
    }

    /// `run_id` completes, giving back the places it holds in `pools`.
    fn complete_in(w: &World, pools: &SqlitePoolStore, run_id: &str) {
        let now = w.clock.now();
        for status in pools.status(now).expect("status") {
            for place in status.places {
                if matches!(&place.holder, Holder::Run { run_id: r, .. } if r == run_id) {
                    let _ = pools.release(&place).expect("release");
                }
            }
        }
        let _ = w
            .runs
            .update_run_status(run_id, WorkflowRunStatus::Completed, None, None, now)
            .expect("update_run_status");
    }

    #[test]
    fn an_after_hold_on_the_last_phase_lets_the_earlier_ones_run_in_sqlite_stores() {
        let w = world(1);
        let db = database();
        let (pools, queue) = other(&db);
        let (pools, queue) = (Arc::new(pools), Arc::new(queue));
        let now = w.clock.now();
        let runner = Runner::start(
            RunnerStores {
                queue: Arc::clone(&queue) as Arc<dyn QueueStore>,
                runner: Arc::clone(&queue) as Arc<dyn RunnerStore>,
                pools: Arc::clone(&pools) as Arc<dyn PoolStore>,
                runs: Arc::clone(&w.runs) as Arc<dyn WorkflowPersistence>,
            },
            Arc::clone(&w.host),
            RunnerInfo::new("test host"),
            config(),
            now,
        )
        .expect("start");
        let target = queue
            .enqueue(NewItem::new(Value::Null, plan(&["check"])), now)
            .expect("enqueue")
            .id;
        let held = queue
            .enqueue(NewItem::new(Value::Null, plan(&["run", "finish"])), now)
            .expect("enqueue")
            .id;
        let mut item = queue.get(&held).expect("get").expect("the item");
        item.set_after_hold(
            AfterHold::on(target).at_phase("finish"),
            |id| Ok(queue.get(id)?.map(|i| AfterTarget::of(&i))),
            now,
        )
        .expect("set_after_hold");
        assert!(queue.update(&item, now).expect("update").is_applied());
        let phase_of = |id: ItemId| {
            queue
                .get(&id)
                .expect("get")
                .expect("the item")
                .current_phase()
                .cloned()
        };
        let polls = |n: usize| {
            for _ in 0..n {
                runner.poll_once(now).expect("poll");
            }
        };

        polls(1);
        assert_eq!(phase_of(held), Some("run".into()));
        assert_eq!(step_of(&queue, held), Some(PhaseStep::Running));
        let run_target = run_in(&queue, target);
        engine_takes_in(&w, &pools, &run_target);
        let run_held = run_in(&queue, held);
        engine_takes_in(&w, &pools, &run_held);
        complete_in(&w, &pools, &run_held);
        polls(3);
        assert_eq!(phase_of(held), Some("finish".into()));
        assert_eq!(step_of(&queue, held), Some(PhaseStep::Waiting));
        let item = queue.get(&held).expect("get").expect("the item");
        let after = item.after.clone().expect("still held");
        assert_eq!(after.phase, Some("finish".into()));
        let status = after_status(&after, queue.get(&target).expect("get").as_ref(), now);
        let facts = WaitFacts {
            after: Some(status),
            ..WaitFacts::default()
        };
        assert_eq!(
            wait_for(&item, &facts, now),
            Some(Wait::After {
                item: target,
                phase: Some("finish".into())
            })
        );

        complete_in(&w, &pools, &run_target);
        polls(4);
        let item = queue.get(&held).expect("get").expect("the item");
        assert_eq!(item.after, None, "released");
        assert_eq!(phase_of(held), Some("finish".into()));
        assert_eq!(step_of(&queue, held), Some(PhaseStep::Running));
    }

    #[test]
    fn a_signal_raised_while_no_runner_is_live_is_seen_by_the_next_one() {
        let w = real_time_world(1);
        let db = database();
        let (_, queue) = other(&db);
        let signal = SqliteWakeSignal::open(&db.path).expect("open the signal");
        let before = signal.wake_count().expect("count");
        let a = enqueue(&queue, &["run"]);
        assert!(
            signal.wake_count().expect("count") > before,
            "the signal is stored"
        );

        let runner = sqlite_runner(&w, &db);
        while_running(&runner, || {
            assert!(
                within(WAKE_LIMIT, || step_of(&queue, a)
                    == Some(PhaseStep::Running)),
                "a starts without waiting an interval"
            );
        });
    }

    #[test]
    fn a_mark_that_runs_out_is_cleared_and_announced_in_sqlite_stores() {
        let w = world(1);
        let db = database();
        let (pools, queue) = other(&db);
        let (pools, queue) = (Arc::new(pools), Arc::new(queue));
        let runner = Runner::start(
            RunnerStores {
                queue: Arc::clone(&queue) as Arc<dyn QueueStore>,
                runner: Arc::clone(&queue) as Arc<dyn RunnerStore>,
                pools: Arc::clone(&pools) as Arc<dyn PoolStore>,
                runs: Arc::clone(&w.runs) as Arc<dyn WorkflowPersistence>,
            },
            Arc::clone(&w.host),
            RunnerInfo::new("test host"),
            config(),
            w.clock.now(),
        )
        .expect("start");
        // The other process parks the item and marks it.
        let (_, other_queue) = other(&db);
        let a = enqueue(&other_queue, &["run"]);
        let now = w.clock.now();
        let mut item = other_queue.get(&a).expect("get").expect("the item");
        item.park(
            ParkReason::Failed {
                phase: Some("run".into()),
                run_id: None,
                error: "verify failed".into(),
            },
            now,
        )
        .expect("park");
        let until = now + Duration::seconds(60);
        item.mark_being_fixed("repairing the flaky test", Some("dana".into()), until, now)
            .expect("mark");
        assert!(other_queue.update(&item, now).expect("update").is_applied());
        let marked = other_queue
            .get(&a)
            .expect("get")
            .expect("the item")
            .park
            .expect("parked");
        assert!(marked.being_fixed.is_some());

        w.clock.advance(30);
        runner.poll_once(w.clock.now()).expect("poll");
        let stored = other_queue.get(&a).expect("get").expect("the item");
        assert_eq!(stored.park, Some(marked.clone()), "the mark stays");
        assert!(w.being_fixed_ended(a).is_empty());

        w.clock.advance(30);
        runner.poll_once(w.clock.now()).expect("poll");
        let stored = other_queue.get(&a).expect("get").expect("the item");
        assert_eq!(
            stored.park.expect("still parked").being_fixed,
            None,
            "the store wrote the mark cleared"
        );
        assert_eq!(w.being_fixed_ended(a), vec![ended_event(a, &marked)]);

        runner.poll_once(w.clock.now()).expect("poll");
        assert_eq!(w.being_fixed_ended(a).len(), 1, "sent once");
    }
}

// ---------------------------------------------------------------------------
// Sending an item back to an earlier phase
// ---------------------------------------------------------------------------

/// `check` (remembered), `run` (the agent pool), `prepare` (remembered, its own merge lane)
/// and `merge` (the main merge lane). `prepare` takes at most `prepare_max` send-backs and
/// `run` at most `run_max`.
fn send_back_phases(run_max: u32, prepare_max: u32) -> Phases {
    Phases::new(vec![
        PhaseDef::new("check", "check-ticket", "check").remembered(),
        PhaseDef::new("run", "ticket-to-pr", "agent")
            .running_agents()
            .with_max_send_backs(run_max),
        PhaseDef::new("prepare", "prepare-merge", "merge:prepare")
            .remembered()
            .with_max_send_backs(prepare_max),
        PhaseDef::new("merge", "verify-and-merge", "merge:main"),
    ])
    .expect("valid phases")
}

/// A world with [`send_back_phases`] at the default limits.
fn send_back_world() -> World {
    world_with(1, send_back_phases(3, 3))
}

/// The item's phase, step and run, as `queue` has it.
fn where_on(queue: &dyn QueueStore, id: ItemId) -> Option<(String, PhaseStep, Option<String>)> {
    let item = queue.get(&id).expect("get").expect("the item exists");
    match item.phase {
        PhaseState::InPhase {
            name, step, run_id, ..
        } => Some((name.to_string(), step, run_id)),
        _ => None,
    }
}

/// A send-back to `phase` of `kind`, with a text naming it.
fn sent_back_to(phase: &str, kind: &str) -> RunVerdict {
    RunVerdict::send_back(phase, kind, format!("{kind}: go back to {phase}"))
}

impl World {
    /// Have the host answer the runs of `phase` with `verdicts`, one each, in order.
    fn answer_in(&self, phase: &str, verdicts: Vec<RunVerdict>) {
        let mut queued = self.host.phase_verdicts.lock().unwrap();
        queued.entry(phase.into()).or_default().extend(verdicts);
    }

    /// The phases `create_run` made a run of for the item, in order, with the item's
    /// send-backs as `create_run` saw them.
    fn created_for(&self, id: ItemId) -> Vec<(String, Vec<SendBack>)> {
        let created = self.host.created_for.lock().unwrap();
        created
            .iter()
            .filter(|(item, ..)| *item == id)
            .map(|(_, phase, send_backs)| (phase.to_string(), send_backs.clone()))
            .collect()
    }

    /// The phases `create_run` made a run of for the item, in order.
    fn phases_run(&self, id: ItemId) -> Vec<String> {
        self.created_for(id).into_iter().map(|(p, _)| p).collect()
    }

    /// A runner over `queue` and `runner`, with the world's pools and runs.
    fn runner_over(
        &self,
        queue: Arc<dyn QueueStore>,
        runner: Arc<dyn RunnerStore>,
    ) -> Runner<Value, FakeHost> {
        Runner::start(
            RunnerStores {
                queue,
                runner,
                ..self.stores()
            },
            Arc::clone(&self.host),
            RunnerInfo::new("test host"),
            config(),
            self.clock.now(),
        )
        .expect("the runner starts")
    }

    /// Poll `runner` over `queue` until the item runs `phase`, at most five times, and
    /// return the run.
    fn running_on(
        &self,
        queue: &dyn QueueStore,
        runner: &Runner<Value, FakeHost>,
        id: ItemId,
        phase: &str,
    ) -> String {
        for _ in 0..5 {
            match where_on(queue, id) {
                Some((at, PhaseStep::Running, Some(_))) if at == phase => break,
                _ => {
                    self.poll(runner);
                }
            }
        }
        match where_on(queue, id) {
            Some((at, PhaseStep::Running, Some(run))) if at == phase => run,
            other => panic!("item {id} doesn't run {phase}: {other:?}"),
        }
    }

    /// Run the item's `phase` on `queue`: poll until it runs, let an engine complete the
    /// run, and poll once more so the runner acts on the host's verdict. Returns the run.
    fn pass_on(
        &self,
        queue: &dyn QueueStore,
        runner: &Runner<Value, FakeHost>,
        id: ItemId,
        phase: &str,
    ) -> String {
        let run = self.running_on(queue, runner, id, phase);
        self.engine_takes(&run);
        self.complete(&run);
        self.poll(runner);
        run
    }

    /// [`pass_on`](Self::pass_on) on the world's queue.
    fn pass(&self, runner: &Runner<Value, FakeHost>, id: ItemId, phase: &str) -> String {
        self.pass_on(&*self.queue, runner, id, phase)
    }

    /// The `queue.item_sent_back` events about the item: from, to and the record.
    fn sent_back_events(&self, id: ItemId) -> Vec<(String, String, SendBack)> {
        let events = self.host.events.lock().unwrap();
        events
            .iter()
            .filter_map(|event| match event {
                QueueEvent::ItemSentBack {
                    item,
                    from,
                    to,
                    record,
                } if *item == id => Some((from.to_string(), to.to_string(), record.clone())),
                _ => None,
            })
            .collect()
    }
}

/// Sent back from its last phase to an earlier one, the item waits there with no run, never
/// parked; the phases from there run again in order, and the item finishes.
fn sent_back_from_the_last_phase_runs_again_in_order(
    w: &World,
    queue: Arc<dyn QueueStore>,
    runner_store: Arc<dyn RunnerStore>,
) {
    let new = NewItem::new(Value::Null, plan(&["check", "run", "prepare", "merge"]));
    let id = queue.enqueue(new, w.clock.now()).expect("enqueue").id;
    let runner = w.runner_over(Arc::clone(&queue), runner_store);
    w.answer_in("merge", vec![sent_back_to("run", "base_moved")]);

    for phase in ["check", "run", "prepare"] {
        w.pass_on(&*queue, &runner, id, phase);
    }
    let merge_run = w.pass_on(&*queue, &runner, id, "merge");
    let item = queue.get(&id).expect("get").expect("the item");
    assert_eq!(item.phase, PhaseState::in_phase("run", PhaseStep::Waiting));
    assert!(item.park.is_none(), "never parked");
    assert!(item.claim.is_none(), "the claim is given back");
    let record = item.send_backs.last().cloned().expect("a record");
    assert_eq!(record.from.as_str(), "merge");
    assert_eq!(record.to.as_str(), "run");
    assert_eq!(record.run_id.as_deref(), Some(merge_run.as_str()));
    assert_eq!(record.reason.kind, "base_moved");
    assert_eq!(
        w.sent_back_events(id),
        [("merge".to_string(), "run".to_string(), record.clone())]
    );

    for phase in ["run", "prepare", "merge"] {
        w.pass_on(&*queue, &runner, id, phase);
    }
    let item = queue.get(&id).expect("get").expect("the item");
    assert!(item.is_done(), "{:?}", item.phase);
    assert_eq!(item.send_backs, [record], "the record is kept");
    assert_eq!(
        w.phases_run(id),
        ["check", "run", "prepare", "merge", "run", "prepare", "merge"]
    );
}

#[test]
fn an_item_sent_back_from_its_last_phase_runs_the_phases_again_in_order_in_memory() {
    let w = send_back_world();
    let queue = Arc::clone(&w.queue);
    sent_back_from_the_last_phase_runs_again_in_order(&w, queue.clone(), queue);
}

#[cfg(feature = "sqlite")]
#[test]
fn an_item_sent_back_from_its_last_phase_runs_the_phases_again_in_order_in_sqlite() {
    use runkon_queue::{SchemaStore as QueueSchemaStore, SqliteQueueStore};

    let w = send_back_world();
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("queue.db");
    let queue = Arc::new(SqliteQueueStore::open(&path).expect("open"));
    QueueSchemaStore::migrate(&*queue).expect("migrate");
    sent_back_from_the_last_phase_runs_again_in_order(&w, queue.clone(), queue);
}

#[test]
fn the_host_gets_the_record_when_it_creates_the_phases_next_run_also_after_failures_and_a_restart()
{
    let w = send_back_world();
    let id = w.enqueue_tries(&["prepare", "merge"], 4);
    let first = w.runner();
    w.answer_in("merge", vec![sent_back_to("prepare", "base_moved")]);
    w.pass(&first, id, "prepare");
    w.pass(&first, id, "merge");
    let record = w.item(id).send_backs[0].clone();
    let with_record = ("prepare".to_string(), vec![record.clone()]);
    assert_eq!(w.created_for(id).len(), 2);

    // A failed start: no run is made, then the next start's run gets the record.
    w.fail_host("create_run");
    w.poll(&first);
    assert_eq!(w.item(id).attempts.len(), 1);
    assert_eq!(w.created_for(id).len(), 2);
    w.heal_host();
    let run = w.running_on(&*w.queue, &first, id, "prepare");
    assert_eq!(w.created_for(id).last(), Some(&with_record));

    // A failed run, tried again.
    w.engine_takes(&run);
    w.fail(&run);
    w.poll(&first);
    assert_eq!(w.item(id).attempts.len(), 2);
    let again = w.running_on(&*w.queue, &first, id, "prepare");
    assert_ne!(again, run);
    assert_eq!(w.created_for(id).len(), 4);
    assert_eq!(w.created_for(id).last(), Some(&with_record));

    // Failed once more, and a new runner starts the phase.
    w.engine_takes(&again);
    w.fail(&again);
    w.poll(&first);
    first.shutdown(w.clock.now()).expect("shutdown");
    let second = w.runner();
    w.running_on(&*w.queue, &second, id, "prepare");
    assert_eq!(w.created_for(id).len(), 5);
    assert_eq!(w.created_for(id).last(), Some(&with_record));

    let prepare = w.run_of(id);
    w.engine_takes(&prepare);
    w.complete(&prepare);
    w.poll(&second);
    w.pass(&second, id, "merge");
    let item = w.item(id);
    assert!(item.is_done());
    assert_eq!(item.send_backs, [record]);
}

#[test]
fn an_item_sent_back_twice_hands_over_both_records_oldest_first() {
    let w = send_back_world();
    let id = w.enqueue(&["prepare", "merge"]);
    let runner = w.runner();
    w.answer_in(
        "merge",
        vec![
            sent_back_to("prepare", "base_moved"),
            sent_back_to("prepare", "checks_failed"),
        ],
    );
    for phase in ["prepare", "merge", "prepare", "merge", "prepare"] {
        w.pass(&runner, id, phase);
    }
    let created = w.created_for(id);
    let kinds = |send_backs: &[SendBack]| -> Vec<String> {
        send_backs.iter().map(|b| b.reason.kind.clone()).collect()
    };
    assert_eq!(created[2].0, "prepare");
    assert_eq!(kinds(&created[2].1), ["base_moved"]);
    assert_eq!(created[4].0, "prepare");
    assert_eq!(kinds(&created[4].1), ["base_moved", "checks_failed"]);
    let item = w.item(id);
    assert_eq!(item.send_backs, created[4].1);
    assert!(item.send_backs[0].at <= item.send_backs[1].at);
    assert_eq!(w.sent_back_events(id).len(), 2);

    w.pass(&runner, id, "merge");
    assert!(w.item(id).is_done());
}

#[test]
fn an_item_is_sent_back_over_more_than_one_phase() {
    let w = send_back_world();
    let id = w.enqueue(&["check", "run", "prepare", "merge"]);
    let runner = w.runner();
    w.answer_in("merge", vec![sent_back_to("check", "unclear")]);
    for phase in ["check", "run", "prepare", "merge"] {
        w.pass(&runner, id, phase);
    }
    assert_eq!(
        w.item(id).phase,
        PhaseState::in_phase("check", PhaseStep::Waiting)
    );
    for phase in ["check", "run", "prepare", "merge"] {
        w.pass(&runner, id, phase);
    }
    assert!(w.item(id).is_done());
    assert_eq!(
        w.phases_run(id),
        ["check", "run", "prepare", "merge", "check", "run", "prepare", "merge"]
    );
}

/// The item is parked as failed by its `phase`'s run, with an error that has `message`,
/// and isn't left running: the claim is given back and no attempt is counted.
fn assert_parked_as_failed(w: &World, id: ItemId, phase: &str, run: &str, message: &str) {
    let item = w.item(id);
    assert!(
        item.send_backs.is_empty(),
        "no record of a refused send-back"
    );
    assert!(item.claim.is_none(), "the claim is given back");
    assert!(item.attempts.is_empty(), "not an attempt");
    assert_eq!(w.run_of(id), run, "the phase keeps its run");
    match item.park.expect("parked").reason {
        ParkReason::Failed {
            phase: at,
            run_id,
            error,
        } => {
            assert_eq!(at.as_ref().map(PhaseName::as_str), Some(phase));
            assert_eq!(run_id.as_deref(), Some(run));
            assert!(error.contains(message), "{error}");
        }
        other => panic!("parked for {other:?}"),
    }
    assert!(w.sent_back_events(id).is_empty());
}

#[test]
fn a_send_back_to_an_unknown_the_current_or_a_later_phase_parks_the_item_as_failed() {
    for (from, to, message) in [
        (
            "merge",
            "nope",
            "the send-back to phase nope was refused: phase nope is not one of the item's \
             phases",
        ),
        (
            "merge",
            "merge",
            "the send-back to phase merge was refused: phase merge is the phase it is in, not \
             an earlier one",
        ),
        (
            "prepare",
            "merge",
            "the send-back to phase merge was refused: phase merge comes after phase prepare, \
             the phase it is in",
        ),
    ] {
        let w = send_back_world();
        let id = w.enqueue(&["prepare", "merge"]);
        let runner = w.runner();
        w.answer_in(from, vec![sent_back_to(to, "base_moved")]);
        if from == "merge" {
            w.pass(&runner, id, "prepare");
        }
        let run = w.pass(&runner, id, from);
        assert_parked_as_failed(&w, id, from, &run, message);
    }
}

#[test]
fn a_send_back_with_an_empty_kind_or_text_is_refused_and_parks_the_item_as_failed() {
    for (verdict, message) in [
        (
            RunVerdict::send_back("prepare", "", "the base moved"),
            "a send-back needs a kind",
        ),
        (
            RunVerdict::send_back("prepare", "base_moved", " "),
            "a send-back needs a text",
        ),
    ] {
        let w = send_back_world();
        let id = w.enqueue(&["prepare", "merge"]);
        let runner = w.runner();
        w.answer_in("merge", vec![verdict]);
        w.pass(&runner, id, "prepare");
        let run = w.pass(&runner, id, "merge");
        assert_parked_as_failed(&w, id, "merge", &run, message);
    }
}

#[test]
fn a_send_back_is_no_failed_attempt_and_the_earlier_phase_starts_with_fresh_attempts() {
    let w = send_back_world();
    let id = w.enqueue_tries(&["prepare", "merge"], 2);
    let runner = w.runner();
    w.pass(&runner, id, "prepare");
    // One failed merge run, tried again.
    let failed = w.running_on(&*w.queue, &runner, id, "merge");
    w.engine_takes(&failed);
    w.fail(&failed);
    w.poll(&runner);
    assert_eq!(w.item(id).attempts.len(), 1);

    w.answer_in("merge", vec![sent_back_to("prepare", "base_moved")]);
    w.pass(&runner, id, "merge");
    let item = w.item(id);
    assert!(item.attempts.is_empty(), "{:?}", item.attempts);
    assert!(item.claim.is_none());
    assert!(!item.is_parked());
    let ended: Vec<_> = w
        .host
        .events
        .lock()
        .unwrap()
        .iter()
        .filter_map(|event| match event {
            QueueEvent::ClaimEnded { item, attempt, .. } if *item == id => Some(attempt.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        ended.last(),
        Some(&None),
        "the send-back's claim ends with no attempt"
    );

    // Two failed prepare runs would park an item with one attempt left; fresh attempts
    // take one and run again.
    let run = w.running_on(&*w.queue, &runner, id, "prepare");
    w.engine_takes(&run);
    w.fail(&run);
    w.poll(&runner);
    assert!(!w.item(id).is_parked());
    assert_eq!(w.item(id).attempts.len(), 1);
}

#[test]
fn the_phases_that_run_again_reuse_no_remembered_result_on_the_pass() {
    let w = send_back_world();
    let id = w.enqueue(&["check", "prepare", "merge"]);
    w.input(id, &["v1"]);
    let runner = w.runner();
    w.answer_in("merge", vec![sent_back_to("prepare", "base_moved")]);
    for phase in ["check", "prepare", "merge"] {
        w.pass(&runner, id, phase);
    }
    let stored = w
        .queue
        .remembered(TICKET, &"prepare".into())
        .expect("remembered")
        .expect("prepare's result is stored");
    assert_eq!(stored.fingerprint, "v1");

    // The fingerprint still matches, but prepare runs again, and so does merge.
    for phase in ["prepare", "merge"] {
        w.pass(&runner, id, phase);
    }
    assert!(w.item(id).is_done());
    assert_eq!(
        w.phases_run(id),
        ["check", "prepare", "merge", "prepare", "merge"]
    );
    assert!(w.reused().is_empty(), "nothing reused on the pass");

    // An item for the same work with no send-back reuses both results.
    assert!(w.queue.remove(&id).expect("remove"));
    let again = w.enqueue(&["check", "prepare", "merge"]);
    w.input(again, &["v1"]);
    w.pass(&runner, again, "merge");
    assert_eq!(w.phases_run(again), ["merge"]);
    assert_eq!(w.reused().len(), 2);
}

#[test]
fn a_sent_back_item_keeps_its_place_in_the_order() {
    let w = send_back_world();
    let id = w.enqueue(&["prepare", "merge"]);
    let later = w.enqueue_item(
        NewItem::new(Value::Null, plan(&["prepare", "merge"]))
            .depending_on(vec![ItemRef::external("pr", "7")]),
    );
    let runner = w.runner();
    w.answer_in("merge", vec![sent_back_to("prepare", "base_moved")]);
    w.pass(&runner, id, "prepare");
    let position = w.item(id).position;
    w.pass(&runner, id, "merge");
    let item = w.item(id);
    assert_eq!(
        item.phase,
        PhaseState::in_phase("prepare", PhaseStep::Waiting)
    );
    assert_eq!(item.position, position, "its position is kept");

    // New items placed ahead of those that haven't started go after it.
    let ahead = w
        .queue
        .enqueue_at(
            vec![NewItem::new(Value::Null, plan(&["prepare"]))],
            w.host.phases.before_unstarted(),
            w.clock.now(),
        )
        .expect("enqueue_at")[0]
        .id;
    let order: Vec<ItemId> = w.queue.list().expect("list").iter().map(|i| i.id).collect();
    assert_eq!(order, [id, ahead, later]);
}

#[test]
fn each_phase_has_its_own_send_back_limit_and_a_persons_retry_resets_it() {
    // `run` takes two send-backs, `prepare` one.
    let w = world_with(1, send_back_phases(2, 1));
    let id = w.enqueue(&["run", "prepare", "merge"]);
    let runner = w.runner();
    w.answer_in(
        "merge",
        vec![
            sent_back_to("prepare", "base_moved"),
            sent_back_to("run", "checks_failed"),
            sent_back_to("run", "checks_failed_again"),
            sent_back_to("prepare", "base_moved_again"),
        ],
    );
    for phase in [
        "run", "prepare", "merge", // to prepare: its one
        "prepare", "merge", // to run: the first of two
        "run", "prepare", "merge", // to run: the second of two
        "run", "prepare",
    ] {
        w.pass(&runner, id, phase);
        assert!(!w.item(id).is_parked(), "after {phase}");
    }
    // A second send-back to prepare is past its limit.
    let merge = w.pass(&runner, id, "merge");
    let item = w.item(id);
    assert_eq!(w.run_of(id), merge, "the phase keeps its run");
    assert_eq!(item.current_phase().map(PhaseName::as_str), Some("merge"));
    assert!(item.claim.is_none() && item.attempts.is_empty());
    assert_eq!(
        item.park.expect("parked at the limit").reason,
        ParkReason::NeedsPerson {
            phase: Some("merge".into()),
            run_id: Some(merge.clone()),
            kind: "base_moved_again".into(),
            message: "base_moved_again: go back to prepare".into(),
        }
    );
    assert_eq!(item.send_backs.len(), 4, "the record is kept");
    assert_eq!(w.sent_back_events(id).len(), 3);

    // A person runs merge again: the counts start over.
    w.retry(id, RetryOption::RunPhaseAgain);
    assert!(w.item(id).send_backs.iter().all(|b| !b.counted));
    w.answer_in("merge", vec![sent_back_to("prepare", "base_moved")]);
    w.pass(&runner, id, "merge");
    let item = w.item(id);
    assert!(!item.is_parked());
    assert_eq!(
        item.phase,
        PhaseState::in_phase("prepare", PhaseStep::Waiting)
    );
    assert_eq!(item.send_backs.len(), 5);
}

/// The world's queue, read after every change to `item`; each park seen is kept. With
/// `stop_after_send_back` set, the next write that adds a send-back is stored and then
/// fails, as when the runner stops right after it.
struct Watched {
    inner: Arc<InMemoryQueueStore>,
    item: Mutex<Option<ItemId>>,
    parks: Mutex<Vec<ParkReason>>,
    stop_after_send_back: AtomicBool,
}

impl Watched {
    fn new(inner: &Arc<InMemoryQueueStore>) -> Self {
        Self {
            inner: Arc::clone(inner),
            item: Mutex::new(None),
            parks: Mutex::default(),
            stop_after_send_back: AtomicBool::new(false),
        }
    }

    fn look(&self) {
        let watched = *self.item.lock().unwrap();
        let Some(id) = watched else {
            return;
        };
        if let Ok(Some(item)) = self.inner.get(&id) {
            if let Some(park) = item.park {
                self.parks.lock().unwrap().push(park.reason);
            }
        }
    }

    fn seen<T>(&self, result: T) -> T {
        self.look();
        result
    }
}

impl QueueStore for Watched {
    fn enqueue(
        &self,
        item: NewItem<Value>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<StoredItem, QueueError> {
        self.seen(self.inner.enqueue(item, now))
    }
    fn enqueue_at(
        &self,
        items: Vec<NewItem<Value>>,
        place: Placement,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        self.seen(self.inner.enqueue_at(items, place, now))
    }
    fn reposition(
        &self,
        items: &[ItemId],
        place: Placement,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        self.seen(self.inner.reposition(items, place, now))
    }
    fn get(&self, id: &ItemId) -> Result<Option<StoredItem>, QueueError> {
        self.inner.get(id)
    }
    fn list(&self) -> Result<Vec<StoredItem>, QueueError> {
        self.inner.list()
    }
    fn list_open(&self) -> Result<Vec<StoredItem>, QueueError> {
        self.inner.list_open()
    }
    fn update(
        &self,
        item: &StoredItem,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<StoredItem>, QueueError> {
        let before = self.inner.get(&item.id)?.map_or(0, |s| s.send_backs.len());
        let result = self.seen(self.inner.update(item, now));
        let added =
            matches!(&result, Ok(Fenced::Applied(stored)) if stored.send_backs.len() > before);
        if added && self.stop_after_send_back.swap(false, Ordering::SeqCst) {
            return Err(QueueError::backend(
                "the runner stopped right after the write",
            ));
        }
        result
    }
    fn remove(&self, id: &ItemId) -> Result<bool, QueueError> {
        self.inner.remove(id)
    }
    fn remove_unchanged(
        &self,
        items: &[ItemRevision],
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<RemoveOutcome, QueueError> {
        self.inner.remove_unchanged(items, now)
    }
    fn claim(
        &self,
        id: &ItemId,
        claimant: &Claimant,
        lease: Duration,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Claimed, QueueError> {
        self.seen(self.inner.claim(id, claimant, lease, now))
    }
    fn renew_claim(
        &self,
        claim: &Claim,
        lease: Duration,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        self.seen(self.inner.renew_claim(claim, lease, now))
    }
    fn attach_run(
        &self,
        claim: &Claim,
        run_id: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        self.seen(self.inner.attach_run(claim, run_id, now))
    }
    fn end_claim(
        &self,
        claim: &Claim,
        end: ClaimEnd,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<ClaimEnded>, QueueError> {
        self.seen(self.inner.end_claim(claim, end, now))
    }
    fn reap_expired_claims(
        &self,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<ClaimEnded>, QueueError> {
        self.seen(self.inner.reap_expired_claims(now))
    }
    fn remembered(
        &self,
        subject: &str,
        phase: &PhaseName,
    ) -> Result<Option<RememberedResult>, QueueError> {
        self.inner.remembered(subject, phase)
    }
    fn remember(&self, result: &RememberedResult) -> Result<(), QueueError> {
        self.inner.remember(result)
    }
    fn forget(&self, subject: &str) -> Result<usize, QueueError> {
        self.inner.forget(subject)
    }
}

#[test]
fn an_observer_that_reads_the_store_after_every_change_never_sees_the_item_parked() {
    let w = send_back_world();
    let watched = Arc::new(Watched::new(&w.queue));
    let id = w.enqueue(&["run", "prepare", "merge"]);
    *watched.item.lock().unwrap() = Some(id);
    let runner = w.runner_over(watched.clone(), w.queue.clone());
    w.answer_in(
        "merge",
        vec![
            sent_back_to("prepare", "base_moved"),
            sent_back_to("run", "checks_failed"),
        ],
    );
    for phase in [
        "run", "prepare", "merge", "prepare", "merge", "run", "prepare", "merge",
    ] {
        w.pass_on(&*watched, &runner, id, phase);
    }
    assert!(w.item(id).is_done());
    assert_eq!(w.sent_back_events(id).len(), 2);
    let parks = watched.parks.lock().unwrap();
    assert!(parks.is_empty(), "the item was seen parked: {parks:?}");
}

#[test]
fn a_runner_that_stops_right_after_the_send_back_is_stored_goes_on_after_a_restart() {
    let w = send_back_world();
    let watched = Arc::new(Watched::new(&w.queue));
    let id = w.enqueue_tries(&["prepare", "merge"], 1);
    *watched.item.lock().unwrap() = Some(id);
    let first = w.runner_over(watched.clone(), w.queue.clone());
    w.answer_in("merge", vec![sent_back_to("prepare", "base_moved")]);
    w.pass_on(&*watched, &first, id, "prepare");

    watched.stop_after_send_back.store(true, Ordering::SeqCst);
    let merge = w.pass_on(&*watched, &first, id, "merge");
    assert!(
        !watched.stop_after_send_back.load(Ordering::SeqCst),
        "the write failed"
    );
    let item = w.item(id);
    assert_eq!(
        item.phase,
        PhaseState::in_phase("prepare", PhaseStep::Waiting)
    );
    assert_eq!(item.send_backs.len(), 1);
    let claim = item.claim.expect("the claim it never gave back");
    assert_eq!(claim.claimant, Claimant::agent(RUNNER_CLAIMANT));
    assert_eq!(claim.run_id.as_deref(), Some(merge.as_str()));
    first.shutdown(w.clock.now()).expect("shutdown");

    // A new runner starts prepare once, with no attempt counted (one would park the item:
    // it has a single attempt) and the one record.
    w.clock.advance(5);
    let second = w.runner_over(watched.clone(), w.queue.clone());
    let prepare = w.running_on(&*watched, &second, id, "prepare");
    let item = w.item(id);
    assert!(item.attempts.is_empty(), "{:?}", item.attempts);
    assert!(!item.is_parked());
    assert_eq!(item.send_backs.len(), 1);
    assert_eq!(
        w.phases_run(id),
        ["prepare", "merge", "prepare"],
        "one run for the phase"
    );
    // Its event went with the runner that stopped; the record is what lasts.
    assert!(w.sent_back_events(id).is_empty());
    w.poll(&second);
    assert_eq!(w.run_of(id), prepare, "not started twice");

    w.engine_takes(&prepare);
    w.complete(&prepare);
    w.poll(&second);
    w.pass_on(&*watched, &second, id, "merge");
    let item = w.item(id);
    assert!(item.is_done(), "{:?}", item.phase);
    assert_eq!(item.send_backs.len(), 1);
    assert!(watched.parks.lock().unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// A paused run (#447)
// ---------------------------------------------------------------------------

/// A person asks for a pause of `run_id`'s tree.
fn ask_pause(w: &World, run_id: &str) {
    let request = runkon_flow::types::PauseRequest {
        by: "ann".into(),
        reason: Some("upgrade the host".into()),
        requested_at: w.clock.now().to_rfc3339(),
    };
    let write = w
        .runs
        .request_pause(run_id, &request)
        .expect("request_pause");
    assert_eq!(
        write,
        runkon_flow::traits::persistence::PauseWrite::Requested
    );
}

/// Whether `run_id` is `waiting` on `WaitingOn::Paused`.
fn is_paused(w: &World, run_id: &str) -> bool {
    let run = w.runs.get_run(run_id).expect("get_run").expect("the run");
    run.status == WorkflowRunStatus::Waiting
        && matches!(run.waiting_on, Some(WaitingOn::Paused { .. }))
}

#[test]
fn a_paused_runs_item_keeps_its_phase_and_another_item_takes_its_place() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let b = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    let engine = w.engine_takes(&run_a);
    assert!(is_item(&w.waiters("agent")[0], b), "b waits in line");

    // A person pauses a's run, and its engine pauses at its next step: `waiting` on the
    // pause, with its places and lease given back.
    ask_pause(&w, &run_a);
    let now = w.clock.now();
    w.release_run_places(&run_a);
    assert!(w
        .runs
        .set_run_waiting(
            &run_a,
            &engine.token,
            engine.generation,
            &WaitingOn::Paused {
                run_id: run_a.clone(),
                by: "ann".into(),
                reason: None,
                step: "review".into(),
                since: now.to_rfc3339(),
            },
        )
        .expect("set_run_waiting"));
    assert!(w
        .runs
        .release_lease(&run_a, &engine.token, engine.generation)
        .expect("release_lease"));

    w.poll(&runner);
    w.poll(&runner);
    // a keeps its phase and isn't parked; b took the place a's run gave back.
    assert_eq!(w.item(a).current_phase().map(|p| p.as_str()), Some("run"));
    assert_eq!(w.step_of(a), Some(PhaseStep::Running));
    assert!(w.item(a).park.is_none());
    assert_eq!(w.run_of(a), run_a);
    let run_b = w.run_of(b);
    w.engine_takes(&run_b);
    assert!(is_run(&w.holders("agent")[0], &run_b));
    assert!(w.holders("agent").iter().all(|h| !is_run(h, &run_a)));
    assert!(w.waiters("agent").iter().all(|h| !is_item(h, a)));

    // The runner doesn't resume the paused run by itself.
    for _ in 0..3 {
        w.poll(&runner);
    }
    assert!(
        w.resumes().iter().all(|(id, _)| *id != run_a),
        "{:?}",
        w.resumes()
    );
    assert!(is_paused(&w, &run_a));
    assert!(w.item(a).park.is_none());

    // A person resumes it (`RunOps::resume` clears the request): the runner resumes it,
    // once its start is older than the start grace.
    w.clock.advance(11);
    let _ = w
        .runs
        .clear_pause_request(&run_a)
        .expect("clear_pause_request");
    w.poll(&runner);
    let resumed: Vec<_> = w
        .resumes()
        .into_iter()
        .filter(|(id, _)| *id == run_a)
        .collect();
    assert_eq!(resumed.len(), 1, "{resumed:?}");
    assert_eq!(resumed[0].1.reason, ResumeReason::Unpaused);
    assert!(w.events().contains(&"run.resumed"));
    w.poll(&runner);
    assert_eq!(
        w.resumes().iter().filter(|(id, _)| *id == run_a).count(),
        1,
        "resumed once"
    );
}

#[test]
fn a_run_whose_engine_died_with_a_pause_asked_is_paused_and_not_resumed() {
    let w = world(1);
    let a = w.enqueue(&["run"]);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    w.engine_takes(&run_a);
    ask_pause(&w, &run_a);

    run_dies(&w);
    let report = w.poll(&runner);
    assert!(report.resumed_dead.is_empty());
    assert!(w.resumes().is_empty());
    assert!(is_paused(&w, &run_a));
    assert_eq!(
        w.queue.run_resumes(&run_a).unwrap(),
        0,
        "no resume is counted"
    );
    assert!(w.item(a).park.is_none());
    w.poll(&runner);
    assert!(w.resumes().is_empty());
}

#[test]
fn a_suspended_run_with_a_pause_asked_is_paused_on_its_grant_and_not_resumed() {
    let w = world(1);
    let other = w.occupy("agent", "outside-run");
    let a = w.enqueue(&["finish"]);
    let runner = w.runner();
    w.poll(&runner);
    let run_a = w.run_of(a);
    let engine = w.engine_takes(&run_a);
    w.suspend(&run_a, &engine, "agent", "review");
    ask_pause(&w, &run_a);

    assert!(w.pools.release(&other).expect("release").is_applied());
    w.poll(&runner);
    w.poll(&runner);
    assert!(w.resumes().is_empty(), "{:?}", w.resumes());
    assert!(is_paused(&w, &run_a));
    assert!(w.waiters("agent").iter().all(|h| !is_run(h, &run_a)));
    assert!(w.holders("agent").iter().all(|h| !is_run(h, &run_a)));
}

// ---------------------------------------------------------------------------
// Being-fixed marks that run out
// ---------------------------------------------------------------------------

/// How long the marks in these tests count.
const MARK_SECS: i64 = 60;

impl World {
    /// A `run` item parked as failed, with its recommended options.
    fn parked_item(&self) -> ItemId {
        let id = self.enqueue(&["run"]);
        let mut item = self.item(id);
        item.park(
            ParkReason::Failed {
                phase: Some("run".into()),
                run_id: None,
                error: "verify failed".into(),
            },
            self.clock.now(),
        )
        .expect("park");
        self.update(&item);
        id
    }

    /// Mark the parked item `id` as being fixed by `by` until `until`.
    fn mark(&self, id: ItemId, by: Option<&str>, until: DateTime<Utc>) {
        let mut item = self.item(id);
        item.mark_being_fixed(
            "repairing the flaky test",
            by.map(str::to_string),
            until,
            self.clock.now(),
        )
        .expect("mark");
        self.update(&item);
    }

    /// The `queue.being_fixed_ended` events sent about `id`.
    fn being_fixed_ended(&self, id: ItemId) -> Vec<QueueEvent> {
        self.host
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| matches!(e, QueueEvent::BeingFixedEnded { item, .. } if *item == id))
            .cloned()
            .collect()
    }
}

/// The event that ending `park`'s mark sends for `id`.
fn ended_event(id: ItemId, park: &runkon_queue::Park) -> QueueEvent {
    QueueEvent::BeingFixedEnded {
        item: id,
        mark: park.being_fixed.clone().expect("a mark"),
        reason: park.reason.clone(),
        options: park.options.clone(),
    }
}

#[test]
fn a_mark_that_runs_out_is_cleared_and_announced_once() {
    let w = world(1);
    let runner = w.runner();
    let a = w.parked_item();
    let until = w.clock.now() + Duration::seconds(MARK_SECS);
    w.mark(a, Some("dana"), until);
    let marked = w.item(a).park.expect("parked");

    w.clock.advance(MARK_SECS / 2);
    w.poll(&runner);
    assert_eq!(w.item(a).park, Some(marked.clone()), "the mark stays");
    assert!(w.being_fixed_ended(a).is_empty());

    w.clock.advance(MARK_SECS - MARK_SECS / 2);
    assert_eq!(w.clock.now(), until);
    w.poll(&runner);
    let park = w.item(a).park.expect("still parked");
    assert_eq!(park.being_fixed, None, "the mark is cleared");
    assert_eq!(w.being_fixed_ended(a), vec![ended_event(a, &marked)]);
    assert_eq!(
        (park.reason.clone(), park.options.clone()),
        (marked.reason.clone(), marked.options.clone())
    );

    w.poll(&runner);
    assert_eq!(w.being_fixed_ended(a).len(), 1, "sent once");
}

/// A one-off action run against the store, as a `Renewing` hook.
type RenewHook = Box<dyn FnOnce(&InMemoryQueueStore) + Send>;

/// The world's queue, which runs `hook` once, before it applies the first update of `item`.
struct Renewing {
    inner: Arc<InMemoryQueueStore>,
    item: ItemId,
    hook: Mutex<Option<RenewHook>>,
}

impl QueueStore for Renewing {
    fn enqueue(
        &self,
        item: NewItem<Value>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<StoredItem, QueueError> {
        self.inner.enqueue(item, now)
    }
    fn enqueue_at(
        &self,
        items: Vec<NewItem<Value>>,
        place: Placement,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        self.inner.enqueue_at(items, place, now)
    }
    fn reposition(
        &self,
        items: &[ItemId],
        place: Placement,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        self.inner.reposition(items, place, now)
    }
    fn get(&self, id: &ItemId) -> Result<Option<StoredItem>, QueueError> {
        self.inner.get(id)
    }
    fn list(&self) -> Result<Vec<StoredItem>, QueueError> {
        self.inner.list()
    }
    fn list_open(&self) -> Result<Vec<StoredItem>, QueueError> {
        self.inner.list_open()
    }
    fn update(
        &self,
        item: &StoredItem,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<StoredItem>, QueueError> {
        if item.id == self.item {
            if let Some(hook) = self.hook.lock().unwrap().take() {
                hook(&self.inner);
            }
        }
        self.inner.update(item, now)
    }
    fn remove(&self, id: &ItemId) -> Result<bool, QueueError> {
        self.inner.remove(id)
    }
    fn remove_unchanged(
        &self,
        items: &[ItemRevision],
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<RemoveOutcome, QueueError> {
        self.inner.remove_unchanged(items, now)
    }
    fn claim(
        &self,
        id: &ItemId,
        claimant: &Claimant,
        lease: Duration,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Claimed, QueueError> {
        self.inner.claim(id, claimant, lease, now)
    }
    fn renew_claim(
        &self,
        claim: &Claim,
        lease: Duration,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        self.inner.renew_claim(claim, lease, now)
    }
    fn attach_run(
        &self,
        claim: &Claim,
        run_id: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        self.inner.attach_run(claim, run_id, now)
    }
    fn end_claim(
        &self,
        claim: &Claim,
        end: ClaimEnd,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Fenced<ClaimEnded>, QueueError> {
        self.inner.end_claim(claim, end, now)
    }
    fn reap_expired_claims(
        &self,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<ClaimEnded>, QueueError> {
        self.inner.reap_expired_claims(now)
    }
    fn remembered(
        &self,
        subject: &str,
        phase: &PhaseName,
    ) -> Result<Option<RememberedResult>, QueueError> {
        self.inner.remembered(subject, phase)
    }
    fn remember(&self, result: &RememberedResult) -> Result<(), QueueError> {
        self.inner.remember(result)
    }
    fn forget(&self, subject: &str) -> Result<usize, QueueError> {
        self.inner.forget(subject)
    }
}

#[test]
fn a_mark_renewed_while_the_runner_reads_stays() {
    let w = world(1);
    let a = w.parked_item();
    let until = w.clock.now() + Duration::seconds(MARK_SECS);
    w.mark(a, None, until);
    w.clock.advance(MARK_SECS);

    // After the runner read the items, and before its update lands, someone renews the
    // mark: the runner's update is stale.
    let renewed_until = until + Duration::hours(1);
    let clock = Arc::clone(&w.clock);
    let renew: Box<dyn FnOnce(&InMemoryQueueStore) + Send> = Box::new(move |inner| {
        let now = clock.now();
        let mut item = inner.get(&a).expect("get").expect("the item");
        item.mark_being_fixed("still on it", Some("dana".into()), renewed_until, now)
            .expect("renew");
        assert!(inner.update(&item, now).expect("update").is_applied());
    });
    let queue = Arc::new(Renewing {
        inner: Arc::clone(&w.queue),
        item: a,
        hook: Mutex::new(Some(renew)),
    });
    let runner = Runner::start(
        RunnerStores {
            queue: Arc::clone(&queue) as Arc<dyn QueueStore>,
            ..w.stores()
        },
        Arc::clone(&w.host),
        RunnerInfo::new("test host"),
        config(),
        w.clock.now(),
    )
    .expect("start");
    let before = w.item(a).revision;

    w.poll(&runner);
    assert!(
        queue.hook.lock().unwrap().is_none(),
        "the mark was renewed during the runner's update"
    );
    let item = w.item(a);
    let mark = item
        .park
        .expect("parked")
        .being_fixed
        .expect("the new mark");
    assert_eq!(
        (mark.note.as_str(), mark.by.as_deref(), mark.until),
        ("still on it", Some("dana"), renewed_until)
    );
    assert_eq!(item.revision, before + 1, "only the renewal was written");
    assert!(w.being_fixed_ended(a).is_empty());
}

#[test]
fn a_paused_runner_ends_a_mark_that_ran_out() {
    let w = world(1);
    let runner = w.runner();
    w.pause(PauseAllow::Nothing);
    let b = w.enqueue(&["run"]);
    let a = w.parked_item();
    let until = w.clock.now() + Duration::seconds(MARK_SECS);
    w.mark(a, Some("dana"), until);
    let marked = w.item(a).park.expect("parked");

    w.clock.advance(MARK_SECS);
    let report = w.poll(&runner);
    assert!(report.started.is_empty(), "nothing starts while paused");
    assert_eq!(w.start_count(), 0);
    assert!(!w.item(b).is_parked());
    assert_eq!(w.item(a).park.expect("parked").being_fixed, None);
    assert_eq!(w.being_fixed_ended(a), vec![ended_event(a, &marked)]);
}

#[test]
fn a_runner_started_after_the_mark_ran_out_announces_it_at_its_first_poll() {
    let w = world(1);
    let first = w.runner();
    let a = w.parked_item();
    w.poll(&first);
    first.shutdown(w.clock.now()).expect("shutdown");

    let until = w.clock.now() + Duration::seconds(MARK_SECS);
    w.mark(a, None, until);
    let marked = w.item(a).park.expect("parked");
    w.clock.advance(MARK_SECS + 30);
    assert!(w.being_fixed_ended(a).is_empty(), "no runner, no event");

    let second = w.runner();
    w.poll(&second);
    assert_eq!(w.being_fixed_ended(a), vec![ended_event(a, &marked)]);
    assert_eq!(w.item(a).park.expect("parked").being_fixed, None);
}

#[test]
fn a_mark_cleared_by_hand_or_by_a_retry_sends_no_event() {
    let w = world(1);
    let runner = w.runner();

    // Cleared by a person.
    let a = w.parked_item();
    w.mark(
        a,
        Some("dana"),
        w.clock.now() + Duration::seconds(MARK_SECS),
    );
    let mut item = w.item(a);
    assert!(item.clear_being_fixed());
    w.update(&item);

    // Ended by a retry.
    let b = w.parked_item();
    w.mark(
        b,
        Some("dana"),
        w.clock.now() + Duration::seconds(MARK_SECS),
    );
    let mut item = w.item(b);
    let option = item.park.as_ref().expect("parked").options[0].clone();
    item.retry(option, w.clock.now()).expect("retry");
    w.update(&item);

    w.clock.advance(MARK_SECS + 1);
    w.poll(&runner);
    assert!(w.being_fixed_ended(a).is_empty());
    assert!(w.being_fixed_ended(b).is_empty());
    assert!(w.item(a).is_parked(), "a stays parked, with no mark");
    assert!(!w.item(b).is_parked(), "b is back in line");
    assert_eq!(w.count("queue.being_fixed_ended"), 0);
}
