//! Fixtures shared by the integration tests: runs, step rows, waits and usage written
//! through the public store traits with explicit times, on either built-in store, and a
//! [`HistorySource`] wrapper that counts reads.

#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use chrono::{DateTime, Duration, DurationRound, Utc};
use runkon_flow::dsl::GateKind;
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::{
    GateStepInfo, NewRun, NewStep, RunStatusWrite, StepProgressUpdate, StepUpdate,
};
use runkon_flow::types::{NewRunWait, RunSummary, RunWaitKind, StepUsage, WorkflowRunStep};
use runkon_flow::SqliteWorkflowPersistence;
use runkon_pool::PoolKey;
use runkon_stats::{
    EndedRuns, FlowHistory, HistoryQuery, HistorySource, Interval, StatsError, WaitRecord,
};

pub type Time = DateTime<Utc>;

pub const TOKEN: &str = "fixture";
pub const WORKFLOW: &str = "build";

/// A store the fixtures can set a run's inputs on (the store traits don't write them).
pub trait TestStore: WorkflowPersistence + 'static {
    fn set_inputs(&self, run_id: &str, inputs: &HashMap<String, String>);
}

impl TestStore for InMemoryWorkflowPersistence {
    fn set_inputs(&self, run_id: &str, inputs: &HashMap<String, String>) {
        self.set_run_inputs(run_id, inputs);
    }
}

impl TestStore for SqliteWorkflowPersistence {
    fn set_inputs(&self, run_id: &str, inputs: &HashMap<String, String>) {
        self.set_run_inputs(run_id, inputs);
    }
}

/// A fixture store and the clock its times are read on. `base` is two days before the
/// real clock, in whole seconds: run ids carry the real clock, and the window is measured
/// back from the `now` the answers are given, so fixture runs must sit near it.
pub struct Fx {
    pub store: Arc<dyn TestStoreDyn>,
    pub base: Time,
    _dir: Option<tempfile::TempDir>,
}

/// [`TestStore`] as a trait object.
pub trait TestStoreDyn: Send + Sync {
    fn persistence(&self) -> Arc<dyn WorkflowPersistence>;
    fn set_inputs(&self, run_id: &str, inputs: &HashMap<String, String>);
}

struct Holder<S: TestStore>(Arc<S>);

impl<S: TestStore> TestStoreDyn for Holder<S> {
    fn persistence(&self) -> Arc<dyn WorkflowPersistence> {
        self.0.clone()
    }
    fn set_inputs(&self, run_id: &str, inputs: &HashMap<String, String>) {
        self.0.set_inputs(run_id, inputs);
    }
}

fn base() -> Time {
    (Utc::now() - Duration::days(2))
        .duration_trunc(Duration::seconds(1))
        .expect("truncate to seconds")
}

pub fn memory() -> Fx {
    Fx {
        store: Arc::new(Holder(Arc::new(InMemoryWorkflowPersistence::new()))),
        base: base(),
        _dir: None,
    }
}

pub fn sqlite() -> Fx {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = SqliteWorkflowPersistence::open(&dir.path().join("flow.db")).expect("open");
    store.migrate().expect("migrate");
    Fx {
        store: Arc::new(Holder(Arc::new(store))),
        base: base(),
        _dir: Some(dir),
    }
}

/// A SQLite store on a temp file with `synchronous = OFF`, for seeding many runs quickly
/// through the store API. The store reads it as any other.
pub fn sqlite_unsynced() -> Fx {
    let dir = tempfile::tempdir().expect("tempdir");
    let conn = rusqlite::Connection::open(dir.path().join("flow.db")).expect("open");
    conn.pragma_update(None, "journal_mode", "WAL")
        .expect("wal");
    conn.pragma_update(None, "synchronous", "OFF")
        .expect("synchronous");
    conn.pragma_update(None, "foreign_keys", true)
        .expect("foreign keys");
    let store = SqliteWorkflowPersistence::open_checked(Arc::new(std::sync::Mutex::new(conn)))
        .expect("open_checked");
    store.migrate().expect("migrate");
    Fx {
        store: Arc::new(Holder(Arc::new(store))),
        base: base(),
        _dir: Some(dir),
    }
}

/// A step row to write.
#[derive(Clone)]
pub struct StepSpec {
    pub name: String,
    pub role: String,
    /// Minutes after the run's base.
    pub start: i64,
    /// `None` leaves the row running.
    pub end: Option<i64>,
    pub status: WorkflowStepStatus,
    pub iteration: i64,
    pub attempt: i64,
    pub gate: Option<GateKind>,
    /// A child run's id, for a `workflow` row.
    pub child: Option<String>,
    /// When a script row last printed, in minutes.
    pub last_output: Option<i64>,
    /// The step's cost.
    pub cost: Option<f64>,
}

pub fn step(name: &str, role: &str, start: i64, end: i64) -> StepSpec {
    StepSpec {
        name: name.to_string(),
        role: role.to_string(),
        start,
        end: Some(end),
        status: WorkflowStepStatus::Completed,
        iteration: 0,
        attempt: 0,
        gate: None,
        child: None,
        last_output: None,
        cost: None,
    }
}

pub fn agent(name: &str, start: i64, end: i64) -> StepSpec {
    step(name, "agent", start, end)
}

pub fn script(name: &str, start: i64, end: i64) -> StepSpec {
    step(name, "script", start, end)
}

pub fn gate(name: &str, kind: &str, start: i64, end: i64) -> StepSpec {
    StepSpec {
        gate: Some(GateKind::parse(kind)),
        ..step(name, "gate", start, end)
    }
}

impl StepSpec {
    pub fn running(mut self) -> Self {
        self.end = None;
        self.status = WorkflowStepStatus::Running;
        self
    }
    pub fn status(mut self, status: WorkflowStepStatus) -> Self {
        self.status = status;
        self
    }
    pub fn attempt(mut self, attempt: i64) -> Self {
        self.attempt = attempt;
        self
    }
    pub fn iteration(mut self, iteration: i64) -> Self {
        self.iteration = iteration;
        self
    }
    pub fn child(mut self, child: &str) -> Self {
        self.child = Some(child.to_string());
        self
    }
    pub fn last_output(mut self, at: i64) -> Self {
        self.last_output = Some(at);
        self
    }
    pub fn cost(mut self, cost: f64) -> Self {
        self.cost = Some(cost);
        self
    }
}

/// A wait row to write.
#[derive(Clone)]
pub struct WaitSpec {
    pub kind: RunWaitKind,
    pub detail: String,
    pub start: i64,
    pub end: Option<i64>,
    /// The index of the step (in [`RunSpec::steps`]) the wait belongs to.
    pub step: Option<usize>,
}

pub fn wait(kind: RunWaitKind, start: i64, end: i64) -> WaitSpec {
    WaitSpec {
        kind,
        detail: match kind {
            RunWaitKind::Pool => "agents".to_string(),
            _ => "outside".to_string(),
        },
        start,
        end: Some(end),
        step: None,
    }
}

/// A wait for a place in the pool `pool`.
pub fn pool_wait(pool: &str, start: i64, end: i64) -> WaitSpec {
    WaitSpec {
        detail: pool.to_string(),
        ..wait(RunWaitKind::Pool, start, end)
    }
}

impl WaitSpec {
    pub fn in_step(mut self, index: usize) -> Self {
        self.step = Some(index);
        self
    }
    pub fn open(mut self) -> Self {
        self.end = None;
        self
    }
}

/// A run to write.
#[derive(Clone)]
pub struct RunSpec {
    pub workflow: String,
    pub start: i64,
    /// When it ended; `None` leaves it running.
    pub end: Option<i64>,
    pub status: WorkflowRunStatus,
    pub dry_run: bool,
    pub parent: Option<String>,
    pub inputs: Vec<(String, String)>,
    pub steps: Vec<StepSpec>,
    pub waits: Vec<WaitSpec>,
    /// Failed at the first minute, resumed at the second.
    pub gap: Option<(i64, i64)>,
}

pub fn run(start: i64, end: i64) -> RunSpec {
    RunSpec {
        workflow: WORKFLOW.to_string(),
        start,
        end: Some(end),
        status: WorkflowRunStatus::Completed,
        dry_run: false,
        parent: None,
        inputs: vec![],
        steps: vec![],
        waits: vec![],
        gap: None,
    }
}

impl RunSpec {
    pub fn running(mut self) -> Self {
        self.end = None;
        self
    }
    pub fn status(mut self, status: WorkflowRunStatus) -> Self {
        self.status = status;
        self
    }
    pub fn dry_run(mut self) -> Self {
        self.dry_run = true;
        self
    }
    pub fn workflow(mut self, workflow: &str) -> Self {
        self.workflow = workflow.to_string();
        self
    }
    pub fn parent(mut self, parent: &str) -> Self {
        self.parent = Some(parent.to_string());
        self
    }
    pub fn input(mut self, name: &str, value: &str) -> Self {
        self.inputs.push((name.to_string(), value.to_string()));
        self
    }
    pub fn step(mut self, step: StepSpec) -> Self {
        self.steps.push(step);
        self
    }
    pub fn wait(mut self, wait: WaitSpec) -> Self {
        self.waits.push(wait);
        self
    }
    pub fn gap(mut self, failed: i64, resumed: i64) -> Self {
        self.gap = Some((failed, resumed));
        self
    }
}

impl Fx {
    pub fn p(&self) -> Arc<dyn WorkflowPersistence> {
        self.store.persistence()
    }

    /// The history source the answers read.
    pub fn src(&self) -> FlowHistory {
        FlowHistory::new(self.p())
    }

    /// `minutes` after the base.
    pub fn at(&self, minutes: i64) -> Time {
        self.base + Duration::minutes(minutes)
    }

    /// The `now` the answers are given: a day after the base.
    pub fn now(&self) -> Time {
        self.at(24 * 60)
    }

    /// Create a run that only exists (pending), for a child run made before its steps.
    pub fn create(&self, spec: &RunSpec) -> String {
        let p = self.p();
        let created = p
            .create_run(
                NewRun {
                    workflow_name: spec.workflow.clone(),
                    parent_run_id: String::new(),
                    dry_run: spec.dry_run,
                    trigger: "manual".to_string(),
                    definition_snapshot: None,
                    parent_workflow_run_id: spec.parent.clone(),
                },
                self.at(spec.start),
            )
            .expect("create_run");
        created.id
    }

    /// Write a run, its steps, waits and usage, and its end, with the spec's times.
    pub fn write(&self, spec: RunSpec) -> String {
        let id = self.create(&spec);
        self.fill(&id, spec);
        id
    }

    /// Write the rest of a run made with [`create`](Self::create).
    pub fn fill(&self, id: &str, spec: RunSpec) {
        let p = self.p();
        let start = self.at(spec.start);
        if !spec.inputs.is_empty() {
            let inputs: HashMap<String, String> = spec.inputs.iter().cloned().collect();
            self.store.set_inputs(id, &inputs);
        }
        let generation = p
            .acquire_lease(id, TOKEN, 3_600, start)
            .expect("acquire_lease")
            .expect("a new run's lease is free");
        set_status(&*p, id, generation, WorkflowRunStatus::Running, None, start);

        let mut step_ids = Vec::new();
        for (position, s) in spec.steps.iter().enumerate() {
            let step_id = p
                .insert_step(
                    NewStep {
                        generation,
                        workflow_run_id: id.to_string(),
                        step_name: s.name.clone(),
                        role: s.role.clone(),
                        can_commit: false,
                        position: position as i64,
                        iteration: s.iteration,
                        retry_count: Some(s.attempt),
                        gate: s.gate.clone().map(|gate_type| GateStepInfo {
                            gate_type,
                            prompt: None,
                            timeout_secs: None,
                            options: vec![],
                        }),
                        script: None,
                    },
                    self.at(s.start),
                )
                .expect("insert_step");
            if let Some(last) = s.last_output {
                p.set_step_progress(
                    &step_id,
                    StepProgressUpdate {
                        generation,
                        output_file: None,
                        progress: None,
                        last_output_at: Some(self.at(last)),
                    },
                )
                .expect("set_step_progress");
            }
            if let Some(end) = s.end {
                p.update_step(
                    &step_id,
                    StepUpdate {
                        child_run_id: s.child.clone(),
                        retry_count: Some(s.attempt),
                        ..StepUpdate::new(generation, s.status.clone())
                    },
                    self.at(end),
                )
                .expect("update_step");
            }
            if let Some(cost) = s.cost {
                p.record_step_usage(
                    id,
                    &step_id,
                    0,
                    &StepUsage {
                        model: None,
                        input_tokens: Some(100),
                        output_tokens: Some(10),
                        cache_read_tokens: None,
                        cache_write_tokens: None,
                        cost_usd: Some(cost),
                    },
                    self.at(s.end.unwrap_or(s.start)),
                )
                .expect("record_step_usage");
            }
            step_ids.push(step_id);
        }

        for w in &spec.waits {
            let wait_id = p
                .open_run_wait(NewRunWait {
                    run_id: id.to_string(),
                    step_id: w.step.map(|i| step_ids[i].clone()),
                    kind: w.kind,
                    detail: w.detail.clone(),
                    started_at: self.at(w.start),
                })
                .expect("open_run_wait")
                .expect("the store records waits");
            if let Some(end) = w.end {
                assert!(p
                    .close_run_wait(&wait_id, self.at(end))
                    .expect("close_run_wait"));
            }
        }

        if let Some((failed, resumed)) = spec.gap {
            let at = self.at(failed);
            set_status(
                &*p,
                id,
                generation,
                WorkflowRunStatus::Failed,
                Some("failed"),
                at,
            );
            assert!(p
                .reopen_ended_run_at(id, TOKEN, generation, self.at(resumed))
                .expect("reopen_ended_run_at"));
        }

        if let Some(end) = spec.end {
            set_status(&*p, id, generation, spec.status.clone(), None, self.at(end));
        }
    }

    /// Write `n` completed runs of one agent step `work` each `minutes` long, one after
    /// another from `from`; returns their ids.
    pub fn simple_runs(&self, n: usize, from: i64, minutes: &[i64]) -> Vec<String> {
        let mut start = from;
        (0..n)
            .map(|i| {
                let m = minutes[i % minutes.len()];
                let id = self.write(run(start, start + m).step(agent("work", start, start + m)));
                start += m + 1;
                id
            })
            .collect()
    }
}

/// A fenced status write that must apply.
fn set_status(
    p: &dyn WorkflowPersistence,
    id: &str,
    generation: i64,
    status: WorkflowRunStatus,
    error: Option<&str>,
    at: Time,
) {
    let write = p
        .update_run_status_fenced(id, TOKEN, generation, status.clone(), None, error, at)
        .expect("update_run_status_fenced");
    assert_eq!(write, RunStatusWrite::Applied, "{status}");
}

/// Minutes in milliseconds.
pub fn min(m: i64) -> i64 {
    m * 60_000
}

/// An interval `a..b` minutes after `fx`'s base.
pub fn iv(fx: &Fx, a: i64, b: i64) -> Interval {
    Interval::new(fx.at(a), fx.at(b))
}

/// Counts every read an answer makes through it.
pub struct Counting<S> {
    pub inner: S,
    pub ended_runs: AtomicUsize,
    pub runs_returned: AtomicUsize,
    pub run: AtomicUsize,
    /// Calls that read step rows, one run's or several runs' together.
    pub steps: AtomicUsize,
    /// The runs those calls asked for.
    pub steps_runs: AtomicUsize,
    /// Calls that read child runs, one run's or several runs' together.
    pub children: AtomicUsize,
    pub waits: AtomicUsize,
    pub costs: AtomicUsize,
}

impl<S> Counting<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            ended_runs: AtomicUsize::new(0),
            runs_returned: AtomicUsize::new(0),
            run: AtomicUsize::new(0),
            steps: AtomicUsize::new(0),
            steps_runs: AtomicUsize::new(0),
            children: AtomicUsize::new(0),
            waits: AtomicUsize::new(0),
            costs: AtomicUsize::new(0),
        }
    }

    pub fn get(counter: &AtomicUsize) -> usize {
        counter.load(Ordering::SeqCst)
    }
}

impl<S: HistorySource> HistorySource for Counting<S> {
    fn ended_runs(&self, q: &HistoryQuery) -> Result<EndedRuns, StatsError> {
        self.ended_runs.fetch_add(1, Ordering::SeqCst);
        let out = self.inner.ended_runs(q)?;
        self.runs_returned
            .fetch_add(out.runs.len(), Ordering::SeqCst);
        Ok(out)
    }
    fn run(&self, run_id: &str) -> Result<Option<RunSummary>, StatsError> {
        self.run.fetch_add(1, Ordering::SeqCst);
        self.inner.run(run_id)
    }
    fn steps(&self, run_id: &str) -> Result<Vec<WorkflowRunStep>, StatsError> {
        self.steps.fetch_add(1, Ordering::SeqCst);
        self.steps_runs.fetch_add(1, Ordering::SeqCst);
        self.inner.steps(run_id)
    }
    fn steps_of(
        &self,
        run_ids: &[String],
    ) -> Result<HashMap<String, Vec<WorkflowRunStep>>, StatsError> {
        self.steps.fetch_add(1, Ordering::SeqCst);
        self.steps_runs.fetch_add(run_ids.len(), Ordering::SeqCst);
        self.inner.steps_of(run_ids)
    }
    fn children(&self, run_id: &str) -> Result<Vec<RunSummary>, StatsError> {
        self.children.fetch_add(1, Ordering::SeqCst);
        self.inner.children(run_id)
    }
    fn children_of(
        &self,
        run_ids: &[String],
    ) -> Result<HashMap<String, Vec<RunSummary>>, StatsError> {
        self.children.fetch_add(1, Ordering::SeqCst);
        self.inner.children_of(run_ids)
    }
    fn waits(&self, run_ids: &[String]) -> Result<Vec<WaitRecord>, StatsError> {
        self.waits.fetch_add(1, Ordering::SeqCst);
        self.inner.waits(run_ids)
    }
    fn records_waits(&self) -> bool {
        self.inner.records_waits()
    }
    fn costs(&self, run_ids: &[String]) -> Result<HashMap<String, f64>, StatsError> {
        self.costs.fetch_add(1, Ordering::SeqCst);
        self.inner.costs(run_ids)
    }
    fn usage_holds(&self, pool: &PoolKey, span: Interval) -> Result<Vec<Interval>, StatsError> {
        self.inner.usage_holds(pool, span)
    }
    fn records_usage_holds(&self) -> bool {
        self.inner.records_usage_holds()
    }
}

/// A source that doesn't record waits: it reads runs, rows and costs through `S` and keeps
/// the trait's defaults for waits and usage holds.
pub struct NoWaits<S>(pub S);

impl<S: HistorySource> HistorySource for NoWaits<S> {
    fn ended_runs(&self, q: &HistoryQuery) -> Result<EndedRuns, StatsError> {
        self.0.ended_runs(q)
    }
    fn run(&self, run_id: &str) -> Result<Option<RunSummary>, StatsError> {
        self.0.run(run_id)
    }
    fn runs(&self, run_ids: &[String]) -> Result<HashMap<String, RunSummary>, StatsError> {
        self.0.runs(run_ids)
    }
    fn steps(&self, run_id: &str) -> Result<Vec<WorkflowRunStep>, StatsError> {
        self.0.steps(run_id)
    }
    fn steps_of(
        &self,
        run_ids: &[String],
    ) -> Result<HashMap<String, Vec<WorkflowRunStep>>, StatsError> {
        self.0.steps_of(run_ids)
    }
    fn children(&self, run_id: &str) -> Result<Vec<RunSummary>, StatsError> {
        self.0.children(run_id)
    }
    fn children_of(
        &self,
        run_ids: &[String],
    ) -> Result<HashMap<String, Vec<RunSummary>>, StatsError> {
        self.0.children_of(run_ids)
    }
    fn costs(&self, run_ids: &[String]) -> Result<HashMap<String, f64>, StatsError> {
        self.0.costs(run_ids)
    }
}
