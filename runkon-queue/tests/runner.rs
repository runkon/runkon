//! The queue runner (#287), with the in-memory queue, pool and workflow stores and a fake
//! host that records the runner's calls. Each test moves runs by hand, as an engine would:
//! it takes a run's lease (and its start place), completes, fails or suspends it, or lets
//! its lease run out.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use chrono::Duration;
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::NewRun;
use runkon_flow::types::WaitingOn;
use runkon_pool::{Holder, InMemoryPoolStore, Place, PoolKey, PoolSpec, PoolStore};
use runkon_queue::{
    Admission, AfterTarget, BlockerStatus, InMemoryQueueStore, ItemId, ItemLabel, ItemRef, NewItem,
    ParkReason, PhaseDef, PhaseLaunch, PhaseState, PhaseStep, Phases, PollReport, QueueError,
    QueueEvent, QueueHost, QueueItem, QueueStore, ResumeReason, RetryOption, RunResume, RunStart,
    Runner, RunnerConfig, RunnerInfo, RunnerStore, RunnerStores, StoredItem,
};
use runkon_test_support::FakeClock;
use serde_json::Value;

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

    fn create_run(
        &self,
        _item: &QueueItem<Value>,
        _phase: &PhaseDef,
        launch: &PhaseLaunch,
    ) -> Result<String, QueueError> {
        self.runs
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
            .map(|run| run.id)
            .map_err(|e| QueueError::host(e.to_string()))
    }

    fn start_run(
        &self,
        _item: &QueueItem<Value>,
        _phase: &PhaseDef,
        run_id: &str,
        start: &RunStart,
    ) -> Result<(), QueueError> {
        self.starts
            .lock()
            .unwrap()
            .push((run_id.to_string(), start.clone()));
        Ok(())
    }

    fn resume_run(&self, run_id: &str, resume: &RunResume) -> Result<(), QueueError> {
        self.resumes
            .lock()
            .unwrap()
            .push((run_id.to_string(), resume.clone()));
        Ok(())
    }

    fn admit(
        &self,
        _item: &QueueItem<Value>,
        pool: &PoolKey,
        _now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Admission, QueueError> {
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
        Ok(self
            .admission
            .lock()
            .unwrap()
            .get(pool)
            .cloned()
            .unwrap_or(Admission::Admitted))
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

/// `check` (optional, its own pool), `run` (the agent pool) and `finish` (a merge lane).
fn phases() -> Phases {
    Phases::new(vec![
        PhaseDef::new("check", "check-ticket", "check")
            .running_agents()
            .optional(),
        PhaseDef::new("run", "ticket-to-pr", "agent").running_agents(),
        PhaseDef::new("finish", "verify-and-merge", "merge:main"),
    ])
    .expect("valid phases")
}

struct World {
    clock: Arc<FakeClock>,
    queue: Arc<InMemoryQueueStore>,
    pools: Arc<InMemoryPoolStore>,
    runs: Arc<InMemoryWorkflowPersistence>,
    host: Arc<FakeHost>,
}

/// An engine's hold on a run it took: its lease token and generation.
struct Engine {
    token: String,
    generation: i64,
}

fn world(agent_capacity: u32) -> World {
    let clock = Arc::new(FakeClock::new());
    let runs = Arc::new(InMemoryWorkflowPersistence::new());
    let pools = Arc::new(
        InMemoryPoolStore::new(vec![
            PoolSpec::new("agent", agent_capacity),
            PoolSpec::new("check", 1),
            PoolSpec::new("merge:*", 1),
        ])
        .expect("valid specs"),
    );
    let host = Arc::new(FakeHost {
        phases: phases(),
        runs: Arc::clone(&runs),
        clock: Arc::clone(&clock),
        starts: Mutex::default(),
        resumes: Mutex::default(),
        events: Mutex::default(),
        admission: Mutex::default(),
        blockers: Mutex::default(),
    });
    World {
        clock,
        queue: Arc::new(InMemoryQueueStore::new()),
        pools,
        runs,
        host,
    }
}

fn config() -> RunnerConfig {
    RunnerConfig {
        poll_interval: std::time::Duration::from_millis(10),
        start_grace: Duration::seconds(10),
        ..RunnerConfig::default()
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
            .status()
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
            .status()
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
        for status in self.pools.status().expect("status") {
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
    assert_eq!(start.agent_pool, None);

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
