//! What the change watcher reports, and what it doesn't.

use std::path::Path;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, Utc};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::traits::persistence::{LeaseStore, RunStore};
use runkon_ops::{
    ChangeWatcher, Changes, ItemText, NoAdd, OpsHost, PoolOps, QueueOps, RunOps, Topic,
};
use runkon_pool::{
    Fenced, Holder, InMemoryPoolStore, Place, PoolKey, PoolSpec, PoolStore, SchemaStore,
    SqlitePoolStore,
};
use runkon_queue::{
    Claimant, InMemoryQueueStore, NewItem, Pause, PhaseDef, Phases, QueueItem, QueueStore,
    RunnerClaim, RunnerInfo, RunnerStore, RunnerStores,
};
use runkon_test_support::FakeClock;
use serde_json::{json, Value};

runkon_test_support::run_fixtures!();

/// Two handles on the same pools: one to watch and one to change them. The directory, if
/// any, has the database.
struct Handles {
    watched: Arc<dyn PoolStore>,
    other: Arc<dyn PoolStore>,
    dir: Option<tempfile::TempDir>,
}

impl Handles {
    fn watcher(&self) -> ChangeWatcher {
        ChangeWatcher::new(PoolOps::new(Arc::clone(&self.watched)))
    }
}

fn specs() -> Vec<PoolSpec> {
    vec![PoolSpec::new("agent", 1), PoolSpec::new("merge:*", 1)]
}

fn in_memory() -> Handles {
    let watched = InMemoryPoolStore::new(specs()).expect("valid specs");
    let other = watched.reopen(specs()).expect("reopen");
    Handles {
        watched: Arc::new(watched),
        other: Arc::new(other),
        dir: None,
    }
}

/// A store on a connection to `path` as `open` makes it, whose SQL the query plan check
/// records.
fn open(path: &Path) -> SqlitePoolStore {
    SqlitePoolStore::open_checked(runkon_test_support::sql::file_shared(path), specs())
        .expect("open")
}

/// Two connections to one file, as two processes have.
fn sqlite() -> Handles {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let path = dir.path().join("pools.db");
    let watched = open(&path);
    watched.migrate().expect("migrate");
    Handles {
        watched: Arc::new(watched),
        other: Arc::new(open(&path)),
        dir: Some(dir),
    }
}

/// Runs each case on every store.
macro_rules! on_every_store {
    ($($case:ident),* $(,)?) => {
        mod in_memory {
            $(#[test] fn $case() { super::$case(super::in_memory()); })*
        }
        mod sqlite {
            $(#[test] fn $case() { super::$case(super::sqlite()); })*
        }
    };
}

on_every_store!(
    the_first_poll_only_records,
    each_change_by_another_handle_is_reported_once,
    a_renewed_lease_is_not_reported,
    a_size_whose_time_limit_ran_out_is_reported_once,
    a_changed_label_is_reported,
);

fn now() -> DateTime<Utc> {
    FakeClock::new().now()
}

fn lease() -> Duration {
    Duration::minutes(5)
}

fn agent() -> PoolKey {
    PoolKey::new("agent")
}

fn take(store: &Arc<dyn PoolStore>, run: &str) -> Place {
    store
        .acquire(&agent(), &Holder::run(run, "step"), 0, lease(), now())
        .expect("acquire")
        .expect("a place is free")
}

/// Check that a poll at `at` reports the pools, and the next one nothing.
#[track_caller]
fn reported_once(watcher: &mut ChangeWatcher, at: DateTime<Utc>, what: &str) {
    assert_eq!(poll(watcher, at), [Topic::Pools], "{what}");
    assert_eq!(poll(watcher, at), [], "{what}, polled again");
}

#[track_caller]
fn poll(watcher: &mut ChangeWatcher, at: DateTime<Utc>) -> Vec<Topic> {
    watcher.poll(at).expect("poll").topics
}

fn the_first_poll_only_records(handles: Handles) {
    take(&handles.other, "r1");
    let mut watcher = handles.watcher();
    assert!(watcher.poll(now()).expect("poll").is_empty());
    assert!(watcher.poll(now()).expect("poll").is_empty());
    assert_eq!(watcher.every_topic().topics, [Topic::Pools]);
}

fn each_change_by_another_handle_is_reported_once(handles: Handles) {
    let mut watcher = handles.watcher();
    poll(&mut watcher, now());
    let store = &handles.other;

    let place = take(store, "r1");
    reported_once(&mut watcher, now(), "a place taken");

    let next = Holder::run("r2", "step");
    assert!(store.join(&agent(), &next, 0, None, now()).expect("join"));
    reported_once(&mut watcher, now(), "a new waiter");

    assert!(store.cancel_wait(&agent(), &next).expect("cancel_wait"));
    reported_once(&mut watcher, now(), "a waiter gone");

    let moved = store.transfer(&place, &next, lease(), now());
    let Fenced::Applied(place) = moved.expect("transfer") else {
        panic!("the place is still held");
    };
    reported_once(&mut watcher, now(), "a place transferred");

    assert!(store.release(&place).expect("release").is_applied());
    reported_once(&mut watcher, now(), "a place released");

    let merges = PoolKey::new("merge:*");
    store.set_capacity(&merges, 2, None, now()).expect("set");
    reported_once(&mut watcher, now(), "a size set");

    assert!(store.reset_capacity(&merges, now()).expect("reset"));
    reported_once(&mut watcher, now(), "a size reset");
}

fn a_renewed_lease_is_not_reported(handles: Handles) {
    let place = take(&handles.other, "r1");
    let mut watcher = handles.watcher();
    poll(&mut watcher, now());

    let later = now() + Duration::minutes(1);
    let renewed = handles.other.renew(&place, lease(), later).expect("renew");
    assert!(renewed.is_applied());
    assert_eq!(poll(&mut watcher, later), []);
}

fn a_size_whose_time_limit_ran_out_is_reported_once(handles: Handles) {
    let until = now() + Duration::hours(1);
    handles
        .other
        .set_capacity(&agent(), 2, Some(until), now())
        .expect("set");
    let mut watcher = handles.watcher();
    poll(&mut watcher, now());
    assert_eq!(poll(&mut watcher, until - Duration::seconds(1)), []);
    reported_once(&mut watcher, until, "a size that ran out");
}

fn a_changed_label_is_reported(handles: Handles) {
    take(&handles.other, "r1");
    let label = Arc::new(Mutex::new("Fix the cart"));
    let shown = Arc::clone(&label);
    let pools = PoolOps::new(Arc::clone(&handles.watched))
        .with_labels(move |_| Some(shown.lock().unwrap().to_string()));
    let mut watcher = ChangeWatcher::new(pools);
    poll(&mut watcher, now());

    *label.lock().unwrap() = "Fix the basket";
    reported_once(&mut watcher, now(), "a new label");
}

#[test]
fn a_failed_poll_keeps_the_last_reading() {
    let handles = sqlite();
    let path = handles.dir.as_ref().unwrap().path().join("pools.db");
    let conn = rusqlite::Connection::open(path).unwrap();
    let rename = |from: &str, to: &str| {
        conn.execute_batch(&format!("ALTER TABLE {from} RENAME TO {to}"))
            .unwrap();
    };
    let mut watcher = handles.watcher();
    poll(&mut watcher, now());

    let fail = |watcher: &mut ChangeWatcher| {
        rename("runkon_pool_places", "gone");
        let error = watcher.poll(now()).unwrap_err();
        assert_eq!(error.refusal(), None);
        rename("gone", "runkon_pool_places");
    };

    fail(&mut watcher);
    assert_eq!(poll(&mut watcher, now()), [], "nothing changed");

    take(&handles.other, "r1");
    fail(&mut watcher);
    reported_once(&mut watcher, now(), "a change before the failure");
}

#[test]
fn a_panic_in_the_label_hook_keeps_the_last_reading() {
    let handles = in_memory();
    take(&handles.other, "r1");
    let broken = Arc::new(Mutex::new(false));
    let is_broken = Arc::clone(&broken);
    let pools = PoolOps::new(Arc::clone(&handles.watched)).with_labels(move |_| {
        let broken = *is_broken.lock().unwrap();
        assert!(!broken, "the host's hook is broken");
        None
    });
    let mut watcher = ChangeWatcher::new(pools);
    poll(&mut watcher, now());

    let set = handles.other.set_capacity(&agent(), 2, None, now());
    set.expect("set");
    *broken.lock().unwrap() = true;
    let polled = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| watcher.poll(now())));
    assert!(polled.is_err());

    *broken.lock().unwrap() = false;
    reported_once(&mut watcher, now(), "a change before the panic");
}

#[test]
fn the_json_is_a_list_of_topics() {
    let json = serde_json::json!({ "topics": ["pools"] });
    let changes = in_memory().watcher().every_topic();
    assert_eq!(serde_json::to_value(&changes).unwrap(), json);
    assert_eq!(serde_json::from_value::<Changes>(json).unwrap(), changes);
    assert_eq!(Topic::Pools.to_string(), "pools");
    assert_eq!(serde_json::to_value(Topic::Pools).unwrap(), "pools");
}

// ---------------------------------------------------------------------------------------
// The queue

/// Shows an item by its JSON.
struct Plain;

impl OpsHost<Value> for Plain {
    type ItemDetail = ();
    type AddRequest = NoAdd;

    fn item(&self, item: &QueueItem<Value>) -> ItemText<()> {
        ItemText::new(item.payload.to_string(), ())
    }
}

/// A watcher of pools and a queue in memory, with the queue's store.
fn watched_queue() -> (ChangeWatcher, Arc<InMemoryQueueStore>) {
    let queue = Arc::new(InMemoryQueueStore::new());
    let pools: Arc<dyn PoolStore> = Arc::new(InMemoryPoolStore::new(specs()).expect("specs"));
    let stores = RunnerStores {
        queue: queue.clone(),
        runner: queue.clone(),
        pools: Arc::clone(&pools),
        runs: Arc::new(InMemoryWorkflowPersistence::new()),
    };
    let ops = QueueOps::new(stores, queue_phases(), Plain);
    let watcher = ChangeWatcher::new(PoolOps::new(pools)).with_queue(ops);
    (watcher, queue)
}

fn queue_phases() -> Phases {
    Phases::new(vec![PhaseDef::new("run", "build", "agent")]).expect("valid phases")
}

fn enqueue(queue: &InMemoryQueueStore, n: u32) {
    let plan = queue_phases().plan(&[]).expect("a plan");
    let new = NewItem::new(json!({ "n": n }), plan);
    queue.enqueue(new, now()).expect("enqueue");
}

#[test]
fn every_topic_names_the_queue_when_it_is_watched() {
    let (watcher, _) = watched_queue();
    assert_eq!(watcher.every_topic().topics, [Topic::Pools, Topic::Queue]);
}

#[test]
fn a_new_item_is_reported_on_the_queue_topic() {
    let (mut watcher, queue) = watched_queue();
    assert_eq!(poll(&mut watcher, now()), []);
    enqueue(&queue, 1);
    assert_eq!(poll(&mut watcher, now()), [Topic::Queue]);
    assert_eq!(poll(&mut watcher, now()), []);
}

#[test]
fn a_pause_that_runs_out_is_reported_on_the_queue_topic() {
    let (mut watcher, queue) = watched_queue();
    enqueue(&queue, 1);
    let until = now() + Duration::hours(1);
    let pause = Pause::new("release", now()).until(until);
    queue.set_paused(Some(pause), now()).expect("set_paused");
    assert_eq!(poll(&mut watcher, now()), []);
    assert_eq!(poll(&mut watcher, until - Duration::seconds(1)), []);
    assert_eq!(poll(&mut watcher, until), [Topic::Queue]);
    assert_eq!(poll(&mut watcher, until), []);
}

#[test]
fn a_heartbeat_or_a_claims_renewal_alone_is_no_change() {
    let (mut watcher, queue) = watched_queue();
    enqueue(&queue, 1);
    let RunnerClaim::Granted(lease) = queue
        .acquire_runner(&RunnerInfo::new("host-1"), Duration::minutes(5), now())
        .expect("acquire_runner")
    else {
        panic!("held");
    };
    let item = queue.list_open().expect("list_open").remove(0);
    let claim = queue
        .claim(&item.id, &Claimant::agent("a"), Duration::minutes(5), now())
        .expect("claim")
        .into_granted()
        .expect("granted");
    assert_eq!(poll(&mut watcher, now()), []);

    let later = now() + Duration::minutes(1);
    let beat = queue.heartbeat(&lease, Duration::minutes(5), &[], &[], later);
    assert!(beat.expect("heartbeat").is_applied());
    let renewed = queue.renew_claim(&claim, Duration::minutes(5), later);
    assert!(renewed.expect("renew_claim").is_applied());
    assert_eq!(poll(&mut watcher, later), []);

    // A runner whose lease ran out is a change.
    let gone = later + Duration::minutes(6);
    assert_eq!(poll(&mut watcher, gone), [Topic::Queue]);
}

// ---------------------------------------------------------------------------------------
// The runs

/// A watcher of pools and runs in memory, with the run store.
fn watched_runs() -> (ChangeWatcher, Arc<InMemoryWorkflowPersistence>) {
    let runs = Arc::new(InMemoryWorkflowPersistence::new());
    let pools: Arc<dyn PoolStore> = Arc::new(InMemoryPoolStore::new(specs()).expect("specs"));
    let ops = RunOps::new(runs.clone(), Arc::clone(&pools));
    let watcher = ChangeWatcher::new(PoolOps::new(pools)).with_runs(ops);
    (watcher, runs)
}

fn new_run(runs: &InMemoryWorkflowPersistence) -> String {
    run_fixtures::create_run(runs, "build", None, now())
}

#[test]
fn every_topic_names_the_runs_when_they_are_watched() {
    let (watcher, _) = watched_runs();
    let every = watcher.every_topic();
    assert_eq!(every.topics, [Topic::Pools, Topic::Runs]);
    assert!(every.runs.is_empty(), "no ids: every run");
}

#[test]
fn a_new_changed_or_ended_run_is_reported_with_its_id() {
    let (mut watcher, runs) = watched_runs();
    assert!(watcher.poll(now()).expect("poll").is_empty());

    let run = new_run(&runs);
    let changes = watcher.poll(now()).expect("poll");
    assert_eq!(changes.topics, [Topic::Runs]);
    assert_eq!(changes.runs, std::slice::from_ref(&run));
    assert!(watcher.poll(now()).expect("poll").is_empty());

    let _ = runs
        .update_run_status(&run, WorkflowRunStatus::Running, None, None, now())
        .expect("running");
    assert_eq!(
        watcher.poll(now()).expect("poll").runs,
        std::slice::from_ref(&run)
    );

    let _ = runs
        .update_run_status(&run, WorkflowRunStatus::Completed, None, None, now())
        .expect("completed");
    assert_eq!(
        watcher.poll(now()).expect("poll").runs,
        std::slice::from_ref(&run)
    );
    assert!(watcher.poll(now()).expect("poll").is_empty());
}

#[test]
fn a_new_or_changed_step_is_reported_with_its_runs_id() {
    let (mut watcher, runs) = watched_runs();
    let run = new_run(&runs);
    watcher.poll(now()).expect("poll");

    let step = run_fixtures::insert_step(runs.as_ref(), &run, "build", None, now());
    let changes = watcher.poll(now()).expect("poll");
    assert_eq!(changes.runs, std::slice::from_ref(&run), "a new step");
    assert!(watcher.poll(now()).expect("poll").is_empty());

    let status = WorkflowStepStatus::Running;
    run_fixtures::set_step_status(runs.as_ref(), &run, &step, status, now());
    let changes = watcher.poll(now()).expect("poll");
    assert_eq!(changes.runs, std::slice::from_ref(&run), "a step's status");
    assert!(watcher.poll(now()).expect("poll").is_empty());
}

#[test]
fn a_renewed_or_lapsed_lease_is_no_change_of_a_run() {
    let (mut watcher, runs) = watched_runs();
    let run = new_run(&runs);
    let generation = runs
        .acquire_lease(&run, "tok", 60, now())
        .expect("acquire_lease")
        .expect("leased");
    assert!(watcher.poll(now()).expect("poll").is_empty());

    // The holder takes its lease again, as a renewal: the generation stays.
    let later = now() + Duration::seconds(30);
    let renewed = runs
        .acquire_lease(&run, "tok", 60, later)
        .expect("acquire_lease");
    assert_eq!(renewed, Some(generation));
    assert!(watcher.poll(later).expect("poll").is_empty());
    // The lease runs out: the run is no longer held, which is no change of the run.
    assert!(watcher
        .poll(later + Duration::hours(1))
        .expect("poll")
        .is_empty());
}

#[test]
fn the_json_has_the_run_ids_only_when_there_are_some() {
    let json = serde_json::json!({ "topics": ["runs"], "runs": ["r1"] });
    let changes: Changes = serde_json::from_value(json.clone()).expect("changes");
    assert_eq!(changes.runs, ["r1"]);
    assert_eq!(serde_json::to_value(&changes).unwrap(), json);
    assert_eq!(Topic::Runs.to_string(), "runs");
}
