//! The host's part in the queue-wide changes, `OpsHost::may_change_queue` and
//! `OpsHost::queue_changed`, on every store: a host refuses a pause by its length and by its
//! reason's length and nothing is stored, it is asked after runkon's own checks, and it is
//! told once of each action after its write, never after a refusal or when nothing was
//! written.

use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, Utc};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_ops::{
    ItemText, OpError, OpsHost, PauseRequest, QueueAction, QueueOps, Refusal, RefusalCode,
};
use runkon_pool::{InMemoryPoolStore, PoolSpec, PoolStore, SqlitePoolStore};
use runkon_queue::{
    InMemoryQueueStore, Pause, PauseAllow, PhaseDef, Phases, QueueItem, QueueStore, RunnerClaim,
    RunnerInfo, RunnerLease, RunnerRecord, RunnerStore, RunnerStores, SqliteQueueStore,
};
use runkon_test_support::FakeClock;
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------------------
// The host

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Ticket {
    number: u32,
}

/// The longest pause the host allows.
const MAX_PAUSE_HOURS: i64 = 24;
/// The longest reason of a pause the host allows, in characters.
const MAX_PAUSE_REASON: usize = 40;

#[derive(Default)]
struct HostState {
    /// Whether the host refuses every queue change.
    refuse_all: Mutex<bool>,
    /// What `may_change_queue` was asked.
    asked: Mutex<Vec<QueueAction>>,
    /// What `queue_changed` was told.
    told: Mutex<Vec<QueueAction>>,
}

/// A host that limits a pause's length and its reason's, and records what it is asked and
/// told.
#[derive(Clone, Default)]
struct Host(Arc<HostState>);

impl Host {
    fn refuse_all(&self) {
        *self.0.refuse_all.lock().unwrap() = true;
    }

    fn asked(&self) -> Vec<QueueAction> {
        self.0.asked.lock().unwrap().clone()
    }

    fn told(&self) -> Vec<QueueAction> {
        self.0.told.lock().unwrap().clone()
    }
}

impl OpsHost<Ticket> for Host {
    type ItemDetail = u32;
    type AddRequest = runkon_ops::NoAdd;

    fn item(&self, item: &QueueItem<Ticket>) -> ItemText<u32> {
        let number = item.payload.number;
        ItemText::new(format!("#{number}"), number)
    }

    fn may_change_queue(&self, action: &QueueAction) -> Result<(), Refusal> {
        self.0.asked.lock().unwrap().push(action.clone());
        if *self.0.refuse_all.lock().unwrap() {
            return Err(Refusal::new(RefusalCode::NotAllowed, "not today"));
        }
        if let QueueAction::Pause { request } = action {
            if request
                .until
                .is_some_and(|until| until > now() + Duration::hours(MAX_PAUSE_HOURS))
            {
                return Err(Refusal::new(
                    RefusalCode::NotAllowed,
                    format!("a pause lasts {MAX_PAUSE_HOURS} hours at most"),
                ));
            }
            if request.reason.chars().count() > MAX_PAUSE_REASON {
                return Err(Refusal::new(
                    RefusalCode::NotAllowed,
                    format!("a pause's reason has {MAX_PAUSE_REASON} characters at most"),
                ));
            }
        }
        Ok(())
    }

    fn queue_changed(&self, action: &QueueAction) {
        self.0.told.lock().unwrap().push(action.clone());
    }
}

// ---------------------------------------------------------------------------------------
// The stores

struct Setup {
    queue: Arc<dyn QueueStore>,
    runner: Arc<dyn RunnerStore>,
    pools: Arc<dyn PoolStore>,
    runs: Arc<InMemoryWorkflowPersistence>,
    host: Host,
    _dir: Option<tempfile::TempDir>,
}

type Open = fn() -> Setup;

fn specs() -> Vec<PoolSpec> {
    vec![PoolSpec::new("agent", 1)]
}

fn in_memory() -> Setup {
    let queue = Arc::new(InMemoryQueueStore::new());
    Setup {
        queue: queue.clone(),
        runner: queue,
        pools: Arc::new(InMemoryPoolStore::new(specs()).expect("valid specs")),
        runs: Arc::new(InMemoryWorkflowPersistence::new()),
        host: Host::default(),
        _dir: None,
    }
}

fn sqlite() -> Setup {
    use runkon_pool::SchemaStore as _;
    use runkon_queue::SchemaStore as _;

    let dir = tempfile::tempdir().expect("a temporary directory");
    // Each store on a connection as its `open` makes it, whose SQL the query plan check
    // records.
    let file = |name: &str| runkon_test_support::sql::file_shared(&dir.path().join(name));
    let queue = SqliteQueueStore::open_checked(file("queue.db")).expect("open");
    queue.migrate().expect("migrate");
    let pools = SqlitePoolStore::open_checked(file("pools.db"), specs()).expect("open");
    pools.migrate().expect("migrate");
    let queue = Arc::new(queue);
    Setup {
        queue: queue.clone(),
        runner: queue,
        pools: Arc::new(pools),
        runs: Arc::new(InMemoryWorkflowPersistence::new()),
        host: Host::default(),
        _dir: Some(dir),
    }
}

impl Setup {
    fn ops(&self) -> QueueOps<Ticket, Host> {
        let stores = RunnerStores {
            queue: Arc::clone(&self.queue),
            runner: Arc::clone(&self.runner),
            pools: Arc::clone(&self.pools),
            runs: self.runs.clone(),
        };
        let phases =
            Phases::new(vec![PhaseDef::new("run", "ticket-to-pr", "agent")]).expect("phases");
        QueueOps::new(stores, phases, self.host.clone())
    }

    /// A live runner.
    fn live_runner(&self) -> RunnerLease {
        match self
            .runner
            .acquire_runner(&RunnerInfo::new("host-1"), Duration::hours(1), now())
            .expect("acquire_runner")
        {
            RunnerClaim::Granted(lease) => lease,
            RunnerClaim::Held(_) => panic!("held"),
        }
    }

    /// The runner's record and the pause, to compare before and after.
    fn snapshot(&self) -> (Option<RunnerRecord>, Option<Pause>) {
        (
            self.runner.runner().expect("runner"),
            self.runner.pause().expect("pause"),
        )
    }
}

fn now() -> DateTime<Utc> {
    FakeClock::new().now()
}

fn request(reason: &str, until: Option<DateTime<Utc>>) -> PauseRequest {
    PauseRequest {
        reason: reason.into(),
        until,
        allow: PauseAllow::default(),
    }
}

/// The refusal of `result`, which must be one.
#[track_caller]
fn refusal<T: std::fmt::Debug>(result: Result<T, OpError>) -> Refusal {
    match result {
        Err(OpError::Refused(refusal)) => refusal,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Runs each case on every store.
macro_rules! on_every_store {
    ($($case:ident),* $(,)?) => {
        mod in_memory {
            $(#[test] fn $case() { super::$case(super::in_memory); })*
        }
        mod sqlite {
            $(#[test] fn $case() { super::$case(super::sqlite); })*
        }
    };
}

on_every_store!(
    a_pause_longer_than_the_host_allows_is_refused_and_nothing_is_stored,
    a_pause_whose_reason_is_longer_than_the_host_allows_is_refused_and_nothing_is_stored,
    a_pause_the_host_allows_is_stored_and_the_host_gets_the_whole_request,
    each_action_is_told_once_after_its_write,
    a_refusal_by_the_host_writes_nothing_and_is_not_told,
    nothing_written_is_not_told,
    runkons_own_refusals_come_before_the_host,
);

// ---------------------------------------------------------------------------------------
// A pause the host refuses

fn a_pause_longer_than_the_host_allows_is_refused_and_nothing_is_stored(open: Open) {
    let setup = open();
    let long = request("deploy freeze", Some(now() + Duration::hours(48)));

    let refused = refusal(setup.ops().pause(&long, now()));
    assert_eq!(refused.code, RefusalCode::NotAllowed);
    assert!(refused.message.contains("24 hours"), "{}", refused.message);
    assert_eq!(setup.runner.pause().expect("pause"), None);
    assert_eq!(
        setup.host.asked(),
        vec![QueueAction::Pause { request: long }]
    );
    assert!(setup.host.told().is_empty());
}

fn a_pause_whose_reason_is_longer_than_the_host_allows_is_refused_and_nothing_is_stored(
    open: Open,
) {
    let setup = open();
    let wordy = request(&"a".repeat(MAX_PAUSE_REASON + 1), None);

    let refused = refusal(setup.ops().pause(&wordy, now()));
    assert_eq!(refused.code, RefusalCode::NotAllowed);
    assert!(refused.message.contains("reason"), "{}", refused.message);
    assert_eq!(setup.runner.pause().expect("pause"), None);
    assert!(setup.host.told().is_empty());
}

fn a_pause_the_host_allows_is_stored_and_the_host_gets_the_whole_request(open: Open) {
    let setup = open();
    let mut allowed = request("deploy freeze", Some(now() + Duration::hours(2)));
    allowed.allow = PauseAllow::StartedRuns;

    let paused = setup.ops().pause(&allowed, now()).expect("pause");
    assert_eq!(paused.pause.reason, "deploy freeze");
    assert_eq!(setup.runner.pause().expect("pause"), Some(paused.pause));
    let action = QueueAction::Pause { request: allowed };
    assert_eq!(setup.host.asked(), vec![action.clone()]);
    assert_eq!(setup.host.told(), vec![action]);
}

// ---------------------------------------------------------------------------------------
// queue_changed

fn each_action_is_told_once_after_its_write(open: Open) {
    let setup = open();
    let _lease = setup.live_runner();
    let ops = setup.ops();
    let pause = request("deploy freeze", None);

    ops.pause(&pause, now()).expect("pause");
    assert_eq!(
        setup.host.told(),
        vec![QueueAction::Pause {
            request: pause.clone()
        }]
    );

    let resumed = ops.resume(now()).expect("resume");
    assert!(resumed.cleared.is_some());
    assert_eq!(setup.host.told().last(), Some(&QueueAction::Resume));

    let asked = ops.stop_runner(now()).expect("stop_runner");
    assert!(asked.runner_live);
    assert_eq!(setup.host.told().last(), Some(&QueueAction::StopRunner));

    let cancelled = ops.cancel_stop(now()).expect("cancel_stop");
    assert!(cancelled.withdrawn);
    assert_eq!(setup.host.told().last(), Some(&QueueAction::CancelStop));

    let dropped = ops.drop_holds(now()).expect("drop_holds");
    assert!(dropped.runner_live);

    // Once each, in order, each after the host allowed it.
    let all = vec![
        QueueAction::Pause { request: pause },
        QueueAction::Resume,
        QueueAction::StopRunner,
        QueueAction::CancelStop,
        QueueAction::DropHolds,
    ];
    assert_eq!(setup.host.told(), all);
    assert_eq!(setup.host.asked(), all);
}

fn a_refusal_by_the_host_writes_nothing_and_is_not_told(open: Open) {
    let setup = open();
    let _lease = setup.live_runner();
    let stored = Pause::new("before", now());
    setup
        .runner
        .set_paused(Some(stored), now())
        .expect("set_paused");
    setup.host.refuse_all();
    let ops = setup.ops();
    let before = setup.snapshot();

    let refusals = [
        refusal(ops.pause(&request("deploy freeze", None), now())),
        refusal(ops.resume(now())),
        refusal(ops.stop_runner(now())),
        refusal(ops.drop_holds(now())),
    ];
    for refused in &refusals {
        assert_eq!(refused.code, RefusalCode::NotAllowed);
    }
    assert_eq!(setup.snapshot(), before);

    // A stop to withdraw, stored before the host refuses its withdrawal.
    assert!(setup.runner.request_stop(now()).expect("request_stop"));
    let before = setup.snapshot();
    let refused = refusal(ops.cancel_stop(now()));
    assert_eq!(refused.code, RefusalCode::NotAllowed);
    assert_eq!(setup.snapshot(), before);
    assert!(before.0.expect("a record").stop_requested);

    assert_eq!(setup.host.asked().len(), 5);
    assert!(setup.host.told().is_empty());
}

fn nothing_written_is_not_told(open: Open) {
    let setup = open();
    let ops = setup.ops();

    // No pause stored, and no runner live.
    let resumed = ops.resume(now()).expect("resume");
    assert!(resumed.cleared.is_none());
    assert!(!ops.stop_runner(now()).expect("stop_runner").runner_live);
    assert!(!ops.cancel_stop(now()).expect("cancel_stop").withdrawn);
    assert!(!ops.drop_holds(now()).expect("drop_holds").runner_live);
    assert!(setup.host.told().is_empty());

    // A live runner, with no stop to withdraw.
    let _lease = setup.live_runner();
    let cancelled = ops.cancel_stop(now()).expect("cancel_stop");
    assert!(!cancelled.withdrawn);
    assert!(cancelled.runner_live);
    assert!(setup.host.told().is_empty());
}

fn runkons_own_refusals_come_before_the_host(open: Open) {
    let setup = open();
    let lease = setup.live_runner();
    let ops = setup.ops();

    // An empty reason, and an until not after now.
    for invalid in [request(" ", None), request("deploy freeze", Some(now()))] {
        let refused = refusal(ops.pause(&invalid, now()));
        assert_eq!(refused.code, RefusalCode::InvalidPause);
    }
    assert_eq!(setup.runner.pause().expect("pause"), None);

    // A stop the runner was told of already.
    ops.stop_runner(now()).expect("stop_runner");
    let beat = setup
        .runner
        .heartbeat(&lease, Duration::hours(1), &[], &[], now());
    assert!(beat.expect("heartbeat").is_applied());
    let refused = refusal(ops.cancel_stop(now()));
    assert_eq!(refused.code, RefusalCode::StopAlreadyDelivered);

    // The host was asked only about the stop, and told only of it.
    assert_eq!(setup.host.asked(), vec![QueueAction::StopRunner]);
    assert_eq!(setup.host.told(), vec![QueueAction::StopRunner]);
}
