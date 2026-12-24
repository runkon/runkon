//! The host's own edit of an item, `OpsHost::change`, on every store: it arrives in the same
//! write as runkon's change, an error stores nothing, it runs again on the item another
//! writer changed, each of the five operations calls it with its action, a clear with no
//! mark doesn't, and an edit of what the store owns fails.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, Utc};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::traits::persistence::{NewRun, RunStore};
use runkon_ops::{
    ItemAction, ItemFilter, ItemText, MarkBeingFixed, OpError, OpsHost, QueueOps, Refusal,
    RefusalCode, ResumeRun, RunOps, RunResumed, SetAfter,
};
use runkon_pool::{InMemoryPoolStore, PoolSpec, PoolStore, SqlitePoolStore};
use runkon_queue::{
    AfterTarget, Claim, ClaimEnd, ClaimEnded, Claimant, Claimed, Fenced, InMemoryQueueStore,
    ItemId, ItemRevision, NewItem, ParkReason, PhaseDef, PhaseName, PhaseState, PhaseStep, Phases,
    Placement, QueueError, QueueItem, QueueStore, RememberedResult, RemoveOutcome, RetryOption,
    RunnerStore, RunnerStores, SqliteQueueStore, StoredItem,
};
use runkon_test_support::FakeClock;
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------------------
// The host

/// A ticket host's item. `edited` is the field the host's `change` edits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Ticket {
    number: u32,
    #[serde(default)]
    edited: u32,
}

/// What a caller sends to add a ticket.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct AddTicket {
    number: u32,
}

/// The host's edit, set per test.
type Hook = Box<
    dyn Fn(&ItemAction, &QueueItem<Ticket>, &mut QueueItem<Ticket>) -> Result<(), OpError>
        + Send
        + Sync,
>;

/// One call of `change`: the action, the item as read, and the item as runkon left it.
#[derive(Debug, Clone)]
struct Call {
    action: ItemAction,
    before: QueueItem<Ticket>,
    after: QueueItem<Ticket>,
}

#[derive(Default)]
struct HostState {
    hook: Mutex<Option<Hook>>,
    calls: Mutex<Vec<Call>>,
    asked: Mutex<Vec<ItemAction>>,
}

/// A host that records what `may` and `change` are asked, and edits as its hook says.
#[derive(Clone, Default)]
struct Host(Arc<HostState>);

impl Host {
    fn set_hook(
        &self,
        hook: impl Fn(&ItemAction, &QueueItem<Ticket>, &mut QueueItem<Ticket>) -> Result<(), OpError>
            + Send
            + Sync
            + 'static,
    ) {
        *self.0.hook.lock().unwrap() = Some(Box::new(hook));
    }

    fn calls(&self) -> Vec<Call> {
        self.0.calls.lock().unwrap().clone()
    }

    fn asked(&self) -> Vec<ItemAction> {
        self.0.asked.lock().unwrap().clone()
    }

    fn forget(&self) {
        self.0.calls.lock().unwrap().clear();
        self.0.asked.lock().unwrap().clear();
    }
}

impl OpsHost<Ticket> for Host {
    type ItemDetail = u32;
    type AddRequest = AddTicket;

    fn item(&self, item: &QueueItem<Ticket>) -> ItemText<u32> {
        let number = item.payload.number;
        ItemText::new(format!("#{number}"), number)
    }

    fn new_item(&self, request: AddTicket) -> Result<NewItem<Ticket>, Refusal> {
        let ticket = Ticket {
            number: request.number,
            edited: 0,
        };
        Ok(NewItem::new(ticket, plan()))
    }

    fn may(&self, _item: &QueueItem<Ticket>, action: &ItemAction) -> Result<(), Refusal> {
        self.0.asked.lock().unwrap().push(action.clone());
        Ok(())
    }

    fn change(
        &self,
        action: &ItemAction,
        before: &QueueItem<Ticket>,
        after: &mut QueueItem<Ticket>,
    ) -> Result<(), OpError> {
        self.0.calls.lock().unwrap().push(Call {
            action: action.clone(),
            before: before.clone(),
            after: after.clone(),
        });
        match &*self.0.hook.lock().unwrap() {
            Some(hook) => hook(action, before, after),
            None => Ok(()),
        }
    }
}

/// A hook that counts its edits in the payload.
fn count_edits(
    _action: &ItemAction,
    _before: &QueueItem<Ticket>,
    after: &mut QueueItem<Ticket>,
) -> Result<(), OpError> {
    after.payload.edited += 1;
    Ok(())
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
    vec![PoolSpec::new("agent", 1), PoolSpec::new("merge", 1)]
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
    let queue = SqliteQueueStore::open(&dir.path().join("queue.db")).expect("open");
    queue.migrate().expect("migrate");
    let pools = SqlitePoolStore::open(&dir.path().join("pools.db"), specs()).expect("open");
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
    fn stores_over(&self, queue: Arc<dyn QueueStore>) -> RunnerStores {
        RunnerStores {
            queue,
            runner: Arc::clone(&self.runner),
            pools: Arc::clone(&self.pools),
            runs: self.runs.clone(),
        }
    }

    fn ops(&self) -> QueueOps<Ticket, Host> {
        QueueOps::new(
            self.stores_over(Arc::clone(&self.queue)),
            phases(),
            self.host.clone(),
        )
    }

    /// The operations over a [`Watched`] wrapper of the queue, and the wrapper.
    fn watched(&self) -> (QueueOps<Ticket, Host>, Arc<Watched>) {
        let watched = Arc::new(Watched {
            inner: Arc::clone(&self.queue),
            race: Mutex::new(None),
            updates: AtomicUsize::new(0),
            seen: Mutex::new(Vec::new()),
        });
        let ops = QueueOps::new(
            self.stores_over(watched.clone()),
            phases(),
            self.host.clone(),
        );
        (ops, watched)
    }

    /// A pending ticket, at the end of the queue.
    fn ticket(&self, number: u32) -> StoredItem {
        let new = NewItem::new(Ticket { number, edited: 0 }, plan());
        self.queue
            .enqueue(new.encode().expect("encode"), now())
            .expect("enqueue")
    }

    fn get(&self, item: &StoredItem) -> StoredItem {
        self.queue.get(&item.id).expect("get").expect("stored")
    }

    fn payload(&self, item: &StoredItem) -> Ticket {
        self.get(item).decode::<Ticket>().expect("decode").payload
    }

    /// Change `item` as stored, and store it.
    fn change(&self, item: &StoredItem, change: impl FnOnce(&mut StoredItem)) -> StoredItem {
        let mut stored = self.get(item);
        change(&mut stored);
        match self.queue.update(&stored, now()).expect("update") {
            Fenced::Applied(stored) => stored,
            Fenced::Stale => panic!("stale"),
        }
    }

    /// A pending ticket, parked by a person: it offers starting over and closing.
    fn parked(&self, number: u32) -> StoredItem {
        let item = self.ticket(number);
        self.change(&item, |it| {
            let reason = ParkReason::Held {
                note: "not yet".into(),
            };
            it.park(reason, now()).expect("park");
        })
    }

    /// A parked ticket with a being-fixed mark.
    fn marked(&self, number: u32) -> StoredItem {
        let item = self.parked(number);
        self.change(&item, |it| {
            it.mark_being_fixed(
                "on it",
                Some("ann".into()),
                now() + Duration::hours(1),
                now(),
            )
            .expect("mark");
        })
    }

    /// `item` held on `other`.
    fn hold_after(&self, item: &StoredItem, other: &StoredItem) -> StoredItem {
        let queue = Arc::clone(&self.queue);
        let lookup = move |id: &ItemId| -> Result<Option<AfterTarget>, QueueError> {
            Ok(queue.get(id)?.map(|it| AfterTarget::of(&it)))
        };
        self.change(item, |it| {
            it.set_after(other.id, lookup, now()).expect("set_after");
        })
    }

    /// A claim on a fresh item, for a hook to put on another.
    fn some_claim(&self) -> Claim {
        let other = self.ticket(99);
        self.queue
            .claim(
                &other.id,
                &Claimant::agent("runner"),
                Duration::hours(1),
                now(),
            )
            .expect("claim")
            .into_granted()
            .expect("granted")
    }

    /// A run that failed, and an item parked in its first phase because of it.
    fn parked_on_run(&self, number: u32) -> (String, StoredItem) {
        let new = NewRun {
            workflow_name: "ticket-to-pr".into(),
            parent_run_id: String::new(),
            dry_run: false,
            trigger: "queue".into(),
            definition_snapshot: None,
            parent_workflow_run_id: None,
        };
        let run = self.runs.create_run(new, now()).expect("create_run").id;
        let _ = self
            .runs
            .update_run_status(&run, WorkflowRunStatus::Failed, None, None, now())
            .expect("failed");
        let item = self.ticket(number);
        let item = self.change(&item, |it| {
            let mut phase = PhaseState::in_phase("run", PhaseStep::Running);
            if let PhaseState::InPhase { run_id, .. } = &mut phase {
                *run_id = Some(run.clone());
            }
            it.phase = phase;
            let reason = ParkReason::Failed {
                phase: Some(PhaseName::new("run")),
                run_id: Some(run.clone()),
                error: "the build broke".into(),
            };
            it.park(reason, now()).expect("park");
        });
        (run, item)
    }
}

fn phases() -> Phases {
    Phases::new(vec![
        PhaseDef::new("run", "ticket-to-pr", "agent").running_agents(),
        PhaseDef::new("finish", "verify-and-merge", "merge"),
    ])
    .expect("valid phases")
}

fn plan() -> Vec<PhaseName> {
    phases().plan(&[]).expect("a plan")
}

fn now() -> DateTime<Utc> {
    FakeClock::new().now()
}

fn id(item: &StoredItem) -> String {
    item.id.to_string()
}

fn until() -> DateTime<Utc> {
    now() + Duration::hours(2)
}

fn mark() -> MarkBeingFixed {
    MarkBeingFixed {
        note: "bumping the lock file".into(),
        until: until(),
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

/// The failure of `result`, which must be one.
#[track_caller]
fn failure<T: std::fmt::Debug>(result: Result<T, OpError>) -> String {
    match result {
        Err(error @ OpError::Failed(_)) => error.to_string(),
        other => panic!("expected a failure, got {other:?}"),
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
    a_retry_and_the_hosts_edit_arrive_in_one_write,
    a_mark_and_the_hosts_edit_arrive_in_one_write,
    a_refusal_from_the_hook_stores_nothing,
    a_failure_of_the_hook_stores_nothing,
    the_hook_runs_again_on_the_item_another_writer_changed,
    each_operation_calls_the_hook_with_its_action,
    a_resume_of_a_queued_run_calls_the_hook_as_a_retry,
    a_clear_with_no_mark_does_not_call_the_hook,
    a_hook_that_changes_what_the_store_owns_fails_and_stores_nothing,
    may_and_change_see_what_the_mark_asks,
    the_other_operations_do_not_call_the_hook,
);

// ---------------------------------------------------------------------------------------
// A store that is watched

/// What another writer does to the item before the operation's next update.
type RaceWrite = Box<dyn FnOnce(&dyn QueueStore, &ItemId) + Send>;

/// A queue store whose updates are counted and followed by a read of the item, as an
/// observer reading after every change sees it. A race, when set, writes the item just
/// before the operation's next update.
struct Watched {
    inner: Arc<dyn QueueStore>,
    race: Mutex<Option<RaceWrite>>,
    updates: AtomicUsize,
    seen: Mutex<Vec<StoredItem>>,
}

impl Watched {
    fn updates(&self) -> usize {
        self.updates.load(Ordering::SeqCst)
    }

    fn seen(&self) -> Vec<StoredItem> {
        self.seen.lock().unwrap().clone()
    }

    fn race(&self, write: impl FnOnce(&dyn QueueStore, &ItemId) + Send + 'static) {
        *self.race.lock().unwrap() = Some(Box::new(write));
    }

    fn observe(&self, id: &ItemId) {
        if let Some(item) = self.inner.get(id).expect("get") {
            self.seen.lock().unwrap().push(item);
        }
    }
}

impl QueueStore for Watched {
    fn enqueue(
        &self,
        item: NewItem<serde_json::Value>,
        now: DateTime<Utc>,
    ) -> Result<StoredItem, QueueError> {
        let stored = self.inner.enqueue(item, now)?;
        self.observe(&stored.id);
        Ok(stored)
    }

    fn enqueue_at(
        &self,
        items: Vec<NewItem<serde_json::Value>>,
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        let stored = self.inner.enqueue_at(items, place, now)?;
        stored.iter().for_each(|item| self.observe(&item.id));
        Ok(stored)
    }

    fn reposition(
        &self,
        items: &[ItemId],
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        let order = self.inner.reposition(items, place, now)?;
        items.iter().for_each(|id| self.observe(id));
        Ok(order)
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
        now: DateTime<Utc>,
    ) -> Result<Fenced<StoredItem>, QueueError> {
        self.updates.fetch_add(1, Ordering::SeqCst);
        let race = self.race.lock().unwrap().take();
        if let Some(write) = race {
            write(self.inner.as_ref(), &item.id);
            self.observe(&item.id);
        }
        let result = self.inner.update(item, now);
        self.observe(&item.id);
        result
    }

    fn remove(&self, id: &ItemId) -> Result<bool, QueueError> {
        self.inner.remove(id)
    }

    fn remove_unchanged(
        &self,
        items: &[ItemRevision],
        now: DateTime<Utc>,
    ) -> Result<RemoveOutcome, QueueError> {
        self.inner.remove_unchanged(items, now)
    }

    fn claim(
        &self,
        id: &ItemId,
        claimant: &Claimant,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Claimed, QueueError> {
        self.inner.claim(id, claimant, lease, now)
    }

    fn renew_claim(
        &self,
        claim: &Claim,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        self.inner.renew_claim(claim, lease, now)
    }

    fn attach_run(
        &self,
        claim: &Claim,
        run_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        self.inner.attach_run(claim, run_id, now)
    }

    fn end_claim(
        &self,
        claim: &Claim,
        end: ClaimEnd,
        now: DateTime<Utc>,
    ) -> Result<Fenced<ClaimEnded>, QueueError> {
        self.inner.end_claim(claim, end, now)
    }

    fn reap_expired_claims(&self, now: DateTime<Utc>) -> Result<Vec<ClaimEnded>, QueueError> {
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

// ---------------------------------------------------------------------------------------
// One write

fn a_retry_and_the_hosts_edit_arrive_in_one_write(open: Open) {
    let setup = open();
    let item = setup.parked(1);
    setup.host.set_hook(|_, _, after| {
        after.payload.edited = 1;
        after
            .set_base_conflict(vec!["Cargo.lock".into()], now())
            .map_err(OpError::failed)
    });
    let (ops, watched) = setup.watched();

    let changed = ops.retry(&id(&item), None, now()).expect("retry");
    assert!(changed.item.park.is_none());

    // One write, and every read of the item has both changes or neither.
    assert_eq!(watched.updates(), 1);
    let mut seen = vec![item.clone()];
    seen.extend(watched.seen());
    assert!(seen.len() >= 2);
    for stored in &seen {
        let ticket: Ticket = serde_json::from_value(stored.payload.clone()).expect("a ticket");
        let retried = stored.park.is_none();
        assert_eq!(
            retried,
            ticket.edited == 1,
            "a half-changed item: {stored:?}"
        );
        assert_eq!(
            retried,
            stored.base_conflict.is_some(),
            "a half-changed item: {stored:?}"
        );
    }
    let stored = setup.get(&item);
    assert!(stored.park.is_none());
    assert_eq!(setup.payload(&item).edited, 1);
    assert_eq!(
        stored.base_conflict.as_ref().map(|mark| mark.files.clone()),
        Some(vec!["Cargo.lock".to_string()])
    );
}

fn a_mark_and_the_hosts_edit_arrive_in_one_write(open: Open) {
    let setup = open();
    let item = setup.parked(1);
    setup.host.set_hook(|_, _, after| {
        after.payload.edited = 7;
        Ok(())
    });
    let (ops, watched) = setup.watched();

    ops.mark_being_fixed(&id(&item), &mark(), Some("ann".into()), now())
        .expect("mark");

    assert_eq!(watched.updates(), 1);
    let mut seen = vec![item.clone()];
    seen.extend(watched.seen());
    for stored in &seen {
        let ticket: Ticket = serde_json::from_value(stored.payload.clone()).expect("a ticket");
        let marked = stored
            .park
            .as_ref()
            .is_some_and(|park| park.being_fixed.is_some());
        assert_eq!(
            marked,
            ticket.edited == 7,
            "a half-changed item: {stored:?}"
        );
    }
    let stored = setup.get(&item);
    let being_fixed = stored
        .park
        .and_then(|park| park.being_fixed)
        .expect("marked");
    assert_eq!(being_fixed.note, "bumping the lock file");
    assert_eq!(setup.payload(&item).edited, 7);
}

// ---------------------------------------------------------------------------------------
// Errors

fn a_refusal_from_the_hook_stores_nothing(open: Open) {
    let setup = open();
    let item = setup.parked(1);
    setup.host.set_hook(|_, _, after| {
        after.payload.edited = 1;
        Err(Refusal::new(RefusalCode::NotAllowed, "its branch is locked").into())
    });
    let (ops, watched) = setup.watched();

    let refused = refusal(ops.retry(&id(&item), None, now()));
    assert_eq!(refused.code, RefusalCode::NotAllowed);
    assert_eq!(refused.message, "its branch is locked");
    assert_eq!(watched.updates(), 0);
    assert_eq!(setup.get(&item), item);
}

fn a_failure_of_the_hook_stores_nothing(open: Open) {
    let setup = open();
    let item = setup.parked(1);
    setup.host.set_hook(|_, _, after| {
        after.payload.edited = 1;
        Err(OpError::failed("the host's database is down"))
    });
    let (ops, watched) = setup.watched();

    let failed = failure(ops.mark_being_fixed(&id(&item), &mark(), None, now()));
    assert!(failed.contains("the host's database is down"), "{failed}");
    assert_eq!(watched.updates(), 0);
    assert_eq!(setup.get(&item), item);
}

// ---------------------------------------------------------------------------------------
// Tries

fn the_hook_runs_again_on_the_item_another_writer_changed(open: Open) {
    let setup = open();
    let item = setup.parked(1);
    // The host copies the ticket's number as it read it.
    setup.host.set_hook(|_, before, after| {
        after.payload.edited = before.payload.number;
        Ok(())
    });
    let (ops, watched) = setup.watched();
    // Another writer renumbers the ticket just before the first write.
    watched.race(|store, id| {
        let mut stored = store.get(id).unwrap().expect("stored");
        stored.payload["number"] = serde_json::json!(42);
        assert!(store.update(&stored, now()).unwrap().is_applied());
    });

    ops.retry(&id(&item), None, now()).expect("retry");

    let calls = setup.host.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].before.payload.number, 1);
    assert_eq!(calls[0].before.revision, item.revision);
    assert_eq!(calls[1].before.payload.number, 42);
    assert!(calls[1].before.revision > item.revision);
    // Each try asked `may` again too.
    assert_eq!(setup.host.asked().len(), 2);
    assert_eq!(watched.updates(), 2);
    let stored = setup.get(&item);
    assert!(stored.park.is_none());
    assert_eq!(setup.payload(&item).edited, 42);
}

// ---------------------------------------------------------------------------------------
// The five operations

/// One of the operations the hook covers.
struct Case {
    name: &'static str,
    /// The item to change, made in the store, and the action the host should be told of.
    prepare: fn(&Setup) -> (StoredItem, ItemAction),
    /// The change, by item id.
    change: fn(&QueueOps<Ticket, Host>, &str) -> Result<(), OpError>,
    /// Whether runkon's own change is in the stored item.
    done: fn(&StoredItem) -> bool,
}

fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "retry",
            prepare: |setup| {
                let action = ItemAction::Retry {
                    option: RetryOption::StartOver,
                };
                (setup.parked(1), action)
            },
            change: |ops, item| {
                ops.retry(item, Some(RetryOption::StartOver), now())
                    .map(drop)
            },
            done: |stored| stored.park.is_none(),
        },
        Case {
            name: "set_after",
            prepare: |setup| {
                let other = setup.ticket(2);
                let item = setup.ticket(1);
                let action = ItemAction::SetAfter {
                    other: other.id,
                    then: None,
                    phase: None,
                    accept_done: false,
                };
                (item, action)
            },
            change: |ops, item| {
                let other = ops.list(ItemFilter::Open, now())?.items[0].id.to_string();
                ops.set_after(item, &SetAfter::on(other), now()).map(drop)
            },
            done: |stored| stored.after.is_some(),
        },
        Case {
            name: "release_after",
            prepare: |setup| {
                let other = setup.ticket(2);
                let item = setup.ticket(1);
                (setup.hold_after(&item, &other), ItemAction::ReleaseAfter)
            },
            change: |ops, item| ops.release_after(item, now()).map(drop),
            done: |stored| stored.after.is_none(),
        },
        Case {
            name: "mark_being_fixed",
            prepare: |setup| {
                let action = ItemAction::MarkBeingFixed {
                    by: Some("ann".into()),
                    note: "bumping the lock file".into(),
                    until: until(),
                };
                (setup.parked(1), action)
            },
            change: |ops, item| {
                ops.mark_being_fixed(item, &mark(), Some("ann".into()), now())
                    .map(drop)
            },
            done: |stored| {
                stored
                    .park
                    .as_ref()
                    .is_some_and(|park| park.being_fixed.is_some())
            },
        },
        Case {
            name: "clear_being_fixed",
            prepare: |setup| (setup.marked(1), ItemAction::ClearBeingFixed),
            change: |ops, item| {
                let cleared = ops.clear_being_fixed(item, now())?;
                assert!(cleared.cleared);
                Ok(())
            },
            done: |stored| {
                stored
                    .park
                    .as_ref()
                    .is_some_and(|park| park.being_fixed.is_none())
            },
        },
    ]
}

fn each_operation_calls_the_hook_with_its_action(open: Open) {
    for case in cases() {
        let setup = open();
        let (item, action) = (case.prepare)(&setup);
        setup.host.set_hook(count_edits);
        let (ops, watched) = setup.watched();

        (case.change)(&ops, &id(&item)).unwrap_or_else(|error| panic!("{}: {error}", case.name));

        let calls = setup.host.calls();
        assert_eq!(calls.len(), 1, "{}", case.name);
        assert_eq!(calls[0].action, action, "{}", case.name);
        assert_eq!(calls[0].before.id, item.id, "{}", case.name);
        assert_eq!(calls[0].before.revision, item.revision, "{}", case.name);
        assert_eq!(watched.updates(), 1, "{}", case.name);
        let stored = setup.get(&item);
        assert!((case.done)(&stored), "{}: runkon's change", case.name);
        assert_eq!(
            setup.payload(&item).edited,
            1,
            "{}: the host's edit",
            case.name
        );
    }
}

fn a_resume_of_a_queued_run_calls_the_hook_as_a_retry(open: Open) {
    let setup = open();
    let (run, item) = setup.parked_on_run(1);
    setup.host.set_hook(count_edits);
    let runs = RunOps::new(setup.runs.clone(), Arc::clone(&setup.pools)).with_queue(setup.ops());

    let request = ResumeRun {
        step: Some("build".into()),
        host: None,
    };
    let resumed = runs.resume(&run, &request, now()).expect("resume");
    assert!(matches!(resumed, RunResumed::Runner { .. }), "{resumed:?}");

    let calls = setup.host.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].action,
        ItemAction::Retry {
            option: RetryOption::ResumeFrom {
                run_id: run.clone(),
                step: Some("build".into()),
            },
        }
    );
    let stored = setup.get(&item);
    assert!(stored.park.is_none());
    assert_eq!(setup.payload(&item).edited, 1);
}

fn a_clear_with_no_mark_does_not_call_the_hook(open: Open) {
    let setup = open();
    let item = setup.parked(1);
    setup.host.set_hook(count_edits);
    let (ops, watched) = setup.watched();

    let cleared = ops.clear_being_fixed(&id(&item), now()).expect("clear");
    assert!(!cleared.cleared);
    assert!(setup.host.calls().is_empty());
    assert_eq!(watched.updates(), 0);
    assert_eq!(setup.get(&item), item);
}

// ---------------------------------------------------------------------------------------
// What the store owns

fn a_hook_that_changes_what_the_store_owns_fails_and_stores_nothing(open: Open) {
    let setup = open();
    let claim = setup.some_claim();
    type Edit = Box<dyn Fn(&mut QueueItem<Ticket>) + Send + Sync>;
    let edits: Vec<(&str, Edit)> = vec![
        ("id", Box::new(|after| after.id = ItemId::new())),
        ("revision", Box::new(|after| after.revision += 1)),
        (
            "creation time",
            Box::new(|after| after.created_at -= Duration::days(1)),
        ),
        (
            "claim",
            Box::new(move |after| after.claim = Some(claim.clone())),
        ),
        ("claim", Box::new(|after| after.claim_generation += 1)),
    ];
    for (field, edit) in edits {
        let item = setup.parked(1);
        setup.host.forget();
        setup.host.set_hook(move |_, _, after| {
            after.payload.edited = 1;
            edit(after);
            Ok(())
        });
        let (ops, watched) = setup.watched();

        let failed = failure(ops.retry(&id(&item), None, now()));
        assert!(
            failed.contains(&format!("changed its {field}")),
            "{field}: {failed}"
        );
        assert_eq!(setup.host.calls().len(), 1, "{field}");
        assert_eq!(watched.updates(), 0, "{field}");
        assert_eq!(setup.get(&item), item, "{field}");
    }
}

// ---------------------------------------------------------------------------------------
// What the host is told

fn may_and_change_see_what_the_mark_asks(open: Open) {
    let setup = open();
    let item = setup.parked(1);

    setup
        .ops()
        .mark_being_fixed(&id(&item), &mark(), Some("ann".into()), now())
        .expect("mark");

    let asked = ItemAction::MarkBeingFixed {
        by: Some("ann".into()),
        note: "bumping the lock file".into(),
        until: until(),
    };
    assert_eq!(setup.host.asked(), vec![asked.clone()]);
    let calls = setup.host.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].action, asked);
    // `after` is runkon's change, before the host's.
    assert!(calls[0]
        .after
        .park
        .as_ref()
        .is_some_and(|park| park.being_fixed.is_some()));
    assert!(calls[0]
        .before
        .park
        .as_ref()
        .is_some_and(|park| park.being_fixed.is_none()));
}

fn the_other_operations_do_not_call_the_hook(open: Open) {
    let setup = open();
    setup.host.set_hook(count_edits);
    let ops = setup.ops();

    let added = ops
        .add(vec![AddTicket { number: 1 }], Placement::Last, now())
        .expect("add");
    let first = added.items[0].item.id.to_string();
    let second = setup.ticket(2);
    ops.move_items(&[id(&second)], Placement::First, now())
        .expect("move");
    ops.set_base_conflict(&first, vec!["Cargo.lock".into()], now())
        .expect("set_base_conflict");
    assert!(
        ops.clear_base_conflict(&first, now())
            .expect("clear")
            .cleared
    );
    ops.remove(&[first, id(&second)], now()).expect("remove");

    assert!(setup.host.calls().is_empty());
}
