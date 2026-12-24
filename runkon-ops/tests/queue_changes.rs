//! The queue's changes, on every store: lost races and their tries, `remove`'s rule about
//! runs that haven't ended, each refusal leaving the store as it was, the host's own
//! refusals, `runner_live`, and the host's own base-conflict and send-back calls.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, Utc};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::traits::persistence::{LeaseStore, NewRun, RunStore};
use runkon_ops::{
    ItemAction, ItemFilter, ItemText, MarkBeingFixed, NoAdd, OpError, OpsHost, PauseRequest,
    QueueChanges, QueueOps, Refusal, RefusalCode, RefusedId, SetAfter,
};
use runkon_pool::{InMemoryPoolStore, PoolSpec, PoolStore, SqlitePoolStore};
use runkon_queue::{
    AfterTarget, Claim, ClaimEnd, ClaimEnded, Claimant, Claimed, Fenced, InMemoryQueueStore,
    ItemId, ItemRevision, NewItem, ParkReason, Pause, PauseAllow, PhaseDef, PhaseName, PhaseState,
    PhaseStep, Phases, Placement, QueueError, QueueEvent, QueueItem, QueueStore, RememberedResult,
    RemoveOutcome, RetryOption, RunnerClaim, RunnerInfo, RunnerRecord, RunnerStore, RunnerStores,
    SendBackReason, SendBackStart, SqliteQueueStore, StoredItem, Wait,
};
use runkon_test_support::FakeClock;
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------------------
// The host

/// A ticket host's item.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Ticket {
    number: u32,
}

/// What a caller sends to add a ticket.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AddTicket {
    number: u32,
}

/// Adds a ticket once, by its number, but not ticket 0. Ticket 13's pull request is open, so
/// it may not be removed, and no ticket is closed by hand.
struct Tickets;

impl OpsHost<Ticket> for Tickets {
    type ItemDetail = u32;
    type AddRequest = AddTicket;

    fn item(&self, item: &QueueItem<Ticket>) -> ItemText<u32> {
        let number = item.payload.number;
        ItemText::new(format!("#{number}"), number)
    }

    fn new_item(&self, request: AddTicket) -> Result<NewItem<Ticket>, Refusal> {
        if request.number == 0 {
            return Err(Refusal::new(
                RefusalCode::NotAllowed,
                "there is no ticket 0",
            ));
        }
        let key = format!("ticket-{}", request.number);
        let ticket = Ticket {
            number: request.number,
        };
        Ok(NewItem::new(ticket, plan()).with_unique_key(key))
    }

    fn may(&self, item: &QueueItem<Ticket>, action: &ItemAction) -> Result<(), Refusal> {
        match action {
            ItemAction::Remove if item.payload.number == 13 => Err(Refusal::new(
                RefusalCode::NotAllowed,
                "its pull request is open",
            )),
            ItemAction::Retry {
                option: RetryOption::CloseAsDone,
            } => Err(Refusal::new(
                RefusalCode::NotAllowed,
                "tickets are closed in the tracker",
            )),
            _ => Ok(()),
        }
    }
}

/// Shows tickets and adds none: the default `new_item` and `may`.
struct Viewer;

impl OpsHost<Ticket> for Viewer {
    type ItemDetail = u32;
    type AddRequest = NoAdd;

    fn item(&self, item: &QueueItem<Ticket>) -> ItemText<u32> {
        ItemText::new("a ticket", item.payload.number)
    }
}

/// Shows tickets and refuses every person's action, so a call that works with it doesn't
/// ask the host.
struct RefusesAll;

impl OpsHost<Ticket> for RefusesAll {
    type ItemDetail = u32;
    type AddRequest = NoAdd;

    fn item(&self, item: &QueueItem<Ticket>) -> ItemText<u32> {
        ItemText::new("a ticket", item.payload.number)
    }

    fn may(&self, _item: &QueueItem<Ticket>, _action: &ItemAction) -> Result<(), Refusal> {
        Err(Refusal::new(RefusalCode::NotAllowed, "nobody may"))
    }
}

// ---------------------------------------------------------------------------------------
// The stores

struct Setup {
    queue: Arc<dyn QueueStore>,
    runner: Arc<dyn RunnerStore>,
    pools: Arc<dyn PoolStore>,
    runs: Arc<InMemoryWorkflowPersistence>,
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
        _dir: Some(dir),
    }
}

impl Setup {
    /// The stores, with `queue`, which is this setup's queue or a wrapper of it.
    fn stores_over(&self, queue: Arc<dyn QueueStore>) -> RunnerStores {
        RunnerStores {
            queue,
            runner: Arc::clone(&self.runner),
            pools: Arc::clone(&self.pools),
            runs: self.runs.clone(),
        }
    }

    /// The operations over `queue`, which is this setup's queue or a wrapper of it.
    fn ops_over(&self, queue: Arc<dyn QueueStore>) -> QueueOps<Ticket, Tickets> {
        QueueOps::new(self.stores_over(queue), phases(), Tickets)
    }

    fn ops(&self) -> QueueOps<Ticket, Tickets> {
        self.ops_over(Arc::clone(&self.queue))
    }

    /// The operations over a [`Racing`] wrapper of the queue, and the wrapper.
    fn racing(&self, race: Race) -> (QueueOps<Ticket, Tickets>, Arc<Racing>) {
        let racing = Arc::new(Racing {
            inner: Arc::clone(&self.queue),
            race: Mutex::new(race),
            writes: AtomicUsize::new(0),
            ends: AtomicUsize::new(0),
        });
        (self.ops_over(racing.clone()), racing)
    }

    /// A pending ticket, at the end of the queue.
    fn ticket(&self, number: u32) -> StoredItem {
        let new = NewItem::new(Ticket { number }, plan());
        self.queue
            .enqueue(new.encode().expect("encode"), now())
            .expect("enqueue")
    }

    fn get(&self, item: &StoredItem) -> Option<StoredItem> {
        self.queue.get(&item.id).expect("get")
    }

    /// Change `item` as stored, and store it.
    fn change(&self, item: &StoredItem, change: impl FnOnce(&mut StoredItem)) -> StoredItem {
        let mut stored = self.get(item).expect("stored");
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

    /// `item` held on `other` with `after`.
    fn hold_after(&self, item: &StoredItem, other: &StoredItem) -> StoredItem {
        let queue = Arc::clone(&self.queue);
        let lookup = move |id: &ItemId| -> Result<Option<AfterTarget>, QueueError> {
            Ok(queue.get(id)?.map(|it| AfterTarget::of(&it)))
        };
        self.change(item, |it| {
            it.set_after(other.id, lookup, now()).expect("set_after");
        })
    }

    /// `item` claimed by the runner at `at`, for an hour.
    fn claim(&self, item: &StoredItem, at: DateTime<Utc>) -> Claim {
        self.queue
            .claim(&item.id, &runner(), Duration::hours(1), at)
            .expect("claim")
            .into_granted()
            .expect("granted")
    }

    /// `item` running `run` in its first phase.
    fn running(&self, item: &StoredItem, run: &str) -> StoredItem {
        self.change(item, |it| {
            let mut phase = PhaseState::in_phase("run", PhaseStep::Running);
            if let PhaseState::InPhase { run_id, .. } = &mut phase {
                *run_id = Some(run.to_string());
            }
            it.phase = phase;
        })
    }

    /// A run started at `at`, running.
    fn run(&self, at: DateTime<Utc>) -> String {
        let new = NewRun {
            workflow_name: "ticket-to-pr".into(),
            parent_run_id: String::new(),
            dry_run: false,
            trigger: "queue".into(),
            definition_snapshot: None,
            parent_workflow_run_id: None,
        };
        let run = self.runs.create_run(new, at).expect("create_run");
        let _ = self
            .runs
            .update_run_status(&run.id, WorkflowRunStatus::Running, None, None, at)
            .expect("running");
        run.id
    }

    /// `run` ended with `status` at `at`.
    fn end_run(&self, run: &str, status: WorkflowRunStatus, at: DateTime<Utc>) {
        let _ = self
            .runs
            .update_run_status(run, status, None, None, at)
            .expect("end the run");
    }

    /// A live runner.
    fn live_runner(&self) -> runkon_queue::RunnerLease {
        match self
            .runner
            .acquire_runner(&RunnerInfo::new("host-1"), Duration::hours(1), now())
            .expect("acquire_runner")
        {
            RunnerClaim::Granted(lease) => lease,
            RunnerClaim::Held(_) => panic!("held"),
        }
    }

    /// The queue, the runner's record and the pause, to compare before and after.
    fn snapshot(&self) -> (Vec<StoredItem>, Option<RunnerRecord>, Option<Pause>) {
        (
            self.queue.list().expect("list"),
            self.runner.runner().expect("runner"),
            self.runner.pause().expect("pause"),
        )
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

fn runner() -> Claimant {
    Claimant::agent("runner")
}

fn id(item: &StoredItem) -> String {
    item.id.to_string()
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
    each_retrying_change_wins_after_one_writer_in_between,
    each_retrying_change_gives_up_after_five_lost_races,
    a_runner_that_claims_during_remove_keeps_the_item,
    a_run_whose_engine_died_has_not_ended,
    a_parked_item_whose_run_is_still_going_is_in_flight,
    an_item_being_started_is_in_flight,
    a_run_that_ended_unnoticed_is_removed,
    a_newer_claim_is_left_alone,
    a_claim_reopening_a_failed_run_is_in_flight,
    a_run_without_an_end_time_counts_as_going,
    remove_is_all_or_none,
    each_refusal_leaves_the_store_unchanged,
    the_hosts_refusal_comes_after_runkons_checks,
    every_change_says_whether_a_runner_is_live,
    add_finds_what_is_queued_already,
    add_places_the_block,
    a_host_that_adds_nothing_adds_nothing,
    the_changes_work_on_the_items,
    cancel_stop_withdraws_only_a_stop_not_delivered,
    pause_is_checked_and_resume_returns_it,
    the_json_changes_read_the_hosts_request,
    the_host_sets_and_clears_a_base_conflict,
    a_base_conflict_is_refused_on_a_done_or_parked_item,
    an_after_hold_can_name_a_phase,
    an_after_hold_on_a_phase_the_item_lacks_is_in_or_is_past_is_refused,
    an_after_hold_accepts_a_done_target_only_when_asked,
    the_host_sends_a_waiting_item_back_and_its_view_shows_the_records,
    a_send_back_is_refused_with_a_clear_error_and_changes_nothing,
);

// ---------------------------------------------------------------------------------------
// Lost races

/// What the other writer of a [`Racing`] store does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Race {
    /// Nothing.
    None,
    /// Writes the item before the operation's next write, once.
    Once,
    /// Writes the item before each of the operation's writes.
    Always,
    /// Claims the first item before the operation's next removal, once.
    ClaimOnRemove,
    /// Ends the claim before the operation does, and claims the item again, once.
    ReclaimOnEnd,
}

/// A queue store with another writer, which writes an item just before the operation does.
struct Racing {
    inner: Arc<dyn QueueStore>,
    race: Mutex<Race>,
    /// How many writes the operation tried: `update` and `remove_unchanged`.
    writes: AtomicUsize,
    /// How many claims the operation ended.
    ends: AtomicUsize,
}

impl Racing {
    fn writes(&self) -> usize {
        self.writes.load(Ordering::SeqCst)
    }

    fn ends(&self) -> usize {
        self.ends.load(Ordering::SeqCst)
    }

    /// The race to run now, which a one-off race runs only once.
    fn take(&self) -> Race {
        let mut race = self.race.lock().unwrap();
        let now = *race;
        if !matches!(now, Race::Always) {
            *race = Race::None;
        }
        now
    }

    /// Another writer writes `id` as it is, so its revision moves on.
    fn bump(&self, id: &ItemId, now: DateTime<Utc>) {
        let stored = self.inner.get(id).unwrap().expect("stored");
        assert!(self.inner.update(&stored, now).unwrap().is_applied());
    }
}

impl QueueStore for Racing {
    fn enqueue(
        &self,
        item: NewItem<serde_json::Value>,
        now: DateTime<Utc>,
    ) -> Result<StoredItem, QueueError> {
        self.inner.enqueue(item, now)
    }

    fn enqueue_at(
        &self,
        items: Vec<NewItem<serde_json::Value>>,
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        self.inner.enqueue_at(items, place, now)
    }

    fn reposition(
        &self,
        items: &[ItemId],
        place: Placement,
        now: DateTime<Utc>,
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
        now: DateTime<Utc>,
    ) -> Result<Fenced<StoredItem>, QueueError> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        if matches!(self.take(), Race::Once | Race::Always) {
            self.bump(&item.id, now);
        }
        self.inner.update(item, now)
    }

    fn remove(&self, id: &ItemId) -> Result<bool, QueueError> {
        self.inner.remove(id)
    }

    fn remove_unchanged(
        &self,
        items: &[ItemRevision],
        now: DateTime<Utc>,
    ) -> Result<RemoveOutcome, QueueError> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        match self.take() {
            Race::Once | Race::Always => self.bump(&items[0].id, now),
            Race::ClaimOnRemove => {
                let claimed = self
                    .inner
                    .claim(&items[0].id, &runner(), Duration::hours(1), now);
                assert!(claimed.unwrap().granted().is_some());
            }
            Race::None | Race::ReclaimOnEnd => {}
        }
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
        self.ends.fetch_add(1, Ordering::SeqCst);
        if self.take() == Race::ReclaimOnEnd {
            // The runner noticed first, and claimed the item again to open its run anew.
            assert!(self
                .inner
                .end_claim(claim, ClaimEnd::Succeeded, now)?
                .is_applied());
            let again = self
                .inner
                .claim(&claim.item, &runner(), Duration::hours(1), now)?;
            assert!(again.granted().is_some());
        }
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

/// A change that tries again, with what it needs in the store.
struct RetryingCase {
    name: &'static str,
    /// The item to change, made in the store.
    prepare: fn(&Setup) -> StoredItem,
    /// The change, by item id.
    change: fn(&QueueOps<Ticket, Tickets>, &str) -> Result<(), OpError>,
}

fn retrying_cases() -> Vec<RetryingCase> {
    vec![
        RetryingCase {
            name: "retry",
            prepare: |setup| setup.parked(1),
            change: |ops, item| ops.retry(item, None, now()).map(drop),
        },
        RetryingCase {
            name: "set_after",
            prepare: |setup| {
                let other = setup.ticket(2);
                let item = setup.ticket(1);
                assert_ne!(item.id, other.id);
                item
            },
            change: |ops, item| {
                // The other item is the first in the queue.
                let other = ops.list(ItemFilter::Open, now())?.items[0].id.to_string();
                ops.set_after(item, &SetAfter::on(&other), now()).map(drop)
            },
        },
        RetryingCase {
            name: "release_after",
            prepare: |setup| {
                let other = setup.ticket(2);
                let item = setup.ticket(1);
                setup.hold_after(&item, &other)
            },
            change: |ops, item| ops.release_after(item, now()).map(drop),
        },
        RetryingCase {
            name: "mark_being_fixed",
            prepare: |setup| setup.parked(1),
            change: |ops, item| {
                let request = MarkBeingFixed {
                    note: "on it".into(),
                    until: now() + Duration::hours(1),
                };
                ops.mark_being_fixed(item, &request, Some("ann".into()), now())
                    .map(drop)
            },
        },
        RetryingCase {
            name: "clear_being_fixed",
            prepare: |setup| {
                let item = setup.parked(1);
                setup.change(&item, |it| {
                    let until = now() + Duration::hours(1);
                    it.mark_being_fixed("on it", None, until, now())
                        .expect("mark");
                })
            },
            change: |ops, item| ops.clear_being_fixed(item, now()).map(drop),
        },
        RetryingCase {
            name: "remove",
            prepare: |setup| setup.ticket(1),
            change: |ops, item| ops.remove(&[item], now()).map(drop),
        },
    ]
}

fn each_retrying_change_wins_after_one_writer_in_between(open: Open) {
    for case in retrying_cases() {
        let setup = open();
        let item = (case.prepare)(&setup);
        let (ops, racing) = setup.racing(Race::Once);
        let result = (case.change)(&ops, &id(&item));
        assert!(result.is_ok(), "{}: {result:?}", case.name);
        assert_eq!(racing.writes(), 2, "{}: the second try wins", case.name);
    }
}

fn each_retrying_change_gives_up_after_five_lost_races(open: Open) {
    for case in retrying_cases() {
        let setup = open();
        let item = (case.prepare)(&setup);
        let (ops, racing) = setup.racing(Race::Always);
        let refused = refusal((case.change)(&ops, &id(&item)));
        assert_eq!(refused.code, RefusalCode::ChangedMeanwhile, "{}", case.name);
        assert_eq!(refused.ids, [item_id(&id(&item))], "{}", case.name);
        assert_eq!(racing.writes(), 5, "{}: exactly five tries", case.name);

        // Only the other writer's writes are stored: the item is as it was.
        let mut stored = setup.get(&item).expect("still stored");
        assert_eq!(stored.revision, item.revision + 5, "{}", case.name);
        stored.revision = item.revision;
        stored.updated_at = item.updated_at;
        assert_eq!(stored, item, "{}", case.name);
    }
}

fn item_id(id: &str) -> RefusedId {
    serde_json::from_value(serde_json::json!({ "kind": "item", "id": id })).unwrap()
}

fn run_id(id: &str) -> RefusedId {
    serde_json::from_value(serde_json::json!({ "kind": "run", "id": id })).unwrap()
}

// ---------------------------------------------------------------------------------------
// Removing, and runs that haven't ended

fn a_runner_that_claims_during_remove_keeps_the_item(open: Open) {
    let setup = open();
    let item = setup.ticket(1);
    let (ops, _) = setup.racing(Race::ClaimOnRemove);
    let refused = refusal(ops.remove(&[id(&item)], now()));
    assert_eq!(refused.code, RefusalCode::ItemInFlight);
    assert_eq!(refused.ids, [item_id(&id(&item))]);
    let stored = setup.get(&item).expect("still stored");
    assert_eq!(stored.claim.expect("claimed").claimant, runner());
}

fn a_run_whose_engine_died_has_not_ended(open: Open) {
    let setup = open();
    let started = now() - Duration::hours(2);
    let run = setup.run(started);
    // Its engine took a lease of a minute, two hours ago, and died.
    let token = setup.runs.acquire_lease(&run, "engine-1", 60, started);
    assert!(token.expect("acquire_lease").is_some());
    let item = setup.ticket(1);
    let item = setup.running(&item, &run);

    // With no claim, the runner resumes the run at its next poll.
    let refused = refusal(setup.ops().remove(&[id(&item)], now()));
    assert_eq!(refused.code, RefusalCode::ItemInFlight);
    assert_eq!(refused.ids, [item_id(&id(&item)), run_id(&run)]);

    // And with the runner's claim, it is resuming it.
    setup.claim(&item, now() - Duration::minutes(5));
    let refused = refusal(setup.ops().remove(&[id(&item)], now()));
    assert_eq!(refused.code, RefusalCode::ItemInFlight);
    assert_eq!(refused.ids, [item_id(&id(&item)), run_id(&run)]);
    assert!(setup.get(&item).is_some());
}

fn a_parked_item_whose_run_is_still_going_is_in_flight(open: Open) {
    let setup = open();
    let run = setup.run(now() - Duration::hours(1));
    let item = setup.ticket(1);
    let item = setup.change(&item, |it| {
        let reason = ParkReason::Failed {
            phase: None,
            run_id: Some(run.clone()),
            error: "the check failed".into(),
        };
        it.park(reason, now()).expect("park");
    });
    let refused = refusal(setup.ops().remove(&[id(&item)], now()));
    assert_eq!(refused.code, RefusalCode::ItemInFlight);
    assert_eq!(refused.ids, [item_id(&id(&item)), run_id(&run)]);

    // Once the run is over, it can go.
    setup.end_run(&run, WorkflowRunStatus::Failed, now());
    let removed = setup.ops().remove(&[id(&item)], now()).expect("remove");
    assert_eq!(removed.items[0].id, item.id);
    assert!(setup.get(&item).is_none());
}

fn an_item_being_started_is_in_flight(open: Open) {
    let setup = open();
    // Claimed, with no run yet.
    let item = setup.ticket(1);
    setup.claim(&item, now());
    let refused = refusal(setup.ops().remove(&[id(&item)], now()));
    assert_eq!(refused.code, RefusalCode::ItemInFlight);
    assert_eq!(refused.ids, [item_id(&id(&item))]);

    // Claimed to resume a run that ended.
    let run = setup.run(now() - Duration::hours(2));
    setup.end_run(&run, WorkflowRunStatus::Failed, now() - Duration::hours(1));
    let other = setup.ticket(2);
    let other = setup.change(&other, |it| {
        let reason = ParkReason::Failed {
            phase: Some("run".into()),
            run_id: Some(run.clone()),
            error: "boom".into(),
        };
        it.phase = PhaseState::in_phase("run", PhaseStep::Running);
        if let PhaseState::InPhase { run_id, .. } = &mut it.phase {
            *run_id = Some(run.clone());
        }
        it.park(reason, now()).expect("park");
        let resume = RetryOption::ResumeFrom {
            run_id: run.clone(),
            step: None,
        };
        it.retry(resume, now()).expect("retry");
    });
    setup.claim(&other, now());
    let refused = refusal(setup.ops().remove(&[id(&other)], now()));
    assert_eq!(refused.code, RefusalCode::ItemInFlight);
    assert!(setup.get(&other).is_some());
}

fn a_run_that_ended_unnoticed_is_removed(open: Open) {
    let setup = open();
    let claimed_at = now() - Duration::minutes(30);
    let run = setup.run(claimed_at);
    let item = setup.ticket(1);
    setup.claim(&item, claimed_at);
    let item = setup.running(&item, &run);
    // It ended after the claim was granted, and the runner hasn't seen it yet.
    setup.end_run(
        &run,
        WorkflowRunStatus::Completed,
        now() - Duration::minutes(5),
    );

    let (ops, racing) = setup.racing(Race::None);
    let removed = ops.remove(&[id(&item)], now()).expect("remove");
    assert_eq!(removed.items.len(), 1);
    assert_eq!(removed.items[0].wait, None);
    assert_eq!(racing.ends(), 1, "the claim it read was ended");
    assert!(setup.get(&item).is_none());
}

fn a_newer_claim_is_left_alone(open: Open) {
    let setup = open();
    let claimed_at = now() - Duration::minutes(30);
    let run = setup.run(claimed_at);
    let item = setup.ticket(1);
    let first = setup.claim(&item, claimed_at);
    let item = setup.running(&item, &run);
    setup.end_run(
        &run,
        WorkflowRunStatus::Completed,
        now() - Duration::minutes(5),
    );

    // The runner ends that claim first, and claims the item again to open the run anew.
    let (ops, racing) = setup.racing(Race::ReclaimOnEnd);
    let refused = refusal(ops.remove(&[id(&item)], now()));
    assert_eq!(refused.code, RefusalCode::ItemInFlight);
    assert_eq!(racing.ends(), 1);
    let stored = setup.get(&item).expect("still stored");
    let claim = stored.claim.expect("the newer claim");
    assert_ne!(claim.token, first.token);
    assert_eq!(claim.since, now());
}

fn a_claim_reopening_a_failed_run_is_in_flight(open: Open) {
    let setup = open();
    let run = setup.run(now() - Duration::hours(1));
    setup.end_run(
        &run,
        WorkflowRunStatus::Failed,
        now() - Duration::minutes(30),
    );
    let item = setup.ticket(1);
    let item = setup.running(&item, &run);
    // Granted after the run ended: the runner is opening it again.
    setup.claim(&item, now() - Duration::minutes(10));

    let (ops, racing) = setup.racing(Race::None);
    let refused = refusal(ops.remove(&[id(&item)], now()));
    assert_eq!(refused.code, RefusalCode::ItemInFlight);
    assert_eq!(refused.ids, [item_id(&id(&item)), run_id(&run)]);
    assert_eq!(racing.ends(), 0);
    assert!(setup.get(&item).expect("stored").claim.is_some());
}

fn a_run_without_an_end_time_counts_as_going(open: Open) {
    let setup = open();
    // The item names a run the store doesn't have.
    let item = setup.ticket(1);
    let item = setup.running(&item, "01JA0000000000000000000099");
    setup.claim(&item, now());
    let refused = refusal(setup.ops().remove(&[id(&item)], now()));
    assert_eq!(refused.code, RefusalCode::ItemInFlight);
    assert!(setup.get(&item).is_some());
}

fn remove_is_all_or_none(open: Open) {
    let setup = open();
    let free = setup.ticket(1);
    let busy = setup.ticket(2);
    setup.claim(&busy, now());
    let before = setup.snapshot();
    let refused = refusal(setup.ops().remove(&[id(&free), id(&busy)], now()));
    assert_eq!(refused.code, RefusalCode::ItemInFlight);
    assert_eq!(refused.ids, [item_id(&id(&busy))]);
    assert_eq!(setup.snapshot(), before);

    // Several that can go, one of them given twice, go together.
    let other = setup.ticket(3);
    let removed = setup
        .ops()
        .remove(&[id(&free), id(&other), id(&free)], now())
        .expect("remove");
    let ids: Vec<ItemId> = removed.items.iter().map(|item| item.id).collect();
    assert_eq!(ids, [free.id, other.id]);
    assert!(setup.get(&free).is_none() && setup.get(&other).is_none());
}

// ---------------------------------------------------------------------------------------
// Refusals

fn each_refusal_leaves_the_store_unchanged(open: Open) {
    let setup = open();
    let open_item = setup.ticket(1);
    let parked = setup.parked(2);
    let done = setup.ticket(3);
    setup.change(&done, |it| {
        it.close_as_done(now()).expect("close");
    });
    let pull_request_open = setup.ticket(13);
    let lease = setup.live_runner();
    assert!(setup.runner.request_stop(now()).expect("request_stop"));
    let beat = setup
        .runner
        .heartbeat(&lease, Duration::hours(1), &[], &[], now());
    assert!(beat.expect("heartbeat").is_applied());
    let pause = PauseRequest {
        reason: "release".into(),
        until: None,
        allow: PauseAllow::Nothing,
    };
    setup.ops().pause(&pause, now()).expect("pause");
    let before = setup.snapshot();

    let ops = setup.ops();
    let (o, p, d) = (id(&open_item), id(&parked), id(&done));
    let missing = ItemId::new().to_string();
    let past = now() - Duration::minutes(1);
    let mark = |until| MarkBeingFixed {
        note: "on it".into(),
        until,
    };
    let run_again = Some(RetryOption::RunPhaseAgain);
    let with_option = |other: &str, option: Option<RetryOption>| SetAfter {
        option,
        ..SetAfter::on(other)
    };
    let ticket = |number| AddTicket { number };
    let anchored = Placement::Before(ItemId::new());
    let cases: Vec<(&str, RefusalCode, Result<(), OpError>)> = vec![
        (
            "retry an item not parked",
            RefusalCode::ItemNotParked,
            ops.retry(&o, None, now()).map(drop),
        ),
        (
            "retry a done item",
            RefusalCode::ItemNotParked,
            ops.retry(&d, None, now()).map(drop),
        ),
        (
            "retry with an option not offered",
            RefusalCode::OptionNotOffered,
            ops.retry(&p, run_again.clone(), now()).map(drop),
        ),
        (
            "retry an item not there",
            RefusalCode::ItemNotFound,
            ops.retry(&missing, None, now()).map(drop),
        ),
        (
            "retry a bad id",
            RefusalCode::InvalidItemId,
            ops.retry("nope", None, now()).map(drop),
        ),
        (
            "retry with an option the host refuses",
            RefusalCode::NotAllowed,
            ops.retry(&p, Some(RetryOption::CloseAsDone), now())
                .map(drop),
        ),
        (
            "wait for itself",
            RefusalCode::InvalidAfter,
            ops.set_after(&o, &SetAfter::on(&o), now()).map(drop),
        ),
        (
            "wait for a done item",
            RefusalCode::InvalidAfter,
            ops.set_after(&o, &SetAfter::on(&d), now()).map(drop),
        ),
        (
            "wait for an item not there",
            RefusalCode::InvalidAfter,
            ops.set_after(&o, &SetAfter::on(&missing), now()).map(drop),
        ),
        (
            "a done item waits",
            RefusalCode::ItemDone,
            ops.set_after(&d, &SetAfter::on(&o), now()).map(drop),
        ),
        (
            "an option for an item not parked",
            RefusalCode::ItemNotParked,
            ops.set_after(&o, &with_option(&p, run_again.clone()), now())
                .map(drop),
        ),
        (
            "an option not offered, with a hold",
            RefusalCode::OptionNotOffered,
            ops.set_after(&p, &with_option(&o, run_again.clone()), now())
                .map(drop),
        ),
        (
            "release a parked item",
            RefusalCode::ItemParked,
            ops.release_after(&p, now()).map(drop),
        ),
        (
            "release a done item",
            RefusalCode::ItemDone,
            ops.release_after(&d, now()).map(drop),
        ),
        (
            "release an item with no hold",
            RefusalCode::NoAfterHold,
            ops.release_after(&o, now()).map(drop),
        ),
        (
            "mark an item not parked",
            RefusalCode::ItemNotParked,
            ops.mark_being_fixed(&o, &mark(now() + Duration::hours(1)), None, now())
                .map(drop),
        ),
        (
            "mark until a time gone",
            RefusalCode::InvalidUntil,
            ops.mark_being_fixed(&p, &mark(past), None, now()).map(drop),
        ),
        (
            "clear an item not parked",
            RefusalCode::ItemNotParked,
            ops.clear_being_fixed(&o, now()).map(drop),
        ),
        (
            "move next to an item not there",
            RefusalCode::AnchorNotFound,
            ops.move_items(&[&o], anchored.clone(), now()).map(drop),
        ),
        (
            "move nothing",
            RefusalCode::InvalidPlacement,
            ops.move_items::<&str>(&[], Placement::First, now())
                .map(drop),
        ),
        (
            "move an item next to itself",
            RefusalCode::InvalidPlacement,
            ops.move_items(&[&o], Placement::After(open_item.id), now())
                .map(drop),
        ),
        (
            "move an item not there",
            RefusalCode::ItemNotFound,
            ops.move_items(&[&o, &missing], Placement::First, now())
                .map(drop),
        ),
        (
            "move a bad id",
            RefusalCode::InvalidItemId,
            ops.move_items(&["nope"], Placement::First, now()).map(drop),
        ),
        (
            "add next to an item not there",
            RefusalCode::AnchorNotFound,
            ops.add(vec![ticket(7)], anchored, now()).map(drop),
        ),
        (
            "add with one request the host refuses",
            RefusalCode::NotAllowed,
            ops.add(vec![ticket(7), ticket(0)], Placement::Last, now())
                .map(drop),
        ),
        (
            "remove an item whose pull request is open",
            RefusalCode::NotAllowed,
            ops.remove(&[&o, &id(&pull_request_open)], now()).map(drop),
        ),
        (
            "remove an item not there",
            RefusalCode::ItemNotFound,
            ops.remove(&[&o, &missing], now()).map(drop),
        ),
        (
            "pause with no reason",
            RefusalCode::InvalidPause,
            ops.pause(
                &PauseRequest {
                    reason: " ".into(),
                    until: None,
                    allow: PauseAllow::Nothing,
                },
                now(),
            )
            .map(drop),
        ),
        (
            "pause until a time gone",
            RefusalCode::InvalidPause,
            ops.pause(
                &PauseRequest {
                    reason: "release".into(),
                    until: Some(past),
                    allow: PauseAllow::Nothing,
                },
                now(),
            )
            .map(drop),
        ),
        (
            "withdraw a stop delivered",
            RefusalCode::StopAlreadyDelivered,
            ops.cancel_stop(now()).map(drop),
        ),
    ];
    for (what, code, result) in cases {
        let refused = refusal(result);
        assert_eq!(refused.code, code, "{what}: {}", refused.message);
    }
    // Every one was refused against the store as it was set up, and left it so.
    let after = setup.snapshot();
    assert_eq!(after, before);
    assert_eq!(after.0.len(), 4, "nothing added or removed");
    assert!(after.1.expect("a runner").stop_requested);
    assert_eq!(after.2.expect("the pause").reason, "release");
}

fn the_hosts_refusal_comes_after_runkons_checks(open: Open) {
    let setup = open();
    let item = setup.ticket(13);
    // The host would refuse removing it, but runkon refuses first: it is being started.
    setup.claim(&item, now());
    let refused = refusal(setup.ops().remove(&[id(&item)], now()));
    assert_eq!(refused.code, RefusalCode::ItemInFlight);

    // And the host's yes doesn't lift runkon's no.
    let other = setup.ticket(1);
    let refused = refusal(setup.ops().retry(&id(&other), None, now()));
    assert_eq!(refused.code, RefusalCode::ItemNotParked);
}

// ---------------------------------------------------------------------------------------
// The runner

/// Every change on a fresh queue, each reporting whether a runner is live.
fn runner_live_of_each(setup: &Setup) -> Vec<(&'static str, bool)> {
    let ops = setup.ops();
    let parked = setup.parked(1);
    let other = setup.ticket(2);
    let p = id(&parked);
    let o = id(&other);
    let until = now() + Duration::hours(1);
    let mark = MarkBeingFixed {
        note: "on it".into(),
        until,
    };
    let pause = PauseRequest {
        reason: "release".into(),
        until: None,
        allow: PauseAllow::Nothing,
    };
    let added = ops
        .add(vec![AddTicket { number: 9 }], Placement::Last, now())
        .expect("add");
    let added_id = added.items[0].item.id.to_string();
    let mut live = vec![
        ("add", added.runner_live),
        (
            "move_items",
            ops.move_items(&[&o], Placement::First, now())
                .expect("move")
                .runner_live,
        ),
        (
            "mark_being_fixed",
            ops.mark_being_fixed(&p, &mark, None, now())
                .expect("mark")
                .runner_live,
        ),
        (
            "clear_being_fixed",
            ops.clear_being_fixed(&p, now()).expect("clear").runner_live,
        ),
        (
            "set_after",
            ops.set_after(&p, &SetAfter::on(&o), now())
                .expect("set_after")
                .runner_live,
        ),
    ];
    // The hold on the other item replaced the park: release it, then retry nothing.
    live.push((
        "release_after",
        ops.release_after(&p, now())
            .expect("release_after")
            .runner_live,
    ));
    let again = setup.parked(3);
    live.push((
        "retry",
        ops.retry(&id(&again), None, now())
            .expect("retry")
            .runner_live,
    ));
    live.extend([
        (
            "remove",
            ops.remove(&[&added_id], now()).expect("remove").runner_live,
        ),
        (
            "pause",
            ops.pause(&pause, now()).expect("pause").runner_live,
        ),
        ("resume", ops.resume(now()).expect("resume").runner_live),
        (
            "drop_holds",
            ops.drop_holds(now()).expect("drop_holds").runner_live,
        ),
        (
            "stop_runner",
            ops.stop_runner(now()).expect("stop").runner_live,
        ),
        (
            "cancel_stop",
            ops.cancel_stop(now()).expect("cancel_stop").runner_live,
        ),
    ]);
    live
}

fn every_change_says_whether_a_runner_is_live(open: Open) {
    // No runner ever started.
    let setup = open();
    for (name, live) in runner_live_of_each(&setup) {
        assert!(!live, "{name}, with no runner");
    }

    // A runner that stopped.
    let setup = open();
    let lease = setup.live_runner();
    let released = setup.runner.release_runner(&lease, now());
    assert!(released.expect("release_runner").is_applied());
    for (name, live) in runner_live_of_each(&setup) {
        assert!(!live, "{name}, with a runner that stopped");
    }

    // A live one.
    let setup = open();
    setup.live_runner();
    for (name, live) in runner_live_of_each(&setup) {
        assert!(live, "{name}, with a live runner");
    }
}

fn cancel_stop_withdraws_only_a_stop_not_delivered(open: Open) {
    let setup = open();
    let ops = setup.ops();
    let cancelled = ops.cancel_stop(now()).expect("cancel_stop");
    assert!(!cancelled.withdrawn && !cancelled.runner_live);

    let lease = setup.live_runner();
    assert!(ops.stop_runner(now()).expect("stop").runner_live);
    let cancelled = ops.cancel_stop(now()).expect("cancel_stop");
    assert!(cancelled.withdrawn && cancelled.runner_live);
    let cancelled = ops.cancel_stop(now()).expect("nothing to withdraw");
    assert!(!cancelled.withdrawn);

    // Once a heartbeat told the runner, it is stopping.
    ops.stop_runner(now()).expect("stop");
    let beat = setup
        .runner
        .heartbeat(&lease, Duration::hours(1), &[], &[], now());
    assert!(beat.expect("heartbeat").is_applied());
    let refused = refusal(ops.cancel_stop(now()));
    assert_eq!(refused.code, RefusalCode::StopAlreadyDelivered);
    assert!(setup.runner.runner().unwrap().unwrap().stop_requested);
}

fn pause_is_checked_and_resume_returns_it(open: Open) {
    let setup = open();
    let ops = setup.ops();
    assert_eq!(ops.resume(now()).expect("resume").cleared, None);
    let until = now() + Duration::hours(1);
    let request = PauseRequest {
        reason: "release".into(),
        until: Some(until),
        allow: PauseAllow::FinishPhases,
    };
    let paused = ops.pause(&request, now()).expect("pause");
    assert_eq!(paused.pause.reason, "release");
    assert_eq!(paused.pause.until, Some(until));
    assert_eq!(paused.pause.allow, PauseAllow::FinishPhases);
    assert_eq!(setup.runner.pause().unwrap(), Some(paused.pause.clone()));

    let resumed = ops.resume(now()).expect("resume");
    assert_eq!(resumed.cleared, Some(paused.pause));
    assert_eq!(setup.runner.pause().unwrap(), None);

    // A pause that ran out isn't one to clear.
    ops.pause(&request, now()).expect("pause");
    let resumed = ops.resume(until + Duration::minutes(1)).expect("resume");
    assert_eq!(resumed.cleared, None);
}

// ---------------------------------------------------------------------------------------
// Adding

fn add_finds_what_is_queued_already(open: Open) {
    let setup = open();
    let ops = setup.ops();
    let added = ops
        .add(
            vec![AddTicket { number: 7 }, AddTicket { number: 7 }],
            Placement::Last,
            now(),
        )
        .expect("add");
    assert!(!added.items[0].already_queued);
    assert!(added.items[1].already_queued);
    assert_eq!(added.items[0].item.id, added.items[1].item.id);
    assert_eq!(added.items[0].item.label, "#7");
    assert_eq!(added.items[0].item.detail, 7);

    let again = ops
        .add(vec![AddTicket { number: 7 }], Placement::Last, now())
        .expect("add");
    assert!(again.items[0].already_queued);
    assert_eq!(again.items[0].item.id, added.items[0].item.id);
    assert_eq!(setup.queue.list().unwrap().len(), 1);
}

fn add_places_the_block(open: Open) {
    let setup = open();
    let first = setup.ticket(1);
    let second = setup.ticket(2);
    let added = setup
        .ops()
        .add(
            vec![AddTicket { number: 8 }, AddTicket { number: 9 }],
            Placement::Before(second.id),
            now(),
        )
        .expect("add");
    let ids: Vec<ItemId> = setup.queue.list().unwrap().iter().map(|i| i.id).collect();
    let new: Vec<ItemId> = added.items.iter().map(|added| added.item.id).collect();
    assert_eq!(ids, [first.id, new[0], new[1], second.id]);
}

fn a_host_that_adds_nothing_adds_nothing(open: Open) {
    let setup = open();
    let stores = setup.stores_over(Arc::clone(&setup.queue));
    let ops = QueueOps::new(stores, phases(), Viewer);
    // There is no request to give it, typed or as JSON.
    for request in [serde_json::json!({ "number": 1 }), serde_json::json!(null)] {
        let refused = refusal(QueueChanges::add(
            &ops,
            vec![request],
            Placement::Last,
            now(),
        ));
        assert_eq!(refused.code, RefusalCode::InvalidRequest);
    }
    assert!(setup.queue.list().unwrap().is_empty());

    // The default `may` allows everything runkon allows.
    let item = setup.ticket(1);
    let removed = ops.remove(&[id(&item)], now()).expect("remove");
    assert_eq!(removed.items[0].label, "a ticket");
}

// ---------------------------------------------------------------------------------------
// What the changes do

fn the_changes_work_on_the_items(open: Open) {
    let setup = open();
    let ops = setup.ops();
    let parked = setup.parked(1);
    let other = setup.ticket(2);
    let (p, o) = (id(&parked), id(&other));

    // Marked by whoever the caller says, and cleared.
    let mark = MarkBeingFixed {
        note: "on it".into(),
        until: now() + Duration::hours(1),
    };
    let marked = ops
        .mark_being_fixed(&p, &mark, Some("ann".into()), now())
        .expect("mark");
    let being_fixed = marked.item.park.as_ref().unwrap().being_fixed.clone();
    assert_eq!(being_fixed.unwrap().by.as_deref(), Some("ann"));
    let cleared = ops.clear_being_fixed(&p, now()).expect("clear");
    assert!(cleared.cleared);
    let cleared = ops.clear_being_fixed(&p, now()).expect("clear again");
    assert!(!cleared.cleared);

    // Retried with the recommended option: start over.
    let retried = ops.retry(&p, None, now()).expect("retry");
    assert_eq!(retried.item.park, None);
    assert_eq!(
        retried.item.next_phase.as_ref().map(PhaseName::as_str),
        Some("run")
    );

    // Held on the other item, then released.
    let held = ops
        .set_after(&p, &SetAfter::on(&o), now())
        .expect("set_after");
    assert_eq!(held.item.after.as_ref().unwrap().item, other.id);
    let released = ops.release_after(&p, now()).expect("release_after");
    assert_eq!(released.item.after, None);

    // A parked item held with an option is retried with it at the release.
    let again = setup.parked(3);
    let held = ops
        .set_after(
            &id(&again),
            &SetAfter::on(&o).with_option(RetryOption::StartOver),
            now(),
        )
        .expect("retry after");
    assert_eq!(held.item.park, None);
    let after = held.item.after.unwrap();
    assert_eq!(after.then, Some(RetryOption::StartOver));

    // Moved to the front.
    let moved = ops
        .move_items(&[&o], Placement::First, now())
        .expect("move");
    assert_eq!(moved.order[0], other.id);
}

fn invalid_after<T: std::fmt::Debug>(result: Result<T, OpError>) -> String {
    let refused = refusal(result);
    assert_eq!(
        refused.code,
        RefusalCode::InvalidAfter,
        "{}",
        refused.message
    );
    refused.message
}

fn an_after_hold_can_name_a_phase(open: Open) {
    let setup = open();
    let ops = setup.ops();
    let other = setup.ticket(1);
    let item = setup.ticket(2);
    let (o, i) = (id(&other), id(&item));

    let held = ops
        .set_after(&i, &SetAfter::on(&o).at_phase("finish"), now())
        .expect("set_after");
    let after = held.item.after.clone().expect("held");
    assert_eq!((after.item, after.phase), (other.id, Some("finish".into())));
    assert!(
        !matches!(held.item.wait, Some(Wait::After { .. })),
        "its run phase isn't held: {:?}",
        held.item.wait
    );

    // At the held phase, the view says what it waits for.
    setup.change(&item, |it| {
        it.phase = PhaseState::in_phase("finish", PhaseStep::Waiting);
    });
    let view = ops.get(&i, now()).expect("get");
    assert_eq!(
        view.wait,
        Some(Wait::After {
            item: other.id,
            phase: Some("finish".into())
        })
    );

    // A parked item given a phase is retried now, and keeps a plain hold on it.
    let parked = setup.parked(3);
    let held = ops
        .set_after(&id(&parked), &SetAfter::on(&o).at_phase("finish"), now())
        .expect("set_after");
    assert_eq!(held.item.park, None);
    assert!(
        matches!(
            &held.item.phase,
            PhaseState::InPhase { name, step: PhaseStep::Waiting, .. } if name.as_str() == "run"
        ),
        "started over now: {:?}",
        held.item.phase
    );
    let after = held.item.after.expect("held");
    assert_eq!((after.then, after.phase), (None, Some("finish".into())));
}

fn an_after_hold_on_a_phase_the_item_lacks_is_in_or_is_past_is_refused(open: Open) {
    let setup = open();
    let ops = setup.ops();
    let other = setup.ticket(1);
    let item = setup.ticket(2);
    let (o, i) = (id(&other), id(&item));
    let before = setup.snapshot();

    let message = invalid_after(ops.set_after(&i, &SetAfter::on(&o).at_phase("deploy"), now()));
    assert!(message.contains("has no phase deploy"), "{message}");
    assert_eq!(setup.snapshot(), before, "a refusal changes nothing");

    setup.running(&item, "run-1");
    let before_running = setup.snapshot();
    let message = invalid_after(ops.set_after(&i, &SetAfter::on(&o).at_phase("run"), now()));
    assert!(
        message.contains("already running in phase run"),
        "{message}"
    );
    assert_eq!(
        setup.snapshot(),
        before_running,
        "a refusal changes nothing"
    );

    setup.change(&item, |it| {
        it.phase = PhaseState::in_phase("finish", PhaseStep::Waiting);
    });
    let message = invalid_after(ops.set_after(&i, &SetAfter::on(&o).at_phase("run"), now()));
    assert!(message.contains("past phase run"), "{message}");
    assert_eq!(setup.get(&item).expect("stored").after, None);
}

fn an_after_hold_accepts_a_done_target_only_when_asked(open: Open) {
    let setup = open();
    let ops = setup.ops();
    let done = setup.ticket(1);
    let done = setup.change(&done, |it| {
        it.close_as_done(now()).expect("close");
    });
    let d = id(&done);
    let missing = ItemId::new().to_string();
    let item = setup.ticket(2);
    let parked = setup.parked(3);

    for target in [&item, &parked] {
        let t = id(target);
        let before = setup.snapshot();
        let message = invalid_after(ops.set_after(&t, &SetAfter::on(&d), now()));
        assert!(message.contains("already done"), "{message}");
        invalid_after(ops.set_after(&t, &SetAfter::on(&missing).accepting_done(), now()));
        assert_eq!(setup.snapshot(), before, "a refusal changes nothing");
    }

    // An item that isn't parked: held, and the view shows no wait for the done item.
    let held = ops
        .set_after(&id(&item), &SetAfter::on(&d).accepting_done(), now())
        .expect("set_after");
    assert_eq!(held.item.after.as_ref().map(|a| a.item), Some(done.id));
    assert!(
        !matches!(held.item.wait, Some(Wait::After { .. })),
        "a done target is released, not waited for: {:?}",
        held.item.wait
    );

    // A parked item: its park is cleared and its option waits for the release.
    let held = ops
        .set_after(&id(&parked), &SetAfter::on(&d).accepting_done(), now())
        .expect("set_after");
    assert_eq!(held.item.park, None);
    let after = held.item.after.expect("held");
    assert_eq!(
        (after.item, after.then),
        (done.id, Some(RetryOption::StartOver))
    );
}

fn the_json_changes_read_the_hosts_request(open: Open) {
    let setup = open();
    let ops: Arc<dyn QueueChanges> = Arc::new(setup.ops());
    let added = ops
        .add(
            vec![serde_json::json!({ "number": 4 })],
            Placement::Last,
            now(),
        )
        .expect("add");
    assert_eq!(added.items[0].item.detail, serde_json::json!(4));

    // One it can't read adds nothing, and names its place.
    let requests = vec![
        serde_json::json!({ "number": 5 }),
        serde_json::json!({ "title": "five" }),
    ];
    let refused = refusal(ops.add(requests, Placement::Last, now()));
    assert_eq!(refused.code, RefusalCode::InvalidRequest);
    assert!(refused.message.contains("item 1"), "{}", refused.message);
    assert_eq!(setup.queue.list().unwrap().len(), 1);

    let item = added.items[0].item.id.to_string();
    let removed = ops.remove(&[item], now()).expect("remove");
    assert_eq!(removed.items[0].detail, serde_json::json!(4));
}

// ---------------------------------------------------------------------------------------
// The host's base-conflict calls

/// The ids in queue order.
fn order(setup: &Setup) -> Vec<ItemId> {
    setup
        .queue
        .list()
        .expect("list")
        .iter()
        .map(|item| item.id)
        .collect()
}

fn the_host_sets_and_clears_a_base_conflict(open: Open) {
    let setup = open();
    setup.ticket(1);
    let item = setup.ticket(2);
    setup.ticket(3);
    let i = id(&item);
    // The host refuses every person's action, and isn't asked about its own calls.
    let ops = QueueOps::new(
        setup.stores_over(Arc::clone(&setup.queue)),
        phases(),
        RefusesAll,
    );
    let before = order(&setup);
    let files = vec!["src/cart.rs".to_string(), "Cargo.lock".to_string()];

    let set = ops
        .set_base_conflict(&i, files.clone(), now())
        .expect("set_base_conflict");
    let mark = set.item.base_conflict.clone().expect("the mark");
    assert_eq!(mark.files, files);
    assert_eq!(mark.since, now());
    assert_eq!(set.item.wait, Some(Wait::BaseConflict(mark.clone())));
    assert!(!set.runner_live);
    let stored = setup.get(&item).expect("stored");
    assert_eq!(stored.base_conflict, Some(mark.clone()));
    assert_eq!(stored.position, item.position, "it keeps its place");
    assert_eq!(stored.phase, item.phase);
    assert_eq!(stored.claim, None);
    assert_eq!(order(&setup), before, "and its turn");
    assert_eq!(ops.get(&i, now()).expect("get").base_conflict, Some(mark));

    // Set again: replaced whole.
    let later = now() + Duration::minutes(5);
    let again = ops
        .set_base_conflict(&i, vec!["README.md".into()], later)
        .expect("set again");
    let mark = again.item.base_conflict.expect("the mark");
    assert_eq!(mark.files, ["README.md"]);
    assert_eq!(mark.since, later);

    let cleared = ops.clear_base_conflict(&i, now()).expect("clear");
    assert!(cleared.cleared);
    assert_eq!(cleared.item.base_conflict, None);
    assert_eq!(cleared.item.wait, Some(Wait::RunnerStopped));
    assert_eq!(setup.get(&item).expect("stored").base_conflict, None);
    let unchanged = setup.get(&item).expect("stored");
    let cleared = ops.clear_base_conflict(&i, now()).expect("clear again");
    assert!(!cleared.cleared);
    assert_eq!(
        setup.get(&item),
        Some(unchanged),
        "with no mark, nothing is written"
    );
    assert_eq!(order(&setup), before);

    // A person's action on the same item is still the host's to refuse.
    let refused = refusal(ops.move_items(&[&i], Placement::First, now()));
    assert_eq!(refused.code, RefusalCode::NotAllowed);
}

fn a_base_conflict_is_refused_on_a_done_or_parked_item(open: Open) {
    let setup = open();
    let ops = setup.ops();
    let files = || vec!["src/cart.rs".to_string()];

    let refused = refusal(ops.set_base_conflict("not-an-id", files(), now()));
    assert_eq!(refused.code, RefusalCode::InvalidItemId);
    let missing = ItemId::new().to_string();
    let refused = refusal(ops.set_base_conflict(&missing, files(), now()));
    assert_eq!(refused.code, RefusalCode::ItemNotFound);
    let refused = refusal(ops.clear_base_conflict(&missing, now()));
    assert_eq!(refused.code, RefusalCode::ItemNotFound);

    let parked = setup.parked(1);
    let before = setup.snapshot();
    let refused = refusal(ops.set_base_conflict(&id(&parked), files(), now()));
    assert_eq!(refused.code, RefusalCode::ItemParked);
    assert_eq!(setup.snapshot(), before, "a refusal changes nothing");

    let done = setup.ticket(2);
    let done = setup.change(&done, |it| {
        it.close_as_done(now()).expect("close");
    });
    let before = setup.snapshot();
    let refused = refusal(ops.set_base_conflict(&id(&done), files(), now()));
    assert_eq!(refused.code, RefusalCode::ItemDone);
    assert_eq!(setup.snapshot(), before, "a refusal changes nothing");

    // A mark set before the host parked the item is cleared in any state.
    let marked = setup.ticket(3);
    ops.set_base_conflict(&id(&marked), files(), now())
        .expect("set_base_conflict");
    setup.change(&marked, |it| {
        it.park(
            ParkReason::Held {
                note: "merge failed: src/cart.rs".into(),
            },
            now(),
        )
        .expect("park");
    });
    let cleared = ops
        .clear_base_conflict(&id(&marked), now())
        .expect("clear on a parked item");
    assert!(cleared.cleared);
}

/// `item` waiting in `finish`, its last phase, with no run.
fn waiting_in_finish(setup: &Setup, item: &StoredItem) -> StoredItem {
    setup.change(item, |it| {
        it.phase = PhaseState::in_phase("finish", PhaseStep::Waiting);
    })
}

fn the_host_sends_a_waiting_item_back_and_its_view_shows_the_records(open: Open) {
    let setup = open();
    setup.ticket(1);
    let item = waiting_in_finish(&setup, &setup.ticket(2));
    setup.ticket(3);
    let i = id(&item);
    // The host refuses every person's action, and isn't asked about its own call.
    let ops = QueueOps::new(
        setup.stores_over(Arc::clone(&setup.queue)),
        phases(),
        RefusesAll,
    );
    let before = order(&setup);
    let run = PhaseName::new("run");

    let first = SendBackReason::new("base_moved", "the base moved")
        .with_details(serde_json::json!({ "files": ["src/cart.rs"] }));
    let sent = ops
        .send_back(&i, &run, first.clone(), now())
        .expect("send_back");
    assert_eq!(
        sent.item.phase,
        PhaseState::in_phase("run", PhaseStep::Waiting)
    );
    assert!(sent.item.park.is_none(), "never parked");
    assert_eq!(sent.item.send_backs.len(), 1);
    assert!(!sent.runner_live);
    match &sent.events[..] {
        [QueueEvent::ItemSentBack {
            item: event_item,
            from,
            to,
            record,
        }] => {
            assert_eq!(*event_item, item.id);
            assert_eq!(from.as_str(), "finish");
            assert_eq!(to, &run);
            assert_eq!(record, &sent.item.send_backs[0]);
        }
        other => panic!("expected one item_sent_back, got {other:?}"),
    }
    assert_eq!(order(&setup), before, "it keeps its turn");

    // Back in finish, then sent back again with a fresh start.
    waiting_in_finish(&setup, &item);
    let later = now() + Duration::minutes(5);
    let second =
        SendBackReason::new("checks_failed", "the checks failed").starting(SendBackStart::Fresh);
    ops.send_back(&i, &run, second.clone(), later)
        .expect("send_back again");

    let view = ops.get(&i, later).expect("get");
    let reasons: Vec<&SendBackReason> = view.send_backs.iter().map(|b| &b.reason).collect();
    assert_eq!(reasons, [&first, &second], "both records, oldest first");
    assert!(view
        .send_backs
        .iter()
        .all(|b| b.from.as_str() == "finish" && b.to == run && b.run_id.is_none()));
    assert_eq!(view.send_backs[0].at, now());
    assert_eq!(view.send_backs[1].at, later);
    let stored = setup.get(&item).expect("stored");
    assert_eq!(stored.send_backs, view.send_backs);
    assert_eq!(stored.position, item.position, "it keeps its place");
    assert_eq!(order(&setup), before);
    let listed = ops.list(ItemFilter::default(), later).expect("list");
    let in_list = listed
        .items
        .iter()
        .find(|v| v.id == item.id)
        .expect("listed");
    assert_eq!(in_list.send_backs, view.send_backs);

    // The JSON a client reads has them too.
    let json = serde_json::to_value(&view).expect("json");
    assert_eq!(json["send_backs"][0]["reason"]["kind"], "base_moved");
    assert_eq!(json["send_backs"][1]["reason"]["start"], "fresh");
}

fn a_send_back_is_refused_with_a_clear_error_and_changes_nothing(open: Open) {
    let setup = open();
    let ops = setup.ops();
    let run = PhaseName::new("run");
    let reason = || SendBackReason::new("base_moved", "the base moved");

    let refused = refusal(ops.send_back("not-an-id", &run, reason(), now()));
    assert_eq!(refused.code, RefusalCode::InvalidItemId);
    let missing = ItemId::new().to_string();
    let refused = refusal(ops.send_back(&missing, &run, reason(), now()));
    assert_eq!(refused.code, RefusalCode::ItemNotFound);

    let parked = setup.parked(1);
    let before = setup.snapshot();
    let refused = refusal(ops.send_back(&id(&parked), &run, reason(), now()));
    assert_eq!(refused.code, RefusalCode::ItemParked);
    assert_eq!(setup.snapshot(), before, "a refusal changes nothing");

    let done = setup.change(&setup.ticket(2), |it| {
        it.close_as_done(now()).expect("close");
    });
    let refused = refusal(ops.send_back(&id(&done), &run, reason(), now()));
    assert_eq!(refused.code, RefusalCode::ItemDone);

    let waiting = waiting_in_finish(&setup, &setup.ticket(3));
    let w = id(&waiting);
    let before = setup.snapshot();
    for (to, reason, why) in [
        (
            "run",
            SendBackReason::new("", "the base moved"),
            "a send-back needs a kind",
        ),
        (
            "run",
            SendBackReason::new("base_moved", "  "),
            "a send-back needs a text",
        ),
        (
            "check",
            reason(),
            "phase check is not one of the item's phases",
        ),
        (
            "finish",
            reason(),
            "phase finish is the phase it is in, not an earlier one",
        ),
    ] {
        let refused = refusal(ops.send_back(&w, &PhaseName::new(to), reason, now()));
        assert_eq!(refused.code, RefusalCode::InvalidSendBack);
        assert_eq!(
            refused.message,
            format!("item {w} can't be sent back: {why}")
        );
        assert_eq!(setup.snapshot(), before, "a refusal changes nothing");
    }

    // A later phase, from an item waiting in the first.
    let first = setup.change(&setup.ticket(4), |it| {
        it.phase = PhaseState::in_phase("run", PhaseStep::Waiting);
    });
    let refused = refusal(ops.send_back(&id(&first), &PhaseName::new("finish"), reason(), now()));
    assert_eq!(refused.code, RefusalCode::InvalidSendBack);
    assert!(
        refused.message.contains("comes after phase run"),
        "{}",
        refused.message
    );

    // An item the runner is starting, or that runs, isn't waiting with no claim.
    setup.claim(&waiting, now());
    let before = setup.snapshot();
    let refused = refusal(ops.send_back(&w, &run, reason(), now()));
    assert_eq!(refused.code, RefusalCode::InvalidSendBack);
    assert!(refused.message.contains("claimed"), "{}", refused.message);
    assert_eq!(setup.snapshot(), before);
    let running = setup.change(&setup.ticket(5), |it| {
        it.phase = PhaseState::in_phase("finish", PhaseStep::Running);
    });
    let refused = refusal(ops.send_back(&id(&running), &run, reason(), now()));
    assert_eq!(refused.code, RefusalCode::InvalidSendBack);
}
