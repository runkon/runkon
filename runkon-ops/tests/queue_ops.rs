//! The queue's reads: every kind of wait, gathered from the stores, with the same cases on
//! each store; the reads they make; and two hosts with their own data.

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_ops::{
    IdKind, ItemFilter, ItemText, ItemView, NoAdd, OpError, OpsHost, QueueOps, QueueReads, Refusal,
    RefusalCode,
};
use runkon_pool::{
    Fenced, Holder, InMemoryPoolStore, Place, PoolError, PoolKey, PoolSize, PoolSpec, PoolStatus,
    PoolStore, SqlitePoolStore,
};
use runkon_queue::{
    AfterTarget, BlockerStatus, Claim, ClaimEnd, ClaimEnded, Claimant, Claimed, GateDeath,
    InMemoryQueueStore, ItemId, ItemRef, ItemRevision, NewItem, ParkReason, Pause, PersonRequest,
    PhaseDef, PhaseName, PhaseState, Phases, Placement, PoolHold, QueueError, QueueStore,
    RememberedResult, RemoveOutcome, RunnerBeat, RunnerClaim, RunnerInfo, RunnerLease,
    RunnerRecord, RunnerStore, RunnerStores, SqliteQueueStore, StartHold, StoredItem, Wait,
};
use runkon_test_support::FakeClock;
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------------------
// Two hosts

/// A ticket host's item.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Ticket {
    repo: String,
    number: u32,
}

/// What the ticket host shows of an item.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
struct TicketDetail {
    repo: String,
    number: u32,
}

/// Knows which pull requests are merged.
struct Tickets {
    merged: Vec<String>,
}

impl OpsHost<Ticket> for Tickets {
    type ItemDetail = TicketDetail;
    type AddRequest = NoAdd;

    fn item(&self, item: &runkon_queue::QueueItem<Ticket>) -> ItemText<TicketDetail> {
        let Ticket { repo, number } = &item.payload;
        let detail = TicketDetail {
            repo: repo.clone(),
            number: *number,
        };
        ItemText::new(format!("{repo}#{number}"), detail)
            .with_link(format!("https://example.com/{repo}/issues/{number}"))
    }

    fn blocker(&self, _: &runkon_queue::QueueItem<Ticket>, blocker: &ItemRef) -> BlockerStatus {
        match blocker {
            ItemRef::External { kind, id } if kind == "pr" => {
                if self.merged.contains(id) {
                    BlockerStatus::Done
                } else {
                    BlockerStatus::Open {
                        label: format!("PR #{id}"),
                    }
                }
            }
            _ => BlockerStatus::Unknown,
        }
    }
}

/// A message host's item: another payload.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Message {
    subject: String,
}

/// What the message host shows: another detail.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct MessageDetail {
    words: usize,
}

/// With the default blocker, pool and run label.
struct Messages;

impl OpsHost<Message> for Messages {
    type ItemDetail = MessageDetail;
    type AddRequest = NoAdd;

    fn item(&self, item: &runkon_queue::QueueItem<Message>) -> ItemText<MessageDetail> {
        let subject = &item.payload.subject;
        let words = subject.split_whitespace().count();
        ItemText::new(subject.clone(), MessageDetail { words })
    }
}

// ---------------------------------------------------------------------------------------
// The stores

/// The stores a runner works on, with the database's directory if any.
struct Setup {
    queue: Arc<dyn QueueStore>,
    runner: Arc<dyn RunnerStore>,
    pools: Arc<dyn PoolStore>,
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
        _dir: Some(dir),
    }
}

impl Setup {
    fn stores(&self) -> RunnerStores {
        RunnerStores {
            queue: Arc::clone(&self.queue),
            runner: Arc::clone(&self.runner),
            pools: Arc::clone(&self.pools),
            runs: Arc::new(InMemoryWorkflowPersistence::new()),
        }
    }

    fn tickets(&self) -> QueueOps<Ticket, Tickets> {
        let host = Tickets {
            merged: vec!["13".to_string()],
        };
        QueueOps::new(self.stores(), phases(), host)
    }

    fn messages(&self) -> QueueOps<Message, Messages> {
        QueueOps::new(self.stores(), phases(), Messages)
    }

    /// A pending ticket, at the end of the queue.
    fn ticket(&self, number: u32) -> StoredItem {
        self.ticket_with(number, |new| new)
    }

    fn ticket_with(
        &self,
        number: u32,
        change: impl FnOnce(NewItem<Ticket>) -> NewItem<Ticket>,
    ) -> StoredItem {
        let payload = Ticket {
            repo: "shop".to_string(),
            number,
        };
        let new = change(NewItem::new(payload, plan()));
        self.queue
            .enqueue(new.encode().expect("encode"), now())
            .expect("enqueue")
    }

    /// Change `item` as stored, and store it.
    fn change(&self, item: &StoredItem, change: impl FnOnce(&mut StoredItem)) -> StoredItem {
        let mut stored = self.queue.get(&item.id).expect("get").expect("stored");
        change(&mut stored);
        match self.queue.update(&stored, now()).expect("update") {
            Fenced::Applied(stored) => stored,
            Fenced::Stale => panic!("stale"),
        }
    }

    /// Hold `item` on `other` with `after`.
    fn hold_after(&self, item: &StoredItem, other: &StoredItem) {
        let queue = Arc::clone(&self.queue);
        let lookup = move |id: &ItemId| -> Result<Option<AfterTarget>, QueueError> {
            Ok(queue.get(id)?.map(|it| AfterTarget::of(&it)))
        };
        self.change(item, |it| {
            it.set_after(other.id, lookup, now()).expect("set_after");
        });
    }

    /// A live runner, with these holds at its heartbeat.
    fn runner_with(&self, holds: &[PoolHold], start_holds: &[StartHold]) -> RunnerLease {
        let lease = match self
            .runner
            .acquire_runner(&RunnerInfo::new("host-1"), lease(), now())
            .expect("acquire_runner")
        {
            RunnerClaim::Granted(lease) => lease,
            RunnerClaim::Held(_) => panic!("held"),
        };
        let beat = self
            .runner
            .heartbeat(&lease, lease_time(), holds, start_holds, now())
            .expect("heartbeat");
        beat.applied().expect("applied").lease
    }

    fn live_runner(&self) -> RunnerLease {
        self.runner_with(&[], &[])
    }

    /// `holder` takes the place in `pool`.
    fn hold(&self, pool: &str, holder: Holder) -> Place {
        self.pools
            .acquire(&PoolKey::new(pool), &holder, 0, lease(), now())
            .expect("acquire")
            .expect("a free place")
    }

    /// `item` joins `pool`'s line for `phase`.
    fn join(&self, pool: &str, item: &StoredItem, phase: &str) {
        let holder = Holder::queue_item(item.id.to_string(), phase);
        self.pools
            .join(&PoolKey::new(pool), &holder, item.position, None, now())
            .expect("join");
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

fn lease() -> Duration {
    Duration::minutes(5)
}

fn lease_time() -> Duration {
    lease()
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
    a_parked_item_waits_for_a_person,
    an_item_at_a_gate_waits_for_a_person,
    a_parked_item_being_fixed_shows_the_mark,
    open_dependencies_are_blockers,
    an_after_hold_is_a_wait,
    a_pause_holds_an_item_about_to_start,
    the_hosts_hold_on_a_start_is_a_wait,
    an_item_in_a_pools_line_waits_for_a_place,
    a_usage_hold_on_the_items_pool_is_a_wait,
    with_no_runner_record_an_item_waits_for_the_runner,
    with_a_runner_that_is_not_live_an_item_waits_for_the_runner,
    a_running_item_waits_for_nothing,
    the_list_shows_done_items_only_when_asked,
    the_runner_and_the_pause_are_in_the_view,
    claims_are_shown_without_their_token,
    two_hosts_show_their_own_detail,
    get_reads_one_item,
    get_refuses_a_bad_or_unknown_id,
    reads_do_not_grow_with_the_items,
);

/// `item`'s wait, from `list` and from `get`, which must agree.
#[track_caller]
fn wait_of(ops: &QueueOps<Ticket, Tickets>, item: &StoredItem) -> Option<Wait> {
    let at = now();
    let listed = ops.list(ItemFilter::Open, at).expect("list");
    let row = listed
        .items
        .iter()
        .find(|row| row.id == item.id)
        .expect("listed");
    let got = ops.get(&item.id.to_string(), at).expect("get");
    assert_eq!(*row, got, "list and get differ");
    got.wait
}

// ---------------------------------------------------------------------------------------
// Each kind of wait

fn a_parked_item_waits_for_a_person(open: Open) {
    let setup = open();
    let item = setup.ticket(1);
    let reason = ParkReason::Held {
        note: "not yet".into(),
    };
    setup.change(&item, |it| {
        it.park(reason.clone(), now()).expect("park");
    });
    match wait_of(&setup.tickets(), &item) {
        Some(Wait::Person(PersonRequest::Parked {
            reason: got,
            options,
        })) => {
            assert_eq!(got, reason);
            assert!(!options.is_empty());
        }
        other => panic!("expected a parked wait, got {other:?}"),
    }
}

fn an_item_at_a_gate_waits_for_a_person(open: Open) {
    let setup = open();
    setup.live_runner();
    let item = setup.ticket(1);
    setup.change(&item, |it| {
        it.advance(now()).expect("advance");
        it.phase_started("r1", now()).expect("start");
        it.phase_gated(None, now()).expect("gate");
    });
    assert_eq!(
        wait_of(&setup.tickets(), &item),
        Some(Wait::Person(PersonRequest::Gate {
            phase: PhaseName::new("run"),
            gate: None,
        }))
    );
}

fn a_parked_item_being_fixed_shows_the_mark(open: Open) {
    let setup = open();
    let item = setup.ticket(1);
    let until = now() + Duration::hours(1);
    setup.change(&item, |it| {
        let reason = ParkReason::Held { note: "n".into() };
        it.park(reason, now()).expect("park");
        it.mark_being_fixed("on it", Some("ann".into()), until, now())
            .expect("mark");
    });
    match wait_of(&setup.tickets(), &item) {
        Some(Wait::BeingFixed(mark)) => assert_eq!(mark.until, until),
        other => panic!("expected a being-fixed wait, got {other:?}"),
    }
}

fn open_dependencies_are_blockers(open: Open) {
    let setup = open();
    setup.live_runner();
    let first = setup.ticket(1);
    let closed = setup.ticket(2);
    setup.change(&closed, |it| {
        it.close_as_done(now()).expect("close");
    });
    let item = setup.ticket_with(3, |new| {
        new.depending_on(vec![
            ItemRef::Item(first.id),
            ItemRef::Item(closed.id),
            ItemRef::Item(ItemId::new()),
            ItemRef::external("pr", "12"),
            ItemRef::external("pr", "13"),
            ItemRef::external("issue", "7"),
        ])
    });
    match wait_of(&setup.tickets(), &item) {
        Some(Wait::Blocker { blockers }) => {
            let shown: Vec<(ItemRef, String)> = blockers
                .into_iter()
                .map(|blocker| (blocker.item, blocker.label))
                .collect();
            // A done or unknown item blocks no more, nor a merged PR. What the host can't
            // tell about blocks, by its kind and id.
            assert_eq!(
                shown,
                [
                    (ItemRef::Item(first.id), "shop#1".to_string()),
                    (ItemRef::external("pr", "12"), "PR #12".to_string()),
                    (ItemRef::external("issue", "7"), "issue 7".to_string()),
                ]
            );
        }
        other => panic!("expected blockers, got {other:?}"),
    }
}

fn an_after_hold_is_a_wait(open: Open) {
    let setup = open();
    setup.live_runner();
    let other = setup.ticket(1);
    let item = setup.ticket(2);
    setup.hold_after(&item, &other);
    assert_eq!(
        wait_of(&setup.tickets(), &item),
        Some(Wait::After {
            item: other.id,
            phase: None
        })
    );

    // Once the other item is done, the hold holds no more, and the item waits for its place
    // like any other: the runner settles the hold at its next poll.
    setup.change(&other, |it| {
        it.close_as_done(now()).expect("close");
    });
    assert!(matches!(
        wait_of(&setup.tickets(), &item),
        Some(Wait::Slot { .. })
    ));
}

fn a_pause_holds_an_item_about_to_start(open: Open) {
    let setup = open();
    setup.live_runner();
    let item = setup.ticket(1);
    let pause = Pause::new("release", now()).until(now() + Duration::hours(1));
    setup
        .runner
        .set_paused(Some(pause), now())
        .expect("set_paused");
    assert_eq!(
        wait_of(&setup.tickets(), &item),
        Some(Wait::Paused {
            reason: "release".into(),
            since: now(),
        })
    );

    // With no runner, the pause still comes first.
    let unrun = open();
    let item = unrun.ticket(1);
    unrun
        .runner
        .set_paused(Some(Pause::new("release", now())), now())
        .expect("set_paused");
    assert!(matches!(
        wait_of(&unrun.tickets(), &item),
        Some(Wait::Paused { .. })
    ));
}

fn the_hosts_hold_on_a_start_is_a_wait(open: Open) {
    let setup = open();
    let item = setup.ticket(1);
    let other = setup.ticket(2);
    let holds = [
        StartHold {
            item: item.id,
            phase: PhaseName::new("run"),
            reason: "PR #7 is merging".into(),
        },
        // Another phase than the item's next: one poll old, so it doesn't count.
        StartHold {
            item: other.id,
            phase: PhaseName::new("finish"),
            reason: "stale".into(),
        },
    ];
    setup.runner_with(&[], &holds);
    let ops = setup.tickets();
    assert_eq!(
        wait_of(&ops, &item),
        Some(Wait::Host {
            reason: "PR #7 is merging".into()
        })
    );
    assert!(matches!(wait_of(&ops, &other), Some(Wait::Slot { .. })));
}

fn an_item_in_a_pools_line_waits_for_a_place(open: Open) {
    let setup = open();
    setup.live_runner();
    setup.hold("agent", Holder::run("r0", "build"));
    let first = setup.ticket(1);
    let second = setup.ticket(2);
    setup.join("agent", &first, "run");
    let ops = setup.tickets();
    assert_eq!(
        wait_of(&ops, &first),
        Some(Wait::Slot {
            pool: PoolKey::new("agent"),
            place_in_line: Some(1),
        })
    );
    // Not in the line yet: shown in the pool the host answers, by default the phase's.
    assert_eq!(
        wait_of(&ops, &second),
        Some(Wait::Slot {
            pool: PoolKey::new("agent"),
            place_in_line: None,
        })
    );
}

fn a_usage_hold_on_the_items_pool_is_a_wait(open: Open) {
    let setup = open();
    let item = setup.ticket(1);
    // The item has its place, so it waits in no line.
    setup.hold("agent", Holder::queue_item(item.id.to_string(), "run"));
    let until = now() + Duration::minutes(30);
    let holds = [
        PoolHold {
            pool: PoolKey::new("agent"),
            until: Some(until),
            reason: "usage at 92%".into(),
        },
        PoolHold {
            pool: PoolKey::new("merge"),
            until: None,
            reason: "another pool".into(),
        },
    ];
    setup.runner_with(&holds, &[]);
    match wait_of(&setup.tickets(), &item) {
        Some(Wait::UsageHold(hold)) => {
            assert_eq!(hold.until, Some(until));
            assert_eq!(hold.reason, "usage at 92%");
        }
        other => panic!("expected a usage hold, got {other:?}"),
    }
}

fn with_no_runner_record_an_item_waits_for_the_runner(open: Open) {
    let setup = open();
    let free = setup.ticket(1);
    let full = setup.ticket(2);
    // `agent` is full, and the second item is in its line for the phase it starts next.
    setup.hold("agent", Holder::run("r0", "build"));
    setup.join("agent", &full, "run");
    let ops = setup.tickets();
    let view = ops.list(ItemFilter::Open, now()).expect("list");
    assert_eq!(view.runner, None);
    for item in [&free, &full] {
        assert_eq!(wait_of(&ops, item), Some(Wait::RunnerStopped));
    }
}

fn with_a_runner_that_is_not_live_an_item_waits_for_the_runner(open: Open) {
    let setup = open();
    let item = setup.ticket(1);
    let lease = setup.runner_with(
        &[],
        &[StartHold {
            item: item.id,
            phase: PhaseName::new("run"),
            reason: "held".into(),
        }],
    );
    let ops = setup.tickets();

    // Its lease ran out: its hold on the start isn't shown any more.
    let later = now() + lease_time() + Duration::seconds(1);
    let view = ops.list(ItemFilter::Open, later).expect("list");
    let runner = view.runner.expect("a record");
    assert!(!runner.live);
    assert!(runner.start_holds.is_empty());
    assert_eq!(view.items[0].wait, Some(Wait::RunnerStopped));

    // Released.
    let released = setup.runner.release_runner(&lease, now()).expect("release");
    assert!(released.is_applied());
    assert_eq!(wait_of(&ops, &item), Some(Wait::RunnerStopped));
}

fn a_running_item_waits_for_nothing(open: Open) {
    let setup = open();
    let item = setup.ticket(1);
    setup.change(&item, |it| {
        it.advance(now()).expect("advance");
        it.phase_started("r1", now()).expect("start");
    });
    assert_eq!(wait_of(&setup.tickets(), &item), None);
}

fn the_list_shows_done_items_only_when_asked(open: Open) {
    let setup = open();
    let done = setup.ticket(1);
    let item = setup.ticket(2);
    setup.change(&done, |it| {
        it.close_as_done(now()).expect("close");
    });
    let ops = setup.tickets();
    let ids = |filter| -> Vec<ItemId> {
        let view = ops.list(filter, now()).expect("list");
        view.items.iter().map(|row| row.id).collect()
    };
    assert_eq!(ids(ItemFilter::Open), [item.id]);
    assert_eq!(ids(ItemFilter::All), [done.id, item.id]);
    let all = ops.list(ItemFilter::All, now()).expect("list");
    assert_eq!(all.items[0].wait, None);
    assert_eq!(all.items[0].next_phase, None);
}

fn the_runner_and_the_pause_are_in_the_view(open: Open) {
    let setup = open();
    let holds = [PoolHold {
        pool: PoolKey::new("agent"),
        until: None,
        reason: "usage".into(),
    }];
    setup.runner_with(&holds, &[]);
    let until = now() + Duration::hours(1);
    let pause = Pause::new("release", now()).until(until);
    setup
        .runner
        .set_paused(Some(pause.clone()), now())
        .expect("set_paused");
    let ops = setup.tickets();

    let view = ops.list(ItemFilter::Open, now()).expect("list");
    let runner = view.runner.expect("a record");
    assert_eq!(runner.label, "host-1");
    assert!(runner.live);
    assert_eq!(runner.holds, holds);
    assert!(!view.busy);
    assert_eq!(view.pause, Some(pause));

    // The generation of the runner's lease isn't shown.
    let json = serde_json::to_value(ops.list(ItemFilter::Open, now()).unwrap()).unwrap();
    assert!(json["runner"].get("generation").is_none());
    assert!(json["runner"].get("token").is_none());

    // A pause that ran out is gone.
    let view = ops.list(ItemFilter::Open, until).expect("list");
    assert_eq!(view.pause, None);
}

fn claims_are_shown_without_their_token(open: Open) {
    let setup = open();
    let item = setup.ticket(1);
    let claim = setup
        .queue
        .claim(&item.id, &Claimant::person("ann"), lease(), now())
        .expect("claim")
        .into_granted()
        .expect("granted");
    let ops = setup.tickets();
    let got = ops.get(&item.id.to_string(), now()).expect("get");
    let shown = got.claim.clone().expect("a claim");
    assert_eq!(shown.claimant, Claimant::person("ann"));
    assert_eq!(shown.lease_until, claim.lease_until);
    // A live claim: nothing here to wait for.
    assert_eq!(got.wait, None);

    let json = serde_json::to_value(&got).unwrap();
    assert!(json["claim"].get("token").is_none());
    assert!(json["claim"].get("generation").is_none());
    assert!(!json.to_string().contains(&claim.token));
}

fn two_hosts_show_their_own_detail(open: Open) {
    let tickets = open();
    let ticket = tickets.ticket(4);
    let shown = tickets
        .tickets()
        .get(&ticket.id.to_string(), now())
        .expect("get");
    assert_eq!(shown.label, "shop#4");
    assert_eq!(
        shown.link.as_deref(),
        Some("https://example.com/shop/issues/4")
    );
    assert_eq!(
        shown.detail,
        TicketDetail {
            repo: "shop".into(),
            number: 4,
        }
    );

    let messages = open();
    let payload = Message {
        subject: "send the weekly report".into(),
    };
    let new = NewItem::new(payload, plan()).depending_on(vec![ItemRef::external("pr", "12")]);
    let message = messages
        .queue
        .enqueue(new.encode().expect("encode"), now())
        .expect("enqueue");
    let ops = messages.messages();
    let shown = ops.get(&message.id.to_string(), now()).expect("get");
    assert_eq!(shown.label, "send the weekly report");
    assert_eq!(shown.link, None);
    assert_eq!(shown.detail, MessageDetail { words: 4 });
    // The default blocker can't tell, so the PR blocks, shown by its kind and id.
    match &shown.wait {
        Some(Wait::Blocker { blockers }) => {
            assert_eq!(blockers.len(), 1);
            assert_eq!(blockers[0].label, "pr 12");
        }
        other => panic!("expected a blocker, got {other:?}"),
    }

    // The same through the reads with the detail as JSON.
    let erased: &dyn QueueReads = &ops;
    let view = erased.list(ItemFilter::Open, now()).expect("list");
    assert_eq!(view.items[0].detail, serde_json::json!({ "words": 4 }));
    let got = erased.get(&message.id.to_string(), now()).expect("get");
    assert_eq!(got.detail, serde_json::json!({ "words": 4 }));
}

fn get_reads_one_item(open: Open) {
    let setup = open();
    let item = setup.ticket(1);
    setup.change(&item, |it| {
        it.close_as_done(now()).expect("close");
    });
    let got = setup
        .tickets()
        .get(&item.id.to_string(), now())
        .expect("get");
    assert_eq!(got.id, item.id);
    assert_eq!(got.wait, None);
    assert!(matches!(got.phase, PhaseState::Done { .. }));
}

/// The hand-written schema of `ItemView` names every field the view serializes, and no
/// other: a field added to the struct and missed in the schema fails here.
#[cfg(feature = "utoipa")]
#[test]
fn the_item_schema_names_every_field_of_the_view() {
    use utoipa::PartialSchema;

    let setup = in_memory();
    let item = setup.ticket(1);
    let got = setup
        .tickets()
        .get(&item.id.to_string(), now())
        .expect("get");
    let mut serialized: Vec<String> = serde_json::to_value(&got)
        .expect("serialize")
        .as_object()
        .expect("object")
        .keys()
        .cloned()
        .collect();
    let schema =
        serde_json::to_value(<ItemView<TicketDetail> as PartialSchema>::schema()).expect("schema");
    let mut described: Vec<String> = schema["properties"]
        .as_object()
        .expect("properties")
        .keys()
        .cloned()
        .collect();
    serialized.sort();
    described.sort();
    assert_eq!(serialized, described);
}

fn get_refuses_a_bad_or_unknown_id(open: Open) {
    let setup = open();
    let ops = setup.tickets();
    for bad in ["", "not-an-id", "01ARZ3NDEKTSV4RRFFQ69G5FA"] {
        let refusal = refused(ops.get(bad, now()));
        assert_eq!(refusal.code, RefusalCode::InvalidItemId, "{bad:?}");
        assert_eq!(refusal.ids[0].kind, IdKind::Item);
        assert_eq!(refusal.ids[0].id, bad);
    }
    let unknown = ItemId::new().to_string();
    let refusal = refused(ops.get(&unknown, now()));
    assert_eq!(refusal.code, RefusalCode::ItemNotFound);
    assert_eq!(refusal.ids[0].id, unknown);
}

#[track_caller]
fn refused<T: std::fmt::Debug>(result: Result<T, OpError>) -> Refusal {
    match result {
        Err(OpError::Refused(refusal)) => refusal,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------------------
// The reads

fn reads_do_not_grow_with_the_items(open: Open) {
    let counts = |items: u32| -> (Counts, Counts) {
        let setup = open();
        setup.live_runner();
        setup.hold("agent", Holder::run("r0", "build"));
        let first = setup.ticket(0);
        for number in 1..items {
            // Blocked by the first, held on it, and in the agent line.
            let item = setup.ticket_with(number, |new| {
                new.depending_on(vec![
                    ItemRef::Item(first.id),
                    ItemRef::external("pr", number.to_string()),
                ])
            });
            setup.hold_after(&item, &first);
            setup.join("agent", &item, "run");
        }
        let reads = Reads::default();
        let stores = RunnerStores {
            queue: Arc::new(CountedQueue(Arc::clone(&setup.queue), reads.clone())),
            runner: Arc::new(CountedRunner(Arc::clone(&setup.runner), reads.clone())),
            pools: Arc::new(CountedPools(Arc::clone(&setup.pools), reads.clone())),
            runs: Arc::new(InMemoryWorkflowPersistence::new()),
        };
        let host = Tickets { merged: vec![] };
        let ops = QueueOps::new(stores, phases(), host);
        let view = ops.list(ItemFilter::Open, now()).expect("list");
        assert_eq!(view.items.len(), items as usize);
        let listed = reads.take();
        ops.get(&first.id.to_string(), now()).expect("get");
        (listed, reads.take())
    };
    let (list_one, get_one) = counts(1);
    let (list_many, get_many) = counts(20);
    assert_eq!(list_one, list_many);
    assert_eq!(get_one, get_many);
    let expected: BTreeMap<_, _> = [("list_open", 1), ("runner", 1), ("status", 1)].into();
    assert_eq!(list_one, expected);
    let expected: BTreeMap<_, _> =
        [("get", 1), ("list_open", 1), ("runner", 1), ("status", 1)].into();
    assert_eq!(get_one, expected);
}

/// How many times each read was made, by method.
type Counts = BTreeMap<&'static str, usize>;

/// The reads of the stores, by method.
#[derive(Clone, Default)]
struct Reads(Arc<std::sync::Mutex<Counts>>);

impl Reads {
    fn count(&self, method: &'static str) {
        *self.0.lock().unwrap().entry(method).or_default() += 1;
    }

    fn take(&self) -> Counts {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

/// Counts the reads; any write is a mistake.
struct CountedQueue(Arc<dyn QueueStore>, Reads);

impl QueueStore for CountedQueue {
    fn enqueue(
        &self,
        _: NewItem<serde_json::Value>,
        _: DateTime<Utc>,
    ) -> Result<StoredItem, QueueError> {
        unreachable!("a write")
    }

    fn enqueue_at(
        &self,
        _: Vec<NewItem<serde_json::Value>>,
        _: Placement,
        _: DateTime<Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        unreachable!("a write")
    }

    fn reposition(
        &self,
        _: &[ItemId],
        _: Placement,
        _: DateTime<Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        unreachable!("a write")
    }

    fn get(&self, id: &ItemId) -> Result<Option<StoredItem>, QueueError> {
        self.1.count("get");
        self.0.get(id)
    }

    fn list(&self) -> Result<Vec<StoredItem>, QueueError> {
        self.1.count("list");
        self.0.list()
    }

    fn list_open(&self) -> Result<Vec<StoredItem>, QueueError> {
        self.1.count("list_open");
        self.0.list_open()
    }

    fn update(&self, _: &StoredItem, _: DateTime<Utc>) -> Result<Fenced<StoredItem>, QueueError> {
        unreachable!("a write")
    }

    fn remove(&self, _: &ItemId) -> Result<bool, QueueError> {
        unreachable!("a write")
    }

    fn remove_unchanged(
        &self,
        _: &[ItemRevision],
        _: DateTime<Utc>,
    ) -> Result<RemoveOutcome, QueueError> {
        unreachable!("a write")
    }

    fn claim(
        &self,
        _: &ItemId,
        _: &Claimant,
        _: Duration,
        _: DateTime<Utc>,
    ) -> Result<Claimed, QueueError> {
        unreachable!("a write")
    }

    fn renew_claim(
        &self,
        _: &Claim,
        _: Duration,
        _: DateTime<Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        unreachable!("a write")
    }

    fn attach_run(
        &self,
        _: &Claim,
        _: &str,
        _: DateTime<Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        unreachable!("a write")
    }

    fn end_claim(
        &self,
        _: &Claim,
        _: ClaimEnd,
        _: DateTime<Utc>,
    ) -> Result<Fenced<ClaimEnded>, QueueError> {
        unreachable!("a write")
    }

    fn reap_expired_claims(&self, _: DateTime<Utc>) -> Result<Vec<ClaimEnded>, QueueError> {
        unreachable!("a write")
    }

    fn remembered(
        &self,
        subject: &str,
        phase: &PhaseName,
    ) -> Result<Option<RememberedResult>, QueueError> {
        self.1.count("remembered");
        self.0.remembered(subject, phase)
    }

    fn remember(&self, _: &RememberedResult) -> Result<(), QueueError> {
        unreachable!("a write")
    }

    fn forget(&self, _: &str) -> Result<usize, QueueError> {
        unreachable!("a write")
    }
}

/// Counts the reads; any write is a mistake.
struct CountedRunner(Arc<dyn RunnerStore>, Reads);

impl RunnerStore for CountedRunner {
    fn acquire_runner(
        &self,
        _: &RunnerInfo,
        _: Duration,
        _: DateTime<Utc>,
    ) -> Result<RunnerClaim, QueueError> {
        unreachable!("a write")
    }

    fn heartbeat(
        &self,
        _: &RunnerLease,
        _: Duration,
        _: &[PoolHold],
        _: &[StartHold],
        _: DateTime<Utc>,
    ) -> Result<Fenced<RunnerBeat>, QueueError> {
        unreachable!("a write")
    }

    fn request_stop(&self, _: DateTime<Utc>) -> Result<bool, QueueError> {
        unreachable!("a write")
    }

    fn cancel_stop(&self, _: DateTime<Utc>) -> Result<bool, QueueError> {
        unreachable!("a write")
    }

    fn drop_holds(&self, _: DateTime<Utc>) -> Result<bool, QueueError> {
        unreachable!("a write")
    }

    fn release_runner(&self, _: &RunnerLease, _: DateTime<Utc>) -> Result<Fenced<()>, QueueError> {
        unreachable!("a write")
    }

    fn runner(&self) -> Result<Option<RunnerRecord>, QueueError> {
        self.1.count("runner");
        self.0.runner()
    }

    fn set_paused(&self, _: Option<Pause>, _: DateTime<Utc>) -> Result<Option<Pause>, QueueError> {
        unreachable!("a write")
    }

    fn pause(&self) -> Result<Option<Pause>, QueueError> {
        self.1.count("pause");
        self.0.pause()
    }

    fn run_resumes(&self, run_id: &str) -> Result<u32, QueueError> {
        self.1.count("run_resumes");
        self.0.run_resumes(run_id)
    }

    fn record_resume(&self, _: &str, _: DateTime<Utc>) -> Result<u32, QueueError> {
        unreachable!("a write")
    }

    fn clear_resumes(&self, _: &str) -> Result<bool, QueueError> {
        unreachable!("a write")
    }

    fn gate_death(&self, run_id: &str) -> Result<Option<GateDeath>, QueueError> {
        self.1.count("gate_death");
        self.0.gate_death(run_id)
    }

    fn set_gate_death(
        &self,
        _: &str,
        _: Option<GateDeath>,
        _: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        unreachable!("a write")
    }
}

/// Counts the reads; any write is a mistake.
struct CountedPools(Arc<dyn PoolStore>, Reads);

impl PoolStore for CountedPools {
    fn acquire(
        &self,
        _: &PoolKey,
        _: &Holder,
        _: i64,
        _: Duration,
        _: DateTime<Utc>,
    ) -> Result<Option<Place>, PoolError> {
        unreachable!("a write")
    }

    fn reacquire(
        &self,
        _: &PoolKey,
        _: &Holder,
        _: i64,
        _: Duration,
        _: DateTime<Utc>,
    ) -> Result<Option<Place>, PoolError> {
        unreachable!("a write")
    }

    fn reinstate(
        &self,
        _: &PoolKey,
        _: &Holder,
        _: Duration,
        _: DateTime<Utc>,
    ) -> Result<Place, PoolError> {
        unreachable!("a write")
    }

    fn renew(&self, _: &Place, _: Duration, _: DateTime<Utc>) -> Result<Fenced<Place>, PoolError> {
        unreachable!("a write")
    }

    fn release(&self, _: &Place) -> Result<Fenced<()>, PoolError> {
        unreachable!("a write")
    }

    fn join(
        &self,
        _: &PoolKey,
        _: &Holder,
        _: i64,
        _: Option<Duration>,
        _: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        unreachable!("a write")
    }

    fn renew_wait(
        &self,
        _: &PoolKey,
        _: &Holder,
        _: Duration,
        _: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        unreachable!("a write")
    }

    fn transfer(
        &self,
        _: &Place,
        _: &Holder,
        _: Duration,
        _: DateTime<Utc>,
    ) -> Result<Fenced<Place>, PoolError> {
        unreachable!("a write")
    }

    fn cancel_wait(&self, _: &PoolKey, _: &Holder) -> Result<bool, PoolError> {
        unreachable!("a write")
    }

    fn set_priority(
        &self,
        _: &PoolKey,
        _: &Holder,
        _: i64,
        _: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        unreachable!("a write")
    }

    fn grantable(&self, pool: &PoolKey, now: DateTime<Utc>) -> Result<Vec<Holder>, PoolError> {
        self.1.count("grantable");
        self.0.grantable(pool, now)
    }

    fn reap_expired(&self, _: DateTime<Utc>) -> Result<Vec<Place>, PoolError> {
        unreachable!("a write")
    }

    fn status(&self, now: DateTime<Utc>) -> Result<Vec<PoolStatus>, PoolError> {
        self.1.count("status");
        self.0.status(now)
    }

    fn sizes(&self, now: DateTime<Utc>) -> Result<Vec<PoolSize>, PoolError> {
        self.1.count("sizes");
        self.0.sizes(now)
    }

    fn set_capacity(
        &self,
        _: &PoolKey,
        _: u32,
        _: Option<DateTime<Utc>>,
        _: DateTime<Utc>,
    ) -> Result<(), PoolError> {
        unreachable!("a write")
    }

    fn reset_capacity(&self, _: &PoolKey, _: DateTime<Utc>) -> Result<bool, PoolError> {
        unreachable!("a write")
    }
}

// ---------------------------------------------------------------------------------------
// Failures

#[test]
fn an_item_whose_data_is_not_the_hosts_fails_the_list() {
    let setup = in_memory();
    setup.ticket(1);
    let new = NewItem::new(serde_json::json!({ "nothing": "like a message" }), plan());
    setup.queue.enqueue(new, now()).expect("enqueue");
    match setup.messages().list(ItemFilter::Open, now()) {
        Err(OpError::Failed(_)) => {}
        other => panic!("expected a failure, got {other:?}"),
    }
}

#[test]
fn an_item_filter_is_open_or_all() {
    assert_eq!(ItemFilter::default(), ItemFilter::Open);
    assert_eq!(serde_json::to_value(ItemFilter::All).unwrap(), "all");
    let open: ItemFilter = serde_json::from_value(serde_json::json!("open")).unwrap();
    assert_eq!(open, ItemFilter::Open);
}
