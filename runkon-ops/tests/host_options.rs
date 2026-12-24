//! The host's retry options of a parked item, `OpsHost::retry_options`, on every store: they
//! replace the stored ones in the views, in `retry`, in `set_after` of a parked item, in
//! `RunOps::resume` of a queued run and in `RunOps::needs_person`; an empty list offers none;
//! and the answer is never stored.

use std::sync::{Arc, Mutex};

#[macro_use]
mod common;
use common::{now, refusal, Ticket};

use chrono::Duration;
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::traits::persistence::{NewRun, RunStore};
use runkon_ops::{
    ItemAction, ItemFilter, ItemText, ItemView, MarkBeingFixed, OpsHost, QueueOps, Refusal,
    RefusalCode, ResumeRun, RunOps, RunResumed, SetAfter,
};
use runkon_pool::PoolSpec;
use runkon_queue::{
    Fenced, NewItem, ParkReason, PersonRequest, PhaseDef, PhaseName, PhaseState, PhaseStep, Phases,
    QueueItem, RetryOption, StoredItem, Wait,
};

// ---------------------------------------------------------------------------------------
// The host

#[derive(Default)]
struct HostState {
    /// What `retry_options` answers.
    options: Mutex<Option<Vec<RetryOption>>>,
    /// Whether `retry_options` was asked about an item that isn't parked.
    asked_unparked: Mutex<bool>,
    /// What `may` was asked.
    asked: Mutex<Vec<ItemAction>>,
}

/// A host whose retry options are set per test.
#[derive(Clone, Default)]
struct Host(Arc<HostState>);

impl Host {
    fn offer(&self, options: Option<Vec<RetryOption>>) {
        *self.0.options.lock().unwrap() = options;
    }

    fn asked(&self) -> Vec<ItemAction> {
        self.0.asked.lock().unwrap().clone()
    }

    fn asked_unparked(&self) -> bool {
        *self.0.asked_unparked.lock().unwrap()
    }
}

impl OpsHost<Ticket> for Host {
    type ItemDetail = u32;
    type AddRequest = runkon_ops::NoAdd;

    fn item(&self, item: &QueueItem<Ticket>) -> ItemText<u32> {
        let number = item.payload.number;
        ItemText::new(format!("#{number}"), number)
    }

    fn may(&self, _item: &QueueItem<Ticket>, action: &ItemAction) -> Result<(), Refusal> {
        self.0.asked.lock().unwrap().push(action.clone());
        Ok(())
    }

    fn retry_options(&self, item: &QueueItem<Ticket>) -> Option<Vec<RetryOption>> {
        if item.park.is_none() {
            *self.0.asked_unparked.lock().unwrap() = true;
        }
        self.0.options.lock().unwrap().clone()
    }
}

// ---------------------------------------------------------------------------------------
// The stores

type Setup = common::Setup<Host>;
type Open = common::Open<Host>;

fn specs() -> Vec<PoolSpec> {
    vec![PoolSpec::new("agent", 1), PoolSpec::new("merge", 1)]
}

fn in_memory() -> Setup {
    Setup::in_memory(Host::default(), specs())
}

fn sqlite() -> Setup {
    Setup::sqlite(Host::default(), specs())
}

impl Setup {
    fn ops(&self) -> QueueOps<Ticket, Host> {
        self.ops_with(phases())
    }

    fn run_ops(&self) -> RunOps {
        RunOps::new(self.runs.clone(), Arc::clone(&self.pools)).with_queue(self.ops())
    }

    /// A pending ticket, at the end of the queue.
    fn ticket(&self, number: u32) -> StoredItem {
        let new = NewItem::new(Ticket { number }, plan());
        self.queue
            .enqueue(new.encode().expect("encode"), now())
            .expect("enqueue")
    }

    fn get(&self, item: &StoredItem) -> StoredItem {
        self.queue.get(&item.id).expect("get").expect("stored")
    }

    /// The options stored with `item`'s park.
    fn stored_options(&self, item: &StoredItem) -> Vec<RetryOption> {
        self.get(item).park.expect("parked").options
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

    /// A pending ticket, parked by a person, whose park stores only `options`.
    fn parked_with(&self, number: u32, options: Vec<RetryOption>) -> StoredItem {
        let item = self.ticket(number);
        self.change(&item, |it| {
            let reason = ParkReason::Held {
                note: "not yet".into(),
            };
            it.park(reason, now()).expect("park");
            it.park.as_mut().expect("parked").options = options;
        })
    }

    /// A pending ticket whose park stores only closing it, the option the tests' host
    /// doesn't offer.
    fn parked(&self, number: u32) -> StoredItem {
        self.parked_with(number, vec![RetryOption::CloseAsDone])
    }

    /// A run that failed, and an item parked in its first phase because of it, with the
    /// options the park recommends: resume the run first.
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

fn id(item: &StoredItem) -> String {
    item.id.to_string()
}

fn resume_from(run: &str) -> RetryOption {
    RetryOption::ResumeFrom {
        run_id: run.to_string(),
        step: None,
    }
}

on_every_store!(
    the_hosts_options_replace_the_stored_ones_in_the_list_and_in_one_items_view,
    without_an_answer_the_views_show_the_stored_options,
    a_retry_without_an_option_takes_the_hosts_first,
    an_option_the_host_does_not_offer_is_refused_listing_the_hosts_options,
    an_empty_list_offers_no_retry,
    a_set_after_of_a_parked_item_takes_the_hosts_first,
    a_set_after_at_a_phase_takes_the_hosts_first,
    a_set_after_refuses_an_option_the_host_does_not_offer,
    a_set_after_with_an_empty_list_offers_no_retry,
    a_resume_of_a_queued_run_is_refused_when_the_host_does_not_offer_it,
    a_resume_of_a_queued_run_is_taken_when_only_the_host_offers_it,
    a_resume_of_a_queued_run_is_refused_with_an_empty_list,
    needs_person_shows_the_hosts_options,
    the_stored_options_are_unchanged_after_a_refused_retry_and_a_being_fixed_mark,
    the_wait_shows_the_hosts_options_in_the_list_one_item_and_a_change,
    with_an_empty_list_the_wait_offers_no_retry,
    without_an_answer_the_wait_shows_the_stored_options,
);

// ---------------------------------------------------------------------------------------
// The views and retry

fn the_hosts_options_replace_the_stored_ones_in_the_list_and_in_one_items_view(open: Open) {
    let setup = open();
    let item = setup.parked(1);
    let pending = setup.ticket(2);
    setup.host.offer(Some(vec![
        RetryOption::StartOver,
        RetryOption::RunPhaseAgain,
    ]));
    let ops = setup.ops();

    let view = ops.get(&id(&item), now()).expect("get");
    assert_eq!(
        view.park.expect("parked").options,
        vec![RetryOption::StartOver, RetryOption::RunPhaseAgain]
    );

    let list = ops.list(ItemFilter::Open, now()).expect("list");
    let row = list
        .items
        .iter()
        .find(|row| row.id == item.id)
        .expect("listed");
    assert_eq!(
        row.park.as_ref().expect("parked").options,
        vec![RetryOption::StartOver, RetryOption::RunPhaseAgain]
    );
    let other = list
        .items
        .iter()
        .find(|row| row.id == pending.id)
        .expect("listed");
    assert!(other.park.is_none());
    // Asked only about the parked item.
    assert!(!setup.host.asked_unparked());

    // Shown, never stored.
    assert_eq!(setup.stored_options(&item), vec![RetryOption::CloseAsDone]);
}

fn without_an_answer_the_views_show_the_stored_options(open: Open) {
    let setup = open();
    let item = setup.parked(1);
    let ops = setup.ops();

    let view = ops.get(&id(&item), now()).expect("get");
    assert_eq!(
        view.park.expect("parked").options,
        vec![RetryOption::CloseAsDone]
    );
    let list = ops.list(ItemFilter::Open, now()).expect("list");
    assert_eq!(
        list.items[0].park.as_ref().expect("parked").options,
        vec![RetryOption::CloseAsDone]
    );
}

fn a_retry_without_an_option_takes_the_hosts_first(open: Open) {
    let setup = open();
    let item = setup.parked(1);
    setup
        .host
        .offer(Some(vec![RetryOption::StartOver, RetryOption::CloseAsDone]));

    let changed = setup.ops().retry(&id(&item), None, now()).expect("retry");
    assert!(changed.item.park.is_none());
    assert_eq!(
        setup.host.asked(),
        vec![ItemAction::Retry {
            option: RetryOption::StartOver,
        }]
    );
    let stored = setup.get(&item);
    assert!(stored.park.is_none());
    assert!(!stored.is_done(), "started over, not closed: {stored:?}");
}

fn an_option_the_host_does_not_offer_is_refused_listing_the_hosts_options(open: Open) {
    let setup = open();
    let item = setup.parked(1);
    setup.host.offer(Some(vec![
        RetryOption::StartOver,
        RetryOption::RunPhaseAgain,
    ]));

    // The stored park offers it, the host doesn't.
    let refused = refusal(
        setup
            .ops()
            .retry(&id(&item), Some(RetryOption::CloseAsDone), now()),
    );
    assert_eq!(refused.code, RefusalCode::OptionNotOffered);
    assert!(
        refused
            .message
            .ends_with("its park offers: start_over, run_phase_again"),
        "{}",
        refused.message
    );
    assert!(setup.host.asked().is_empty());
    assert_eq!(setup.get(&item), item);
}

fn an_empty_list_offers_no_retry(open: Open) {
    let setup = open();
    let item = setup.parked(1);
    setup.host.offer(Some(Vec::new()));
    let ops = setup.ops();

    let view = ops.get(&id(&item), now()).expect("get");
    assert!(view.park.expect("parked").options.is_empty());

    for option in [None, Some(RetryOption::CloseAsDone)] {
        let refused = refusal(ops.retry(&id(&item), option, now()));
        assert_eq!(refused.code, RefusalCode::OptionNotOffered);
        assert!(
            refused.message.ends_with("its park offers: none"),
            "{}",
            refused.message
        );
    }
    assert_eq!(setup.get(&item), item);
}

// ---------------------------------------------------------------------------------------
// set_after of a parked item

fn a_set_after_of_a_parked_item_takes_the_hosts_first(open: Open) {
    let setup = open();
    let other = setup.ticket(1);
    let item = setup.parked(2);
    setup.host.offer(Some(vec![RetryOption::StartOver]));

    let changed = setup
        .ops()
        .set_after(&id(&item), &SetAfter::on(id(&other)), now())
        .expect("set_after");
    assert!(changed.item.park.is_none());
    assert_eq!(
        setup.host.asked(),
        vec![ItemAction::SetAfter {
            other: other.id,
            then: Some(RetryOption::StartOver),
            phase: None,
            accept_done: false,
        }]
    );
    let stored = setup.get(&item);
    assert!(stored.park.is_none());
    assert!(stored.after.is_some());
}

fn a_set_after_at_a_phase_takes_the_hosts_first(open: Open) {
    let setup = open();
    let other = setup.ticket(1);
    let item = setup.parked(2);
    setup.host.offer(Some(vec![RetryOption::StartOver]));

    let request = SetAfter::on(id(&other)).at_phase("finish");
    let changed = setup
        .ops()
        .set_after(&id(&item), &request, now())
        .expect("set_after");
    assert!(changed.item.park.is_none());
    assert_eq!(
        setup.host.asked(),
        vec![ItemAction::SetAfter {
            other: other.id,
            then: Some(RetryOption::StartOver),
            phase: Some(PhaseName::new("finish")),
            accept_done: false,
        }]
    );
    let stored = setup.get(&item);
    assert!(stored.park.is_none());
    assert!(!stored.is_done());
    assert!(stored.after.is_some());
}

fn a_set_after_refuses_an_option_the_host_does_not_offer(open: Open) {
    let setup = open();
    let other = setup.ticket(1);
    let item = setup.parked(2);
    setup.host.offer(Some(vec![RetryOption::StartOver]));
    let ops = setup.ops();

    for request in [
        SetAfter::on(id(&other)).with_option(RetryOption::CloseAsDone),
        SetAfter::on(id(&other))
            .with_option(RetryOption::CloseAsDone)
            .at_phase("finish"),
    ] {
        let refused = refusal(ops.set_after(&id(&item), &request, now()));
        assert_eq!(refused.code, RefusalCode::OptionNotOffered);
        assert!(
            refused.message.ends_with("its park offers: start_over"),
            "{}",
            refused.message
        );
    }
    assert!(setup.host.asked().is_empty());
    assert_eq!(setup.get(&item), item);
}

fn a_set_after_with_an_empty_list_offers_no_retry(open: Open) {
    let setup = open();
    let other = setup.ticket(1);
    let item = setup.parked(2);
    setup.host.offer(Some(Vec::new()));
    let ops = setup.ops();

    for request in [
        SetAfter::on(id(&other)),
        SetAfter::on(id(&other)).with_option(RetryOption::CloseAsDone),
        SetAfter::on(id(&other)).at_phase("finish"),
    ] {
        let refused = refusal(ops.set_after(&id(&item), &request, now()));
        assert_eq!(refused.code, RefusalCode::OptionNotOffered);
        assert!(
            refused.message.ends_with("its park offers: none"),
            "{}",
            refused.message
        );
    }
    assert_eq!(setup.get(&item), item);
}

// ---------------------------------------------------------------------------------------
// RunOps

fn a_resume_of_a_queued_run_is_refused_when_the_host_does_not_offer_it(open: Open) {
    let setup = open();
    let (run, item) = setup.parked_on_run(1);
    // The stored park offers to resume the run; the host no longer does.
    assert_eq!(setup.stored_options(&item)[0], resume_from(&run));
    setup.host.offer(Some(vec![
        RetryOption::RunPhaseAgain,
        RetryOption::StartOver,
    ]));

    let refused = refusal(setup.run_ops().resume(&run, &ResumeRun::default(), now()));
    assert_eq!(refused.code, RefusalCode::RunNotResumable);
    assert!(setup.host.asked().is_empty());
    assert_eq!(setup.get(&item), item);
}

fn a_resume_of_a_queued_run_is_taken_when_only_the_host_offers_it(open: Open) {
    let setup = open();
    let (run, item) = setup.parked_on_run(1);
    let item = setup.change(&item, |it| {
        it.park.as_mut().expect("parked").options = vec![RetryOption::RunPhaseAgain];
    });
    setup.host.offer(Some(vec![resume_from(&run)]));

    let resumed = setup
        .run_ops()
        .resume(&run, &ResumeRun::default(), now())
        .expect("resume");
    assert!(matches!(resumed, RunResumed::Runner { .. }), "{resumed:?}");
    assert_eq!(
        setup.host.asked(),
        vec![ItemAction::Retry {
            option: resume_from(&run),
        }]
    );
    assert!(setup.get(&item).park.is_none());
}

fn a_resume_of_a_queued_run_is_refused_with_an_empty_list(open: Open) {
    let setup = open();
    let (run, item) = setup.parked_on_run(1);
    setup.host.offer(Some(Vec::new()));

    let refused = refusal(setup.run_ops().resume(&run, &ResumeRun::default(), now()));
    assert_eq!(refused.code, RefusalCode::RunNotResumable);
    assert_eq!(setup.get(&item), item);
}

fn needs_person_shows_the_hosts_options(open: Open) {
    let setup = open();
    let item = setup.parked(1);
    let runs = setup.run_ops();
    let options_shown = || -> Vec<RetryOption> {
        let tasks = runs.needs_person(now()).expect("needs_person").tasks;
        let task = tasks
            .iter()
            .filter_map(|task| task.item.as_ref())
            .find(|view| view.id == item.id)
            .expect("listed");
        task.park.as_ref().expect("parked").options.clone()
    };

    assert_eq!(options_shown(), vec![RetryOption::CloseAsDone]);
    setup.host.offer(Some(vec![RetryOption::StartOver]));
    assert_eq!(options_shown(), vec![RetryOption::StartOver]);
    setup.host.offer(Some(Vec::new()));
    assert_eq!(options_shown(), Vec::<RetryOption>::new());

    assert_eq!(setup.stored_options(&item), vec![RetryOption::CloseAsDone]);
}

// ---------------------------------------------------------------------------------------
// Never stored

fn the_stored_options_are_unchanged_after_a_refused_retry_and_a_being_fixed_mark(open: Open) {
    let setup = open();
    let item = setup.parked(1);
    setup.host.offer(Some(vec![RetryOption::StartOver]));
    let ops = setup.ops();

    let refused = refusal(ops.retry(&id(&item), Some(RetryOption::RunPhaseAgain), now()));
    assert_eq!(refused.code, RefusalCode::OptionNotOffered);
    assert_eq!(setup.stored_options(&item), vec![RetryOption::CloseAsDone]);

    let mark = MarkBeingFixed {
        note: "bumping the lock file".into(),
        until: now() + Duration::hours(2),
    };
    let changed = ops
        .mark_being_fixed(&id(&item), &mark, Some("ann".into()), now())
        .expect("mark");
    // The result shows the host's options; the store keeps its own.
    let shown = changed.item.park.expect("parked");
    assert_eq!(shown.options, vec![RetryOption::StartOver]);
    assert!(shown.being_fixed.is_some());
    let stored = setup.get(&item).park.expect("parked");
    assert_eq!(stored.options, vec![RetryOption::CloseAsDone]);
    assert!(stored.being_fixed.is_some());
}

// ---------------------------------------------------------------------------------------
// The wait

/// The options of `view`'s wait for a person about its park.
fn wait_options(view: &ItemView<u32>) -> Vec<RetryOption> {
    match &view.wait {
        Some(Wait::Person(PersonRequest::Parked { options, .. })) => options.clone(),
        other => panic!("not waiting for a person about its park: {other:?}"),
    }
}

/// The options of `view`'s park.
fn park_options(view: &ItemView<u32>) -> Vec<RetryOption> {
    view.park.as_ref().expect("parked").options.clone()
}

/// With the host answering `offer` about an item whose park stores only closing it, the
/// wait and the park of its view both offer `expected`: in one item's view, in the list and
/// in the result of a change that leaves it parked. The store keeps its own options.
fn wait_matches_park(open: Open, offer: Option<Vec<RetryOption>>, expected: Vec<RetryOption>) {
    let setup = open();
    let item = setup.parked(1);
    setup.host.offer(offer);
    let ops = setup.ops();

    let view = ops.get(&id(&item), now()).expect("get");
    assert_eq!(park_options(&view), expected, "one item's park");
    assert_eq!(wait_options(&view), expected, "one item's wait");

    let list = ops.list(ItemFilter::Open, now()).expect("list");
    let row = list
        .items
        .iter()
        .find(|row| row.id == item.id)
        .expect("listed");
    assert_eq!(park_options(row), expected, "the row's park");
    assert_eq!(wait_options(row), expected, "the row's wait");

    // A change that keeps the item parked and waiting for a person: no mark to clear.
    let changed = ops
        .clear_being_fixed(&id(&item), now())
        .expect("clear_being_fixed");
    assert!(!changed.cleared);
    assert_eq!(park_options(&changed.item), expected, "the change's park");
    assert_eq!(wait_options(&changed.item), expected, "the change's wait");

    // Shown, never stored.
    assert_eq!(setup.get(&item), item);
}

fn the_wait_shows_the_hosts_options_in_the_list_one_item_and_a_change(open: Open) {
    let offered = vec![RetryOption::StartOver, RetryOption::RunPhaseAgain];
    wait_matches_park(open, Some(offered.clone()), offered);
}

fn with_an_empty_list_the_wait_offers_no_retry(open: Open) {
    wait_matches_park(open, Some(Vec::new()), Vec::new());
}

fn without_an_answer_the_wait_shows_the_stored_options(open: Open) {
    wait_matches_park(open, None, vec![RetryOption::CloseAsDone]);
}
