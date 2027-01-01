//! The runs' operations, on every store: gate answers that name their run and step, a
//! cancel in each state a run can be in (a failed run the host plans to resume, and the
//! races with that resume, included), a resume through the queue or the host's hook, what
//! needs a person, a pause and its resume,
//! paging, and no lease token in any result.

use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, Utc};
use runkon_flow::dsl::GateKind;
use runkon_flow::executors::gate::gate_resolver_actor;
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::persistence_sqlite::SqliteWorkflowPersistence;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::traits::persistence::{GateStepInfo, WorkflowPersistence};
use runkon_flow::traits::{GateAnswer, GateApprovalState};
use runkon_flow::types::{GateWait, ScriptWait, WaitingOn, WorkflowRun, WorkflowRunStep};
use runkon_ops::{
    AnswerGate, GateDecision, ItemFilter, ItemText, NextWait, NoAdd, OpError, OpsHost,
    PlannedResume, QueueOps, Refusal, RefusalCode, ResolverGateAnswers, ResumeRun, RunOps,
    RunQuery, RunResumed,
};
use runkon_pool::{Holder, InMemoryPoolStore, PoolKey, PoolSpec, PoolStore, SqlitePoolStore};
use runkon_queue::{
    Fenced, InMemoryQueueStore, ItemLabel, NewItem, ParkReason, PhaseDef, PhaseLaunch, PhaseName,
    PhaseState, PhaseStep, Phases, QueueError, QueueHost, QueueItem, QueueStore, RetryOption,
    RunResume, RunStart, Runner, RunnerClaim, RunnerConfig, RunnerInfo, RunnerStore, RunnerStores,
    SqliteQueueStore, StoredItem, Wait,
};
use runkon_test_support::FakeClock;
use serde::{Deserialize, Serialize};

runkon_test_support::run_fixtures!();
use run_fixtures::{person_gate, TOKEN};

// ---------------------------------------------------------------------------------------
// The host and the stores

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Ticket {
    number: u32,
}

struct Tickets;

impl OpsHost<Ticket> for Tickets {
    type ItemDetail = u32;
    type AddRequest = NoAdd;

    fn item(&self, item: &QueueItem<Ticket>) -> ItemText<u32> {
        let number = item.payload.number;
        ItemText::new(format!("#{number}"), number)
    }
}

struct Setup {
    runs: Arc<dyn WorkflowPersistence>,
    pools: Arc<dyn PoolStore>,
    queue: Arc<dyn QueueStore>,
    runner: Arc<dyn RunnerStore>,
    _dir: Option<tempfile::TempDir>,
}

type Open = fn() -> Setup;

fn specs() -> Vec<PoolSpec> {
    vec![PoolSpec::new("agent", 1), PoolSpec::new("merge", 1)]
}

fn in_memory() -> Setup {
    let queue = Arc::new(InMemoryQueueStore::new());
    Setup {
        runs: Arc::new(InMemoryWorkflowPersistence::new()),
        pools: Arc::new(InMemoryPoolStore::new(specs()).expect("valid specs")),
        queue: queue.clone(),
        runner: queue,
        _dir: None,
    }
}

fn sqlite() -> Setup {
    use runkon_flow::traits::persistence::prelude::SchemaStore as _;
    use runkon_pool::SchemaStore as _;
    use runkon_queue::SchemaStore as _;

    let dir = tempfile::tempdir().expect("a temporary directory");
    // Each store on a connection as its `open` makes it, whose SQL the query plan check
    // records.
    let file = |name: &str| runkon_test_support::sql::file_shared(&dir.path().join(name));
    let runs = SqliteWorkflowPersistence::open_checked(file("flow.db")).expect("open");
    runs.migrate().expect("migrate");
    let pools = SqlitePoolStore::open_checked(file("pools.db"), specs()).expect("open");
    pools.migrate().expect("migrate");
    let queue = SqliteQueueStore::open_checked(file("queue.db")).expect("open");
    queue.migrate().expect("migrate");
    let queue = Arc::new(queue);
    Setup {
        runs: Arc::new(runs),
        pools: Arc::new(pools),
        queue: queue.clone(),
        runner: queue,
        _dir: Some(dir),
    }
}

fn now() -> DateTime<Utc> {
    FakeClock::new().now()
}

fn phases() -> Phases {
    Phases::new(vec![PhaseDef::new("run", "ticket-to-pr", "agent")]).expect("valid phases")
}

fn plan() -> Vec<PhaseName> {
    phases().plan(&[]).expect("a plan")
}

impl Setup {
    fn ops(&self) -> RunOps {
        RunOps::new(Arc::clone(&self.runs), Arc::clone(&self.pools))
    }

    fn queue_ops(&self) -> QueueOps<Ticket, Tickets> {
        let stores = RunnerStores {
            queue: Arc::clone(&self.queue),
            runner: Arc::clone(&self.runner),
            pools: Arc::clone(&self.pools),
            runs: Arc::clone(&self.runs),
        };
        QueueOps::new(stores, phases(), Tickets)
    }

    fn ops_with_queue(&self) -> RunOps {
        self.ops().with_queue(self.queue_ops())
    }

    /// The operations with a resume hook that records what it is called with.
    fn ops_resuming(&self) -> (RunOps, Resumes) {
        resuming(self.ops())
    }

    /// [`ops_resuming`](Self::ops_resuming), with the queue.
    fn ops_with_queue_resuming(&self) -> (RunOps, Resumes) {
        resuming(self.ops_with_queue())
    }

    /// A pending step of `run` named `name`.
    fn insert_step(&self, run: &str, name: &str) -> String {
        run_fixtures::insert_step(self.runs.as_ref(), run, name, None, now())
    }

    /// A pending run, under `parent` when given.
    fn run_under(&self, parent: Option<&str>) -> String {
        run_fixtures::create_run(self.runs.as_ref(), "ticket-to-pr", parent, now())
    }

    fn run(&self) -> String {
        self.run_under(None)
    }

    fn set_status(&self, run: &str, status: WorkflowRunStatus) {
        run_fixtures::set_status(self.runs.as_ref(), run, status, now());
    }

    /// A step of `run` named `name`, made `waiting`; a gate when `gate` is given.
    fn waiting_step(&self, run: &str, name: &str, gate: Option<GateStepInfo>) -> String {
        run_fixtures::waiting_step(self.runs.as_ref(), run, name, gate, now())
    }

    /// A waiting gate for a person of `run`.
    fn gate(&self, run: &str) -> String {
        self.waiting_step(run, "sign_off", Some(person_gate(vec![])))
    }

    /// A waiting gate of `run` that a resolver of `kind` decides.
    fn resolver_gate(&self, run: &str, kind: GateKind) -> String {
        let info = GateStepInfo {
            gate_type: kind,
            ..person_gate(vec![])
        };
        self.waiting_step(run, "checks", Some(info))
    }

    fn step(&self, run: &str, step: &str) -> WorkflowRunStep {
        self.runs
            .get_steps(run)
            .expect("get_steps")
            .into_iter()
            .find(|s| s.id == step)
            .expect("the step")
    }

    fn status(&self, run: &str) -> WorkflowRunStatus {
        self.runs
            .get_run(run)
            .expect("get_run")
            .expect("run")
            .status
    }

    /// `run` leased by an engine until `until`, with the lease token [`TOKEN`].
    fn lease(&self, run: &str, at: DateTime<Utc>, ttl_seconds: i64) -> i64 {
        self.runs
            .acquire_lease(run, TOKEN, ttl_seconds, at)
            .expect("acquire_lease")
            .expect("leased")
    }

    fn live_runner(&self) {
        match self
            .runner
            .acquire_runner(&RunnerInfo::new("host-1"), Duration::hours(1), now())
            .expect("acquire_runner")
        {
            RunnerClaim::Granted(_) => {}
            RunnerClaim::Held(_) => panic!("held"),
        }
    }

    /// A ticket in its phase, running `run`.
    fn item_running(&self, number: u32, run: &str) -> StoredItem {
        let new = NewItem::new(Ticket { number }, plan());
        let item = self
            .queue
            .enqueue(new.encode().expect("encode"), now())
            .expect("enqueue");
        self.change(&item, |it| {
            let mut phase = PhaseState::in_phase("run", PhaseStep::Running);
            if let PhaseState::InPhase { run_id, .. } = &mut phase {
                *run_id = Some(run.to_string());
            }
            it.phase = phase;
        })
    }

    /// `item` parked because its run failed at `at`.
    fn park_failed(&self, item: &StoredItem, run: &str, at: DateTime<Utc>) -> StoredItem {
        self.change(item, |it| {
            let reason = ParkReason::Failed {
                phase: Some(PhaseName::new("run")),
                run_id: Some(run.to_string()),
                error: "the build broke".into(),
            };
            it.park(reason, at).expect("park");
        })
    }

    fn change(&self, item: &StoredItem, change: impl FnOnce(&mut StoredItem)) -> StoredItem {
        let mut stored = self.queue.get(&item.id).expect("get").expect("stored");
        change(&mut stored);
        match self.queue.update(&stored, now()).expect("update") {
            Fenced::Applied(stored) => stored,
            Fenced::Stale => panic!("stale"),
        }
    }
}

/// What a resume hook was called with: the run and the request, call by call.
type Resumes = Arc<Mutex<Vec<(WorkflowRun, ResumeRun)>>>;

/// `ops` with a resume hook that records each call and starts nothing.
fn resuming(ops: RunOps) -> (RunOps, Resumes) {
    let resumes: Resumes = Arc::default();
    let record = Arc::clone(&resumes);
    let ops = ops.with_resume(move |run, request| {
        record
            .lock()
            .expect("the record")
            .push((run.clone(), request.clone()));
        Ok(())
    });
    (ops, resumes)
}

fn calls(resumes: &Resumes) -> Vec<(WorkflowRun, ResumeRun)> {
    resumes.lock().expect("the record").clone()
}

/// A resume from `step`.
fn from_step(step: &str) -> ResumeRun {
    ResumeRun {
        step: Some(step.into()),
        host: None,
    }
}

/// The run of a resume that the host's hook took.
#[track_caller]
fn by_host(resumed: RunResumed) -> runkon_ops::RunView {
    match resumed {
        RunResumed::Host { run } => *run,
        other => panic!("expected a resume by the host, got {other:?}"),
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
    of_two_answers_the_first_is_kept,
    an_answer_for_a_step_of_another_run_changes_nothing,
    an_answer_for_an_earlier_gate_changes_nothing,
    a_step_waiting_for_a_pool_place_is_no_gate,
    selections_must_be_the_gates_options,
    an_answer_needs_a_step_and_a_run,
    a_gate_a_resolver_decides_is_not_answered,
    a_person_answers_a_resolver_gate_when_allowed,
    a_resolver_gate_not_named_is_refused,
    a_second_answer_to_an_allowed_resolver_gate_changes_nothing,
    a_person_answer_after_the_resolvers_changes_nothing,
    an_allowed_resolver_gate_is_not_listed_as_needing_a_person,
    a_listed_run_is_held_while_its_lease_lasts,
    a_gate_is_read_while_it_waits,
    the_answer_says_what_the_run_waits_for_next,
    a_run_nothing_will_continue_waits_for_its_host,
    a_cancel_leaves_a_run_a_live_engine_holds,
    a_cancel_ends_a_run_whose_engine_died,
    a_cancel_ends_a_run_waiting_at_a_gate_with_no_engine,
    a_cancel_ends_a_suspended_run_and_frees_its_places,
    a_live_runner_is_left_to_finish_a_cancel,
    a_cancel_of_an_ended_run_is_refused,
    a_cancel_ends_a_failed_run_with_a_planned_resume,
    an_empty_reason_cancels_a_planned_resume_as_a_person,
    an_error_dropping_the_plan_leaves_the_cancel,
    a_cancel_stored_first_refuses_the_resume,
    a_resume_that_takes_the_lease_first_is_cancelled_under_way,
    a_resume_between_its_lease_and_its_reopen_is_waited_for,
    a_failed_run_an_engine_holds_without_reopening_is_refused_meanwhile,
    a_failed_run_with_no_planned_resume_is_refused,
    a_completed_run_is_refused_without_asking,
    a_failed_child_keeps_todays_answer,
    a_queued_run_cancelled_with_a_planned_resume_ends_as_one_under_way,
    resume_outside_the_queue_is_refused,
    resume_of_a_parked_item_retries_it_from_the_run,
    resume_of_an_item_that_is_not_parked_is_refused,
    a_failed_run_outside_the_queue_reaches_the_hook,
    a_stopped_run_outside_the_queue_reaches_the_hook,
    a_run_whose_lease_ran_out_reaches_the_hook,
    a_held_run_is_refused_as_held,
    a_cancelling_run_is_not_resumable,
    an_ended_run_is_refused_with_its_status,
    a_step_not_in_the_run_is_refused,
    a_host_value_for_a_queued_run_is_refused,
    a_queued_run_takes_the_queue_path_with_a_hook_set,
    an_error_from_the_hook_reaches_the_caller,
    a_child_run_resumes_through_its_root_with_the_hook,
    a_gate_in_a_child_run_is_listed_once,
    runs_are_listed_page_by_page,
    get_has_the_steps_and_the_child_runs,
    no_result_has_the_lease_token,
    an_item_with_a_base_conflict_needs_no_person,
    a_pause_of_a_tree_no_engine_holds_takes_effect_at_once,
    a_pause_of_a_held_run_waits_for_its_engine_and_a_resume_takes_it_back,
    a_queue_listing_shows_the_pause_of_the_paused_item_only,
    a_pause_of_an_ended_or_cancelling_run_is_refused,
    a_paused_run_outside_the_queue_resumes_through_the_hook,
    a_cancel_ends_a_paused_run,
    a_paused_queued_run_is_left_to_the_runner,
    the_json_of_a_step_view_has_what_a_script_waits_for,
    a_script_that_waits_for_a_person_is_seen_while_it_runs,
    the_json_of_a_step_view_says_when_the_progress_last_changed,
);

// ---------------------------------------------------------------------------------------
// Gates

fn of_two_answers_the_first_is_kept(open: Open) {
    let s = open();
    let ops = s.ops();
    let run = s.run();
    let gate = s.gate(&run);

    let first = AnswerGate::approve().with_feedback("good");
    let answered = ops
        .answer_gate(&run, &gate, &first, "ann", now())
        .expect("first");
    assert_eq!(answered.gate.status, WorkflowStepStatus::Completed);
    let answer = answered.gate.answer.expect("an answer");
    assert_eq!(answer.decision, GateDecision::Approve);
    assert_eq!(answer.by.as_deref(), Some("ann"));

    let second = AnswerGate::reject().with_feedback("no");
    let refused = refusal(ops.answer_gate(&run, &gate, &second, "bob", now()));
    assert_eq!(refused.code, RefusalCode::GateNotWaiting);
    assert_eq!(refused.status.as_deref(), Some("completed"));

    let row = s.step(&run, &gate);
    assert_eq!(row.status, WorkflowStepStatus::Completed);
    assert_eq!(row.gate_approved_by.as_deref(), Some("ann"));
    assert_eq!(row.gate_feedback.as_deref(), Some("good"));
}

fn an_answer_for_a_step_of_another_run_changes_nothing(open: Open) {
    let s = open();
    let ops = s.ops();
    let mine = s.run();
    let mine_gate = s.gate(&mine);
    let other = s.run();
    let other_gate = s.gate(&other);

    let refused =
        refusal(ops.answer_gate(&mine, &other_gate, &AnswerGate::approve(), "ann", now()));
    assert_eq!(refused.code, RefusalCode::GateOfOtherRun);

    for (run, gate) in [(&mine, &mine_gate), (&other, &other_gate)] {
        let row = s.step(run, gate);
        assert_eq!(row.status, WorkflowStepStatus::Waiting);
        assert!(row.gate_approved_by.is_none());
    }
}

fn an_answer_for_an_earlier_gate_changes_nothing(open: Open) {
    let s = open();
    let ops = s.ops();
    let run = s.run();
    let earlier = s.gate(&run);
    ops.answer_gate(
        &run,
        &earlier,
        &AnswerGate::reject().with_feedback("again"),
        "ann",
        now(),
    )
    .expect("the first round");
    let later = s.gate(&run);

    let refused = refusal(ops.answer_gate(&run, &earlier, &AnswerGate::approve(), "bob", now()));
    assert_eq!(refused.code, RefusalCode::GateNotWaiting);
    assert_eq!(refused.status.as_deref(), Some("failed"));

    let row = s.step(&run, &later);
    assert_eq!(row.status, WorkflowStepStatus::Waiting);
    assert!(row.gate_approved_by.is_none());

    // The later round shows the earlier answer as feedback so far.
    let view = ops.gate(&run, &later).expect("the later gate");
    assert_eq!(view.earlier.len(), 1);
    assert_eq!(view.earlier[0].decision, GateDecision::Reject);
    assert_eq!(view.earlier[0].by.as_deref(), Some("ann"));
    assert_eq!(view.earlier[0].feedback.as_deref(), Some("again"));
}

fn a_step_waiting_for_a_pool_place_is_no_gate(open: Open) {
    let s = open();
    let ops = s.ops();
    let run = s.run();
    let step = s.waiting_step(&run, "build", None);

    let refused = refusal(ops.answer_gate(&run, &step, &AnswerGate::approve(), "ann", now()));
    assert_eq!(refused.code, RefusalCode::GateNotFound);
    let row = s.step(&run, &step);
    assert_eq!(row.status, WorkflowStepStatus::Waiting);
    assert!(row.gate_approved_by.is_none());
    assert_eq!(
        refusal(ops.gate(&run, &step)).code,
        RefusalCode::GateNotFound
    );
}

fn selections_must_be_the_gates_options(open: Open) {
    let s = open();
    let ops = s.ops();
    let run = s.run();
    let gate = s.waiting_step(&run, "pick", Some(person_gate(vec!["a", "b"])));

    let unknown = AnswerGate::approve().with_selections(["c".to_string()]);
    let refused = refusal(ops.answer_gate(&run, &gate, &unknown, "ann", now()));
    assert_eq!(refused.code, RefusalCode::UnknownSelection);
    let rejected = AnswerGate::reject().with_selections(["a".to_string()]);
    let refused = refusal(ops.answer_gate(&run, &gate, &rejected, "ann", now()));
    assert_eq!(refused.code, RefusalCode::UnknownSelection);
    assert_eq!(s.step(&run, &gate).status, WorkflowStepStatus::Waiting);

    let plain = s.gate(&run);
    let refused = refusal(ops.answer_gate(
        &run,
        &plain,
        &AnswerGate::approve().with_selections(["a".to_string()]),
        "ann",
        now(),
    ));
    assert_eq!(refused.code, RefusalCode::UnknownSelection);

    let chosen = AnswerGate::approve().with_selections(["b".to_string()]);
    let answered = ops
        .answer_gate(&run, &gate, &chosen, "ann", now())
        .expect("answered");
    assert_eq!(answered.gate.answer.expect("an answer").selections, ["b"]);
}

fn an_answer_needs_a_step_and_a_run(open: Open) {
    let s = open();
    let ops = s.ops();
    let run = s.run();
    let refused = refusal(ops.answer_gate(&run, " ", &AnswerGate::approve(), "ann", now()));
    assert_eq!(refused.code, RefusalCode::StepIdMissing);
    let refused = refusal(ops.answer_gate(
        "01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "s",
        &AnswerGate::approve(),
        "ann",
        now(),
    ));
    assert_eq!(refused.code, RefusalCode::RunNotFound);
    let refused = refusal(ops.answer_gate(&run, "missing", &AnswerGate::approve(), "ann", now()));
    assert_eq!(refused.code, RefusalCode::GateNotFound);
}

fn a_gate_a_resolver_decides_is_not_answered(open: Open) {
    let s = open();
    let ops = s.ops();
    let run = s.run();
    for kind in [GateKind::PrChecks, GateKind::PrApproval] {
        let gate = s.resolver_gate(&run, kind);
        for answer in [AnswerGate::approve(), AnswerGate::reject()] {
            let refused = refusal(ops.answer_gate(&run, &gate, &answer, "ann", now()));
            assert_eq!(refused.code, RefusalCode::GateNotForPerson);
        }
        let row = s.step(&run, &gate);
        assert_eq!(row.status, WorkflowStepStatus::Waiting);
        assert!(row.gate_approved_by.is_none());
    }
}

/// Whether the engine reads `state` as the decision `decision`.
fn is_decision(state: &GateApprovalState, decision: GateDecision) -> bool {
    match decision {
        GateDecision::Approve => matches!(state, GateApprovalState::Approved { .. }),
        GateDecision::Reject => matches!(state, GateApprovalState::Rejected { .. }),
    }
}

/// With the opt-in, a person's answer to a resolver gate is stored as a person's gate's is,
/// so the engine, which reads `get_gate_approval`, goes on from it or fails the gate.
fn a_person_answers_a_resolver_gate_when_allowed(open: Open) {
    let s = open();
    for kind in [GateKind::PrChecks, GateKind::PrApproval] {
        for allowed in [
            ResolverGateAnswers::All,
            ResolverGateAnswers::only([kind.clone()]),
        ] {
            let ops = s.ops().with_person_answers(allowed.clone());
            for decision in [GateDecision::Approve, GateDecision::Reject] {
                let answer = match decision {
                    GateDecision::Approve => AnswerGate::approve(),
                    GateDecision::Reject => AnswerGate::reject(),
                }
                .with_feedback("flaky");

                // A person's gate, answered the same way in the same store.
                let person_run = s.run();
                let person = s.gate(&person_run);
                let expected = ops
                    .answer_gate(&person_run, &person, &answer, "ann", now())
                    .expect("a person's gate");

                let run = s.run();
                let gate = s.resolver_gate(&run, kind.clone());
                let answered = ops
                    .answer_gate(&run, &gate, &answer, "ann", now())
                    .unwrap_or_else(|e| panic!("{kind} with {allowed:?}: {e:?}"));
                assert_eq!(answered.gate.status, expected.gate.status, "{kind}");
                assert_eq!(answered.run.status, expected.run.status, "{kind}");
                assert_eq!(answered.next, expected.next, "{kind}");
                let view = answered.gate.answer.expect("an answer");
                assert_eq!(view.decision, decision);
                assert_eq!(view.by.as_deref(), Some("ann"));

                let row = s.step(&run, &gate);
                assert_eq!(row.status, s.step(&person_run, &person).status);
                assert_eq!(row.gate_approved_by.as_deref(), Some("ann"));
                assert_eq!(row.gate_feedback.as_deref(), Some("flaky"));
                let state = s.runs.get_gate_approval(&gate).expect("get_gate_approval");
                assert!(is_decision(&state, decision), "{kind}: {state:?}");
            }
        }
    }
}

fn a_resolver_gate_not_named_is_refused(open: Open) {
    let s = open();
    let ops = s
        .ops()
        .with_person_answers(ResolverGateAnswers::only([GateKind::PrChecks]));
    let run = s.run();
    let gate = s.resolver_gate(&run, GateKind::PrApproval);
    for answer in [AnswerGate::approve(), AnswerGate::reject()] {
        let refused = refusal(ops.answer_gate(&run, &gate, &answer, "ann", now()));
        assert_eq!(refused.code, RefusalCode::GateNotForPerson);
    }
    let row = s.step(&run, &gate);
    assert_eq!(row.status, WorkflowStepStatus::Waiting);
    assert!(row.gate_approved_by.is_none());
    assert!(matches!(
        s.runs.get_gate_approval(&gate).expect("get_gate_approval"),
        GateApprovalState::Pending
    ));
}

/// A person answers first: a second person's answer is refused, and the resolver's own
/// write, as the engine makes it, is ignored. The first answer is kept.
fn a_second_answer_to_an_allowed_resolver_gate_changes_nothing(open: Open) {
    let s = open();
    let ops = s.ops().with_person_answers(ResolverGateAnswers::All);
    let kind = GateKind::PrChecks;
    let resolver = gate_resolver_actor(&kind);
    let run = s.run();
    let gate = s.resolver_gate(&run, kind);
    let first = ops
        .answer_gate(
            &run,
            &gate,
            &AnswerGate::approve().with_feedback("flaky"),
            "ann",
            now(),
        )
        .expect("the first answer");
    let status = first.gate.status.clone();

    let refused = refusal(ops.answer_gate(&run, &gate, &AnswerGate::reject(), "bob", now()));
    assert_eq!(refused.code, RefusalCode::GateNotWaiting);
    assert_eq!(refused.status.as_deref(), Some(status.to_string().as_str()));

    let written = s
        .runs
        .reject_gate(&run, &gate, &resolver, Some("red"), now())
        .expect("reject_gate");
    assert_eq!(
        written,
        GateAnswer::NotWaiting {
            status: status.clone()
        }
    );
    let written = s
        .runs
        .approve_gate(&run, &gate, &resolver, None, None, now())
        .expect("approve_gate");
    assert_eq!(
        written,
        GateAnswer::NotWaiting {
            status: status.clone()
        }
    );

    let row = s.step(&run, &gate);
    assert_eq!(row.status, status);
    assert_eq!(row.gate_approved_by.as_deref(), Some("ann"));
    assert_eq!(row.gate_feedback.as_deref(), Some("flaky"));
    assert!(matches!(
        s.runs.get_gate_approval(&gate).expect("get_gate_approval"),
        GateApprovalState::Approved { .. }
    ));
}

/// The resolver's decision is stored first: a person's answer is refused and changes
/// nothing.
fn a_person_answer_after_the_resolvers_changes_nothing(open: Open) {
    let s = open();
    let ops = s.ops().with_person_answers(ResolverGateAnswers::All);
    let kind = GateKind::PrChecks;
    let resolver = gate_resolver_actor(&kind);
    let run = s.run();
    let gate = s.resolver_gate(&run, kind);
    let written = s
        .runs
        .reject_gate(&run, &gate, &resolver, Some("red"), now())
        .expect("reject_gate");
    assert_eq!(written, GateAnswer::Recorded);
    let status = s.step(&run, &gate).status;

    for answer in [AnswerGate::approve(), AnswerGate::reject()] {
        let refused = refusal(ops.answer_gate(&run, &gate, &answer, "ann", now()));
        assert_eq!(refused.code, RefusalCode::GateNotWaiting);
        assert_eq!(refused.status.as_deref(), Some(status.to_string().as_str()));
    }

    let row = s.step(&run, &gate);
    assert_eq!(row.status, status);
    assert_eq!(row.gate_approved_by.as_deref(), Some(resolver.as_str()));
    assert_eq!(row.gate_feedback.as_deref(), Some("red"));
    assert!(matches!(
        s.runs.get_gate_approval(&gate).expect("get_gate_approval"),
        GateApprovalState::Rejected { .. }
    ));
}

/// A resolver gate waits for its resolver: a person may answer it, but isn't asked to.
fn an_allowed_resolver_gate_is_not_listed_as_needing_a_person(open: Open) {
    let s = open();
    let ops = s.ops().with_person_answers(ResolverGateAnswers::All);
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Waiting);
    let checks = s.resolver_gate(&run, GateKind::PrChecks);
    let person = s.gate(&run);

    let tasks = ops.needs_person(now()).expect("needs_person").tasks;
    let listed: Vec<_> = tasks
        .iter()
        .filter_map(|task| task.gate.as_ref())
        .map(|gate| gate.step_id.clone())
        .collect();
    assert_eq!(listed, [person], "{tasks:?}");
    assert!(!listed.contains(&checks));
}

fn a_listed_run_is_held_while_its_lease_lasts(open: Open) {
    let s = open();
    let ops = s.ops();
    let parent = s.run();
    let held = s.run_under(Some(&parent));
    s.lease(&held, now(), 3600);
    let lapsed = s.run_under(Some(&parent));
    s.lease(&lapsed, now() - Duration::hours(2), 60);

    let listed = ops.list(&RunQuery::new(), now()).expect("list").runs;
    let children = ops.get(&parent, now()).expect("get").children;
    for views in [listed, children] {
        let is_held = |id: &str| views.iter().find(|r| r.id == id).expect("listed").held;
        assert!(is_held(&held));
        assert!(!is_held(&lapsed));
    }
}

fn a_gate_is_read_while_it_waits(open: Open) {
    let s = open();
    let ops = s.ops();
    let run = s.run();
    let gate = s.waiting_step(&run, "pick", Some(person_gate(vec!["a"])));

    let view = ops.gate(&run, &gate).expect("the gate");
    assert_eq!(view.run_id, run);
    assert_eq!(view.prompt.as_deref(), Some("Ship it?"));
    assert_eq!(view.options[0].value, "a");
    assert_eq!(view.options[0].label, "A");
    assert!(view.answer.is_none());

    ops.answer_gate(&run, &gate, &AnswerGate::approve(), "ann", now())
        .expect("answered");
    let refused = refusal(ops.gate(&run, &gate));
    assert_eq!(refused.code, RefusalCode::GateNotWaiting);
    assert_eq!(refused.status.as_deref(), Some("completed"));
}

fn the_answer_says_what_the_run_waits_for_next(open: Open) {
    let s = open();
    let ops = s.ops_with_queue();
    let run = s.run();
    let child = s.run_under(Some(&run));
    s.set_status(&child, WorkflowRunStatus::Waiting);
    let first = s.gate(&run);
    let second = s.gate(&child);

    // Another gate of the tree still waits.
    let answered = ops
        .answer_gate(&run, &first, &AnswerGate::approve(), "ann", now())
        .expect("answered");
    assert_eq!(
        answered.next,
        NextWait::Gate {
            run_id: child.clone(),
            step_id: second.clone(),
        }
    );

    // The tree's item, with no runner live.
    s.item_running(1, &run);
    let answered = ops
        .answer_gate(&child, &second, &AnswerGate::approve(), "ann", now())
        .expect("answered");
    assert_eq!(answered.next, NextWait::RunnerStopped);

    // Queued and not held, with a runner live.
    s.live_runner();
    let queued = s.run();
    let gate = s.gate(&queued);
    s.item_running(2, &queued);
    let answered = ops
        .answer_gate(&queued, &gate, &AnswerGate::approve(), "ann", now())
        .expect("answered");
    assert_eq!(answered.next, NextWait::Runner);

    // An engine holds it.
    let held = s.run();
    let gate = s.gate(&held);
    s.lease(&held, now(), 3600);
    let answered = ops
        .answer_gate(&held, &gate, &AnswerGate::approve(), "ann", now())
        .expect("answered");
    assert_eq!(answered.next, NextWait::Engine);
}

fn a_run_nothing_will_continue_waits_for_its_host(open: Open) {
    let s = open();
    // A runner is live, but has no item for either run.
    s.live_runner();
    for ops in [s.ops(), s.ops_with_queue()] {
        let run = s.run();
        let gate = s.gate(&run);
        let answered = ops
            .answer_gate(&run, &gate, &AnswerGate::approve(), "ann", now())
            .expect("answered");
        assert_eq!(answered.next, NextWait::Host);
    }
}

// ---------------------------------------------------------------------------------------
// Cancel

fn a_cancel_leaves_a_run_a_live_engine_holds(open: Open) {
    let s = open();
    let ops = s.ops();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Running);
    let generation = s.lease(&run, now(), 3600);

    let cancelled = ops.cancel(&run, "not needed", now()).expect("cancel");
    // Its engine ends it at its next step boundary or gate poll.
    assert_eq!(cancelled.run.status, WorkflowRunStatus::Cancelling);
    assert!(cancelled.run.held);
    assert!(!cancelled.runner_live);
    let stored = s.runs.get_run(&run).expect("get_run").expect("run");
    assert_eq!(stored.error.as_deref(), Some("not needed"));
    assert_eq!(stored.owner_token.as_deref(), Some(TOKEN));
    assert_eq!(stored.generation, generation);
    assert!(s.runs.is_run_cancelled(&run).expect("is_run_cancelled"));
}

fn a_cancel_ends_a_run_whose_engine_died(open: Open) {
    let s = open();
    let ops = s.ops();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Running);
    s.lease(&run, now() - Duration::hours(2), 60);
    let child = s.run_under(Some(&run));
    s.set_status(&child, WorkflowRunStatus::Running);
    s.lease(&child, now() - Duration::hours(2), 60);

    let cancelled = ops.cancel(&run, "stuck", now()).expect("cancel");
    assert_eq!(cancelled.run.status, WorkflowRunStatus::Cancelled);
    assert_eq!(cancelled.run.error.as_deref(), Some("stuck"));
    assert_eq!(s.status(&child), WorkflowRunStatus::Cancelled);
}

fn a_cancel_ends_a_run_waiting_at_a_gate_with_no_engine(open: Open) {
    let s = open();
    let ops = s.ops();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Waiting);
    let gate = s.gate(&run);
    let child = s.run_under(Some(&run));
    s.set_status(&child, WorkflowRunStatus::Waiting);
    let child_gate = s.gate(&child);

    let cancelled = ops.cancel(&run, "dropped", now()).expect("cancel");
    assert_eq!(cancelled.run.status, WorkflowRunStatus::Cancelled);
    assert_eq!(s.step(&run, &gate).status, WorkflowStepStatus::Failed);
    assert_eq!(s.status(&child), WorkflowRunStatus::Cancelled);
    assert_eq!(
        s.step(&child, &child_gate).status,
        WorkflowStepStatus::Failed
    );
    // Nothing is left to answer.
    let refused = refusal(ops.answer_gate(&run, &gate, &AnswerGate::approve(), "ann", now()));
    assert_eq!(refused.code, RefusalCode::GateNotWaiting);
}

fn a_cancel_ends_a_suspended_run_and_frees_its_places(open: Open) {
    let s = open();
    let ops = s.ops();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Waiting);
    let child = s.run_under(Some(&run));
    s.set_status(&child, WorkflowRunStatus::Waiting);
    // The run holds the agent place; its child waits in the merge pool's line behind
    // another run.
    let agent = PoolKey::new("agent");
    let merge = PoolKey::new("merge");
    s.pools
        .acquire(
            &agent,
            &Holder::run(&run, "build"),
            0,
            Duration::hours(1),
            now(),
        )
        .expect("acquire")
        .expect("granted");
    s.pools
        .acquire(
            &merge,
            &Holder::run("someone-else", "merge"),
            0,
            Duration::hours(1),
            now(),
        )
        .expect("acquire")
        .expect("granted");
    s.pools
        .join(&merge, &Holder::run(&child, "merge"), 0, None, now())
        .expect("join");

    let cancelled = ops.cancel(&run, "no longer wanted", now()).expect("cancel");
    assert_eq!(cancelled.run.status, WorkflowRunStatus::Cancelled);
    assert_eq!(s.status(&child), WorkflowRunStatus::Cancelled);

    let statuses = s.pools.status(now()).expect("status");
    let ours = |holder: &Holder| holder.id() == run || holder.id() == child;
    for pool in &statuses {
        assert!(!pool.places.iter().any(|p| ours(&p.holder)), "{pool:?}");
        assert!(!pool.waiters.iter().any(|w| ours(&w.holder)), "{pool:?}");
    }
    let merge_status = statuses.iter().find(|p| p.pool == merge).expect("merge");
    assert_eq!(
        merge_status.places.len(),
        1,
        "the other run keeps its place"
    );
}

fn a_live_runner_is_left_to_finish_a_cancel(open: Open) {
    let s = open();
    let ops = s.ops_with_queue();
    s.live_runner();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Waiting);

    let cancelled = ops.cancel(&run, "dropped", now()).expect("cancel");
    assert!(cancelled.runner_live);
    assert_eq!(cancelled.run.status, WorkflowRunStatus::Cancelling);
}

fn a_cancel_of_an_ended_run_is_refused(open: Open) {
    let s = open();
    let ops = s.ops();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Completed);

    let refused = refusal(ops.cancel(&run, "late", now()));
    assert_eq!(refused.code, RefusalCode::RunEnded);
    assert_eq!(refused.status.as_deref(), Some("completed"));
    assert_eq!(s.status(&run), WorkflowRunStatus::Completed);
    let refused = refusal(ops.cancel("01ARZ3NDEKTSV4RRFFQ69G5FAV", "x", now()));
    assert_eq!(refused.code, RefusalCode::RunNotFound);
}

// ---------------------------------------------------------------------------------------
// Cancel of a run the host plans to resume

/// Something a fake does inside one of its calls, to play what happens meanwhile.
type Meanwhile = Box<dyn FnOnce() + Send>;

/// A host's planned resume: it answers `is_planned` with `planned`, records each call with
/// the run's status in the store at that moment, and plays `on_ask` or `on_drop` inside a
/// call.
#[derive(Clone)]
struct Plans(Arc<PlansState>);

struct PlansState {
    runs: Arc<dyn WorkflowPersistence>,
    planned: bool,
    drop_fails: bool,
    /// The runs `is_planned` was asked about.
    asked: Mutex<Vec<String>>,
    /// The runs `drop_plan` was called with: the id, the status it was given and the
    /// status in the store during the call.
    dropped: Mutex<Vec<(String, WorkflowRunStatus, WorkflowRunStatus)>>,
    on_ask: Mutex<Option<Meanwhile>>,
    on_drop: Mutex<Option<Meanwhile>>,
}

impl Plans {
    fn new(s: &Setup, planned: bool) -> Self {
        Self(Arc::new(PlansState {
            runs: Arc::clone(&s.runs),
            planned,
            drop_fails: false,
            asked: Mutex::default(),
            dropped: Mutex::default(),
            on_ask: Mutex::default(),
            on_drop: Mutex::default(),
        }))
    }

    /// Plans whose `drop_plan` fails.
    fn failing_to_drop(s: &Setup) -> Self {
        let plans = Self::new(s, true);
        let Ok(mut state) = Arc::try_unwrap(plans.0) else {
            unreachable!("a new fake has one owner");
        };
        state.drop_fails = true;
        Self(Arc::new(state))
    }

    fn on_ask(&self, meanwhile: impl FnOnce() + Send + 'static) {
        *self.0.on_ask.lock().expect("the hook") = Some(Box::new(meanwhile));
    }

    fn on_drop(&self, meanwhile: impl FnOnce() + Send + 'static) {
        *self.0.on_drop.lock().expect("the hook") = Some(Box::new(meanwhile));
    }

    fn asked(&self) -> Vec<String> {
        self.0.asked.lock().expect("the record").clone()
    }

    fn dropped(&self) -> Vec<(String, WorkflowRunStatus, WorkflowRunStatus)> {
        self.0.dropped.lock().expect("the record").clone()
    }

    fn play(hook: &Mutex<Option<Meanwhile>>) {
        let meanwhile = hook.lock().expect("the hook").take();
        if let Some(meanwhile) = meanwhile {
            meanwhile();
        }
    }
}

impl PlannedResume for Plans {
    fn is_planned(&self, run: &WorkflowRun, _now: DateTime<Utc>) -> Result<bool, OpError> {
        self.0
            .asked
            .lock()
            .expect("the record")
            .push(run.id.clone());
        Self::play(&self.0.on_ask);
        Ok(self.0.planned)
    }

    fn drop_plan(&self, run: &WorkflowRun, _now: DateTime<Utc>) -> Result<(), OpError> {
        let stored = self
            .0
            .runs
            .get_run(&run.id)
            .expect("get_run")
            .expect("the run")
            .status;
        self.0.dropped.lock().expect("the record").push((
            run.id.clone(),
            run.status.clone(),
            stored,
        ));
        Self::play(&self.0.on_drop);
        if self.0.drop_fails {
            return Err(OpError::failed("the waiting process is gone"));
        }
        Ok(())
    }
}

impl Setup {
    /// A root run that ended with `status` and that no engine holds.
    fn ended_run(&self, status: WorkflowRunStatus) -> String {
        let run = self.run();
        self.set_status(&run, status);
        run
    }

    /// The operations with `plans` as the host's planned resume.
    fn ops_planning(&self, plans: &Plans) -> RunOps {
        self.ops().with_planned_resume(plans.clone())
    }
}

/// Play `FlowEngine::resume` of `run` as far as the store goes: read it, take its lease and
/// reopen it. Returns whether it would run.
fn play_resume(runs: &dyn WorkflowPersistence, run: &str, at: DateTime<Utc>) -> bool {
    let stored = runs.get_run(run).expect("get_run").expect("the run");
    if !stored.status.is_resumable() {
        return false;
    }
    let Some(generation) = runs
        .acquire_lease(run, "resume-engine", 3600, at)
        .expect("acquire_lease")
    else {
        return false;
    };
    runs.reopen_ended_run_at(run, "resume-engine", generation, at)
        .expect("reopen_ended_run_at")
}

fn a_cancel_ends_a_failed_run_with_a_planned_resume(open: Open) {
    for ended in [WorkflowRunStatus::Failed, WorkflowRunStatus::Stopped] {
        let s = open();
        let plans = Plans::new(&s, true);
        let (ops, resumes) = resuming(s.ops_planning(&plans));
        let run = s.ended_run(ended.clone());
        let gate = s.gate(&run);

        let cancelled = ops.cancel(&run, "the limit won't reset in time", now());
        let cancelled = cancelled.expect("cancel");
        assert_eq!(
            cancelled.run.status,
            WorkflowRunStatus::Cancelled,
            "{ended}"
        );
        assert_eq!(
            cancelled.run.error.as_deref(),
            Some("the limit won't reset in time")
        );
        assert!(!cancelled.run.held);
        assert_eq!(s.status(&run), WorkflowRunStatus::Cancelled);
        assert!(s.runs.is_run_cancelled(&run).expect("is_run_cancelled"));
        assert_eq!(s.step(&run, &gate).status, WorkflowStepStatus::Failed);

        assert_eq!(
            plans.asked(),
            vec![run.clone()],
            "asked once, about the run"
        );
        // The host's second call came after the write: the store had the run cancelled.
        assert_eq!(
            plans.dropped(),
            vec![(
                run.clone(),
                WorkflowRunStatus::Cancelled,
                WorkflowRunStatus::Cancelled
            )],
            "{ended}"
        );

        // The run doesn't come back.
        let refused = refusal(ops.resume(&run, &ResumeRun::default(), now()));
        assert_eq!(refused.code, RefusalCode::RunEnded);
        assert!(calls(&resumes).is_empty());
    }
}

fn an_empty_reason_cancels_a_planned_resume_as_a_person(open: Open) {
    let s = open();
    let plans = Plans::new(&s, true);
    let run = s.ended_run(WorkflowRunStatus::Failed);
    let cancelled = s
        .ops_planning(&plans)
        .cancel(&run, "  ", now())
        .expect("cancel");
    assert_eq!(cancelled.run.status, WorkflowRunStatus::Cancelled);
    assert_eq!(
        cancelled.run.error.as_deref(),
        Some("cancelled by a person")
    );
}

fn an_error_dropping_the_plan_leaves_the_cancel(open: Open) {
    let s = open();
    let plans = Plans::failing_to_drop(&s);
    let run = s.ended_run(WorkflowRunStatus::Failed);

    let cancelled = s.ops_planning(&plans).cancel(&run, "dropped", now());
    let cancelled = cancelled.expect("the cancel stands");
    assert_eq!(cancelled.run.status, WorkflowRunStatus::Cancelled);
    assert_eq!(plans.dropped().len(), 1);
    assert_eq!(s.status(&run), WorkflowRunStatus::Cancelled);
}

fn a_cancel_stored_first_refuses_the_resume(open: Open) {
    let s = open();
    let plans = Plans::new(&s, true);
    let run = s.ended_run(WorkflowRunStatus::Failed);
    // The host's plan fires after the cancel is stored and before the plan is dropped.
    let runs = Arc::clone(&s.runs);
    let id = run.clone();
    let resumed = Arc::new(Mutex::new(None));
    let record = Arc::clone(&resumed);
    plans.on_drop(move || {
        let stored = runs.get_run(&id).expect("get_run").expect("the run");
        assert!(
            !stored.status.is_resumable(),
            "the engine refuses a cancelled run"
        );
        // A resume that read the run before the cancel, and takes the lease after it.
        let generation = runs
            .acquire_lease(&id, "resume-engine", 3600, now())
            .expect("acquire_lease")
            .expect("the lease is free");
        let reopened = runs
            .reopen_ended_run_at(&id, "resume-engine", generation, now())
            .expect("reopen_ended_run_at");
        *record.lock().expect("the record") = Some(reopened);
    });

    let cancelled = s.ops_planning(&plans).cancel(&run, "dropped", now());
    let cancelled = cancelled.expect("cancel");
    assert_eq!(cancelled.run.status, WorkflowRunStatus::Cancelled);
    assert_eq!(
        *resumed.lock().expect("the record"),
        Some(false),
        "the resume doesn't reopen a cancelled run"
    );
    assert_eq!(s.status(&run), WorkflowRunStatus::Cancelled);
    assert!(
        !play_resume(s.runs.as_ref(), &run, now()),
        "nor does a later one"
    );
    assert_eq!(s.status(&run), WorkflowRunStatus::Cancelled);
}

fn a_resume_that_takes_the_lease_first_is_cancelled_under_way(open: Open) {
    let s = open();
    let plans = Plans::new(&s, true);
    let run = s.ended_run(WorkflowRunStatus::Failed);
    // The host's plan fires while the cancel asks about it.
    let runs = Arc::clone(&s.runs);
    let id = run.clone();
    plans.on_ask(move || assert!(play_resume(runs.as_ref(), &id, now()), "the resume runs"));

    let cancelled = s.ops_planning(&plans).cancel(&run, "dropped", now());
    let cancelled = cancelled.expect("a cancel, not a refusal");
    // The resumed run's engine ends it at its next step boundary or gate poll.
    assert_eq!(cancelled.run.status, WorkflowRunStatus::Cancelling);
    assert!(cancelled.run.held);
    assert_eq!(cancelled.run.error.as_deref(), Some("dropped"));
    assert!(s.runs.is_run_cancelled(&run).expect("is_run_cancelled"));
    assert!(plans.dropped().is_empty(), "the plan already fired");
}

fn a_resume_between_its_lease_and_its_reopen_is_waited_for(open: Open) {
    let s = open();
    let plans = Plans::new(&s, true);
    let run = s.ended_run(WorkflowRunStatus::Failed);
    // The resume has taken the lease while the cancel asks, and reopens the run a moment
    // later.
    let runs = Arc::clone(&s.runs);
    let id = run.clone();
    let reopen = Arc::new(Mutex::new(None));
    let handle = Arc::clone(&reopen);
    plans.on_ask(move || {
        let generation = runs
            .acquire_lease(&id, "resume-engine", 3600, now())
            .expect("acquire_lease")
            .expect("the lease is free");
        let thread = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(100));
            assert!(runs
                .reopen_ended_run_at(&id, "resume-engine", generation, now())
                .expect("reopen_ended_run_at"));
        });
        *handle.lock().expect("the handle") = Some(thread);
    });

    let cancelled = s.ops_planning(&plans).cancel(&run, "dropped", now());
    let cancelled = cancelled.expect("a cancel, not a refusal");
    reopen
        .lock()
        .expect("the handle")
        .take()
        .expect("the resume started")
        .join()
        .expect("the resume reopened the run");
    assert_eq!(cancelled.run.status, WorkflowRunStatus::Cancelling);
    assert!(cancelled.run.held);
    assert!(plans.dropped().is_empty());
}

fn a_failed_run_an_engine_holds_without_reopening_is_refused_meanwhile(open: Open) {
    let s = open();
    let plans = Plans::new(&s, true);
    let run = s.ended_run(WorkflowRunStatus::Failed);
    s.lease(&run, now(), 3600);

    let refused = refusal(s.ops_planning(&plans).cancel(&run, "dropped", now()));
    assert_eq!(refused.code, RefusalCode::ChangedMeanwhile);
    assert_eq!(s.status(&run), WorkflowRunStatus::Failed);
    assert!(plans.dropped().is_empty());
}

fn a_failed_run_with_no_planned_resume_is_refused(open: Open) {
    let s = open();
    let plans = Plans::new(&s, false);
    let run = s.ended_run(WorkflowRunStatus::Failed);

    let refused = refusal(s.ops_planning(&plans).cancel(&run, "late", now()));
    assert_eq!(refused.code, RefusalCode::RunEnded);
    assert_eq!(refused.status.as_deref(), Some("failed"));
    assert_eq!(plans.asked(), vec![run.clone()]);
    assert!(plans.dropped().is_empty());
    assert_eq!(s.status(&run), WorkflowRunStatus::Failed);

    // Without the hook, as before.
    let refused = refusal(s.ops().cancel(&run, "late", now()));
    assert_eq!(refused.code, RefusalCode::RunEnded);
    assert_eq!(refused.status.as_deref(), Some("failed"));
    assert_eq!(s.status(&run), WorkflowRunStatus::Failed);
}

fn a_completed_run_is_refused_without_asking(open: Open) {
    let s = open();
    let plans = Plans::new(&s, true);
    let ops = s.ops_planning(&plans);
    for ended in [WorkflowRunStatus::Completed, WorkflowRunStatus::Cancelled] {
        let run = s.ended_run(ended.clone());
        let refused = refusal(ops.cancel(&run, "late", now()));
        assert_eq!(refused.code, RefusalCode::RunEnded);
        assert_eq!(refused.status.as_deref(), Some(ended.to_string().as_str()));
        assert_eq!(s.status(&run), ended);
    }
    assert!(plans.asked().is_empty(), "no ended run is asked about");
    assert!(plans.dropped().is_empty());
}

fn a_failed_child_keeps_todays_answer(open: Open) {
    let s = open();
    let plans = Plans::new(&s, true);
    let root = s.ended_run(WorkflowRunStatus::Failed);
    let child = s.run_under(Some(&root));
    s.set_status(&child, WorkflowRunStatus::Failed);

    let refused = refusal(s.ops_planning(&plans).cancel(&child, "late", now()));
    assert_eq!(refused.code, RefusalCode::RunEnded);
    assert_eq!(refused.status.as_deref(), Some("failed"));
    assert!(plans.asked().is_empty(), "the plan is the root's");
    assert_eq!(s.status(&child), WorkflowRunStatus::Failed);
    assert_eq!(s.status(&root), WorkflowRunStatus::Failed);
}

/// The queue host of [`a_queued_run_cancelled_with_a_planned_resume_ends_as_one_under_way`]:
/// it starts and resumes nothing.
struct Engines(Phases);

impl QueueHost<Ticket> for Engines {
    fn describe(&self, item: &QueueItem<Ticket>) -> ItemLabel {
        ItemLabel {
            title: format!("#{}", item.payload.number),
            reference: None,
        }
    }

    fn phases(&self) -> &Phases {
        &self.0
    }

    fn create_run(
        &self,
        _item: &QueueItem<Ticket>,
        _phase: &PhaseDef,
        _launch: &PhaseLaunch,
    ) -> Result<String, QueueError> {
        Err(QueueError::host("this test starts no run"))
    }

    fn start_run(
        &self,
        _item: &QueueItem<Ticket>,
        _phase: &PhaseDef,
        _run_id: &str,
        _start: &RunStart,
    ) -> Result<(), QueueError> {
        Ok(())
    }

    fn resume_run(&self, _run_id: &str, _resume: &RunResume) -> Result<(), QueueError> {
        Ok(())
    }
}

/// What a poll left of `item`, with its run's id taken out.
fn outcome(s: &Setup, item: &StoredItem, run: &str) -> String {
    let item = s.queue.get(&item.id).expect("get").expect("the item");
    serde_json::to_string(&(
        &item.phase,
        &item.park,
        &item.attempts,
        item.claim.is_some(),
    ))
    .expect("the outcome as JSON")
    .replace(run, "RUN")
}

fn a_queued_run_cancelled_with_a_planned_resume_ends_as_one_under_way(open: Open) {
    let s = open();
    let stores = RunnerStores {
        queue: Arc::clone(&s.queue),
        runner: Arc::clone(&s.runner),
        pools: Arc::clone(&s.pools),
        runs: Arc::clone(&s.runs),
    };
    let config = RunnerConfig {
        max_rounds: 1,
        ..RunnerConfig::default()
    };
    let runner: Runner<Ticket, Engines> = Runner::start(
        stores,
        Arc::new(Engines(phases())),
        RunnerInfo::new("test host"),
        config,
        now(),
    )
    .expect("the runner starts");
    let plans = Plans::new(&s, true);
    let ops = s.ops_with_queue().with_planned_resume(plans.clone());

    // Item 1's run is under way, its engine gone.
    let under_way = s.run();
    s.set_status(&under_way, WorkflowRunStatus::Running);
    s.lease(&under_way, now() - Duration::hours(2), 60);
    let first = s.item_running(1, &under_way);
    // Item 2's run failed on a usage limit since the runner's last poll, and its host
    // plans to resume it.
    let failed = s.ended_run(WorkflowRunStatus::Failed);
    let second = s.item_running(2, &failed);

    let cancelled = ops.cancel(&under_way, "dropped", now()).expect("cancel");
    assert_eq!(cancelled.run.status, WorkflowRunStatus::Cancelling);
    assert!(cancelled.runner_live);
    let cancelled = ops.cancel(&failed, "dropped", now()).expect("cancel");
    assert_eq!(cancelled.run.status, WorkflowRunStatus::Cancelled);
    assert!(cancelled.runner_live);

    runner.poll_once(now()).expect("poll");

    assert_eq!(s.status(&under_way), WorkflowRunStatus::Cancelled);
    let first_outcome = outcome(&s, &first, &under_way);
    let second_outcome = outcome(&s, &second, &failed);
    assert_eq!(
        second_outcome, first_outcome,
        "the same outcome at the next poll"
    );
}

// ---------------------------------------------------------------------------------------
// Resume

fn resume_outside_the_queue_is_refused(open: Open) {
    let s = open();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Failed);
    let refused = refusal(s.ops().resume(&run, &ResumeRun::default(), now()));
    assert_eq!(refused.code, RefusalCode::RunNotQueued);
    // With a queue, but no item runs it.
    let refused = refusal(
        s.ops_with_queue()
            .resume(&run, &ResumeRun::default(), now()),
    );
    assert_eq!(refused.code, RefusalCode::RunNotQueued);
}

fn resume_of_a_parked_item_retries_it_from_the_run(open: Open) {
    let s = open();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Failed);
    let child = s.run_under(Some(&run));
    s.set_status(&child, WorkflowRunStatus::Failed);
    let item = s.item_running(1, &run);
    s.park_failed(&item, &run, now());

    // Through the child: the tree resumes through its root, the item's run.
    let resumed = s
        .ops_with_queue()
        .resume(&child, &from_step("build"), now())
        .expect("resume");
    let RunResumed::Runner { changed } = resumed else {
        panic!("expected a resume by the runner, got {resumed:?}");
    };
    assert!(changed.item.park.is_none());
    match &changed.item.phase {
        PhaseState::InPhase {
            resume: Some(from), ..
        } => {
            assert_eq!(from.run_id, run);
            assert_eq!(from.step.as_deref(), Some("build"));
        }
        other => panic!("expected a resume, got {other:?}"),
    }
}

fn resume_of_an_item_that_is_not_parked_is_refused(open: Open) {
    let s = open();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Running);
    let item = s.item_running(1, &run);
    let refused = refusal(
        s.ops_with_queue()
            .resume(&run, &ResumeRun::default(), now()),
    );
    assert_eq!(refused.code, RefusalCode::RunNotResumable);
    assert!(refused.ids.iter().any(|id| id.id == item.id.to_string()));
    // A park that offers no resume of the run.
    s.change(&item, |it| {
        let options = vec![RetryOption::RunPhaseAgain];
        it.park_with_options(ParkReason::Held { note: "x".into() }, options, now())
            .expect("park");
    });
    let refused = refusal(
        s.ops_with_queue()
            .resume(&run, &ResumeRun::default(), now()),
    );
    assert_eq!(refused.code, RefusalCode::RunNotResumable);
}

fn a_failed_run_outside_the_queue_reaches_the_hook(open: Open) {
    let s = open();
    let run = s.run();
    s.insert_step(&run, "build");
    s.set_status(&run, WorkflowRunStatus::Failed);
    let (ops, resumes) = s.ops_resuming();
    let request = ResumeRun {
        step: Some("build".into()),
        host: Some(serde_json::json!({ "skip_checks": true })),
    };

    let view = by_host(ops.resume(&run, &request, now()).expect("resume"));
    assert_eq!(view.id, run);
    assert_eq!(view.status, WorkflowRunStatus::Failed);
    let calls = calls(&resumes);
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0.id, run);
    assert_eq!(calls[0].1, request);
}

fn a_stopped_run_outside_the_queue_reaches_the_hook(open: Open) {
    let s = open();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Stopped);
    let (ops, resumes) = s.ops_resuming();

    let view = by_host(
        ops.resume(&run, &ResumeRun::default(), now())
            .expect("resume"),
    );
    assert_eq!(view.status, WorkflowRunStatus::Stopped);
    let calls = calls(&resumes);
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].1, ResumeRun::default());
}

fn a_run_whose_lease_ran_out_reaches_the_hook(open: Open) {
    let s = open();
    // Running, under a lease that ran out an hour ago: its engine is gone.
    let running = s.run();
    s.set_status(&running, WorkflowRunStatus::Running);
    s.lease(&running, now() - Duration::hours(2), 3600);
    // Waiting, with no owner.
    let waiting = s.run();
    s.set_status(&waiting, WorkflowRunStatus::Waiting);
    let (ops, resumes) = s.ops_resuming();

    let anywhere = ResumeRun::default();
    let view = by_host(ops.resume(&running, &anywhere, now()).expect("running"));
    assert!(!view.held);
    let view = by_host(ops.resume(&waiting, &anywhere, now()).expect("waiting"));
    assert_eq!(view.status, WorkflowRunStatus::Waiting);
    let ids: Vec<String> = calls(&resumes).into_iter().map(|(run, _)| run.id).collect();
    assert_eq!(ids, vec![running, waiting]);
}

fn a_held_run_is_refused_as_held(open: Open) {
    let s = open();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Running);
    s.lease(&run, now(), 3600);
    let (ops, resumes) = s.ops_resuming();

    let refused = refusal(ops.resume(&run, &ResumeRun::default(), now()));
    assert_eq!(refused.code, RefusalCode::RunHeld);
    assert_eq!(refused.status.as_deref(), Some("running"));
    assert!(calls(&resumes).is_empty());
}

fn a_cancelling_run_is_not_resumable(open: Open) {
    let s = open();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Running);
    s.set_status(&run, WorkflowRunStatus::Cancelling);
    let (ops, resumes) = s.ops_resuming();

    let refused = refusal(ops.resume(&run, &ResumeRun::default(), now()));
    assert_eq!(refused.code, RefusalCode::RunNotResumable);
    assert!(calls(&resumes).is_empty());
}

fn an_ended_run_is_refused_with_its_status(open: Open) {
    let s = open();
    let (ops, resumes) = s.ops_resuming();
    for (status, text) in [
        (WorkflowRunStatus::Completed, "completed"),
        (WorkflowRunStatus::Cancelled, "cancelled"),
    ] {
        let run = s.run();
        s.set_status(&run, status);
        let refused = refusal(ops.resume(&run, &ResumeRun::default(), now()));
        assert_eq!(refused.code, RefusalCode::RunEnded);
        assert_eq!(refused.status.as_deref(), Some(text));
    }
    assert!(calls(&resumes).is_empty());
}

fn a_step_not_in_the_run_is_refused(open: Open) {
    let s = open();
    let run = s.run();
    s.insert_step(&run, "build");
    s.set_status(&run, WorkflowRunStatus::Failed);
    let (ops, resumes) = s.ops_resuming();

    let refused = refusal(ops.resume(&run, &from_step("deploy"), now()));
    assert_eq!(refused.code, RefusalCode::StepNotFound);
    assert!(refused.ids.iter().any(|id| id.id == "deploy"));
    assert!(calls(&resumes).is_empty());
    // A step the run has passes.
    ops.resume(&run, &from_step("build"), now())
        .expect("resume");
    assert_eq!(calls(&resumes).len(), 1);
}

fn a_host_value_for_a_queued_run_is_refused(open: Open) {
    let s = open();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Failed);
    let item = s.item_running(1, &run);
    let parked = s.park_failed(&item, &run, now());
    let (ops, resumes) = s.ops_with_queue_resuming();
    let request = ResumeRun {
        step: None,
        host: Some(serde_json::json!("anything")),
    };

    let refused = refusal(ops.resume(&run, &request, now()));
    assert_eq!(refused.code, RefusalCode::InvalidRequest);
    assert!(refused.ids.iter().any(|id| id.id == item.id.to_string()));
    let stored = s.queue.get(&item.id).expect("get").expect("stored");
    assert_eq!(stored.revision, parked.revision);
    assert!(stored.park.is_some());
    assert!(calls(&resumes).is_empty());
}

fn a_queued_run_takes_the_queue_path_with_a_hook_set(open: Open) {
    let s = open();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Failed);
    let item = s.item_running(1, &run);
    s.park_failed(&item, &run, now());
    let (ops, resumes) = s.ops_with_queue_resuming();

    let resumed = ops
        .resume(&run, &ResumeRun::default(), now())
        .expect("resume");
    assert!(matches!(resumed, RunResumed::Runner { .. }), "{resumed:?}");
    assert!(calls(&resumes).is_empty());
    // An item that isn't parked is refused as before, and the hook isn't called either.
    let other = s.run();
    s.set_status(&other, WorkflowRunStatus::Failed);
    s.item_running(2, &other);
    let refused = refusal(ops.resume(&other, &ResumeRun::default(), now()));
    assert_eq!(refused.code, RefusalCode::RunNotResumable);
    assert!(calls(&resumes).is_empty());
}

fn an_error_from_the_hook_reaches_the_caller(open: Open) {
    let s = open();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Failed);
    let ops = s.ops().with_resume(|_, _| {
        Err(Refusal::new(RefusalCode::NotAllowed, "the host is shutting down").into())
    });

    let refused = refusal(ops.resume(&run, &ResumeRun::default(), now()));
    assert_eq!(refused.code, RefusalCode::NotAllowed);
    assert_eq!(refused.message, "the host is shutting down");
    assert_eq!(s.status(&run), WorkflowRunStatus::Failed);
}

fn a_child_run_resumes_through_its_root_with_the_hook(open: Open) {
    let s = open();
    let root = s.run();
    s.insert_step(&root, "build");
    s.set_status(&root, WorkflowRunStatus::Failed);
    let child = s.run_under(Some(&root));
    s.insert_step(&child, "lint");
    s.set_status(&child, WorkflowRunStatus::Failed);
    let (ops, resumes) = s.ops_resuming();

    // A step only the child has is not a step of the root.
    let refused = refusal(ops.resume(&child, &from_step("lint"), now()));
    assert_eq!(refused.code, RefusalCode::StepNotFound);
    assert!(calls(&resumes).is_empty());

    let view = by_host(
        ops.resume(&child, &from_step("build"), now())
            .expect("resume"),
    );
    assert_eq!(view.id, root);
    let calls = calls(&resumes);
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0.id, root);
    assert_eq!(calls[0].1, from_step("build"));
}

// ---------------------------------------------------------------------------------------
// What needs a person

fn a_gate_in_a_child_run_is_listed_once(open: Open) {
    let s = open();
    let ops = s.ops_with_queue();
    let parent = s.run();
    s.set_status(&parent, WorkflowRunStatus::Running);
    let child = s.run_under(Some(&parent));
    s.set_status(&child, WorkflowRunStatus::Running);
    let gate = s.gate(&child);
    // The child's engine waits at the gate, and the parent shows the child's wait.
    let generation = s.lease(&child, now(), 3600);
    let wait = WaitingOn::Person(GateWait {
        run_id: child.clone(),
        step_id: Some(gate.clone()),
        gate_name: "sign_off".into(),
        kind: GateKind::HumanApproval,
        prompt: None,
        options: vec![],
        approvals_needed: None,
        since: now().to_rfc3339(),
    });
    assert!(s
        .runs
        .set_run_waiting(&child, TOKEN, generation, &wait)
        .expect("set_run_waiting"));
    let shown = s.runs.get_run(&parent).expect("get_run").expect("parent");
    assert_eq!(shown.status, WorkflowRunStatus::Waiting);
    assert_eq!(
        shown.waiting_on.as_ref().map(|w| w.run_id()),
        Some(child.as_str())
    );

    // A parked item, older than the gate, and one being fixed.
    let other_run = s.run();
    let parked = s.item_running(1, &other_run);
    let parked = s.park_failed(&parked, &other_run, now() - Duration::hours(1));
    let fixing_run = s.run();
    let fixing = s.item_running(2, &fixing_run);
    s.park_failed(&fixing, &fixing_run, now() - Duration::hours(2));
    s.change(&fixing, |it| {
        it.mark_being_fixed(
            "on it",
            Some("ann".into()),
            now() + Duration::hours(1),
            now(),
        )
        .expect("mark");
    });

    let tasks = ops.needs_person(now()).expect("needs_person").tasks;
    assert_eq!(tasks.len(), 2, "{tasks:?}");
    let item = tasks[0].item.as_ref().expect("the parked item first");
    assert_eq!(item.id, parked.id);
    let listed = tasks[1].gate.as_ref().expect("then the gate");
    assert_eq!(listed.run_id, child);
    assert_eq!(listed.step_id, gate);
}

/// A base conflict is for the host's merge to resolve at the item's turn: `needs_person`
/// leaves the item out, and lists it once the host parks it.
fn an_item_with_a_base_conflict_needs_no_person(open: Open) {
    let s = open();
    let ops = s.ops_with_queue();
    let new = NewItem::new(Ticket { number: 1 }, plan());
    let item = s
        .queue
        .enqueue(new.encode().expect("encode"), now())
        .expect("enqueue");
    let set = s
        .queue_ops()
        .set_base_conflict(&item.id.to_string(), vec!["src/cart.rs".into()], now())
        .expect("set_base_conflict");
    assert!(set.item.base_conflict.is_some());
    let tasks = ops.needs_person(now()).expect("needs_person").tasks;
    assert!(tasks.is_empty(), "{tasks:?}");

    // The host's merge failed: it parks the item with the files and clears the mark.
    s.change(&item, |it| {
        it.clear_base_conflict();
        let reason = ParkReason::NeedsPerson {
            phase: None,
            run_id: None,
            kind: "base_conflict".into(),
            message: "merging the base conflicts in src/cart.rs".into(),
        };
        it.park(reason, now()).expect("park");
    });
    let tasks = ops.needs_person(now()).expect("needs_person").tasks;
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    let listed = tasks[0].item.as_ref().expect("the parked item");
    assert_eq!(listed.id, item.id);
    assert_eq!(listed.base_conflict, None);
}

// ---------------------------------------------------------------------------------------
// Reads

fn runs_are_listed_page_by_page(open: Open) {
    let s = open();
    let ops = s.ops();
    let made = [s.run(), s.run(), s.run()];

    let first = ops
        .list(&RunQuery::new().limit(2), now())
        .expect("first page");
    assert_eq!(first.runs.len(), 2);
    let next = first.next.clone().expect("a cursor");
    let second = ops
        .list(&RunQuery::new().limit(2).after(next), now())
        .expect("second page");
    assert_eq!(second.runs.len(), 1);
    assert_eq!(second.next, None);
    let mut seen: Vec<String> = first
        .runs
        .iter()
        .chain(&second.runs)
        .map(|r| r.id.clone())
        .collect();
    seen.sort();
    let mut made = made.to_vec();
    made.sort();
    assert_eq!(seen, made);

    let refused = refusal(ops.list(&RunQuery::new().after("not-a-run"), now()));
    assert_eq!(refused.code, RefusalCode::InvalidCursor);
    let refused = refusal(ops.list(&RunQuery::new().limit(0), now()));
    assert_eq!(refused.code, RefusalCode::InvalidLimit);
    let refused = refusal(ops.list(&RunQuery::new().limit(501), now()));
    assert_eq!(refused.code, RefusalCode::InvalidLimit);
}

fn get_has_the_steps_and_the_child_runs(open: Open) {
    let s = open();
    let ops = s
        .ops()
        .with_labels(|run| Some(format!("Ticket for {}", run.workflow_name)));
    let run = s.run();
    let gate = s.gate(&run);
    let child = s.run_under(Some(&run));

    let detail = ops.get(&run, now()).expect("get");
    assert_eq!(detail.run.id, run);
    assert_eq!(detail.run.label, "Ticket for ticket-to-pr");
    assert_eq!(detail.steps.len(), 1);
    assert_eq!(detail.steps[0].id, gate);
    assert!(detail.steps[0].gate.is_some());
    assert_eq!(detail.children.len(), 1);
    assert_eq!(detail.children[0].id, child);
    assert_eq!(
        detail.children[0].parent_run_id.as_deref(),
        Some(run.as_str())
    );
    assert!(ops.inputs(&run).expect("inputs").is_empty());
    assert_eq!(ops.definition(&run).expect("definition"), None);
    assert_eq!(
        refusal(ops.get("01ARZ3NDEKTSV4RRFFQ69G5FAV", now())).code,
        RefusalCode::RunNotFound
    );
}

// ---------------------------------------------------------------------------------------
// What a running script waits for (#482)

impl Setup {
    /// A running script step of `run` named `name`.
    fn running_script_step(&self, run: &str, name: &str) -> String {
        let step = run_fixtures::insert_step_with_role(
            self.runs.as_ref(),
            run,
            name,
            runkon_flow::constants::STEP_ROLE_SCRIPT,
            None,
            now(),
        );
        // A new step is pending, and the store writes a wait only on a running step.
        self.runs
            .update_step(
                &step,
                runkon_flow::traits::persistence::StepUpdate::new(
                    run_fixtures::generation(self.runs.as_ref(), run),
                    WorkflowStepStatus::Running,
                ),
                now(),
            )
            .expect("update_step");
        step
    }

    /// Write `wait` on the running step `step` of `run`, as the script executor does.
    fn set_script_wait(&self, run: &str, step: &str, wait: Option<ScriptWait>) {
        self.runs
            .set_step_progress(
                step,
                runkon_flow::traits::persistence::StepProgressUpdate {
                    generation: run_fixtures::generation(self.runs.as_ref(), run),
                    output_file: None,
                    progress: None,
                    progress_at: None,
                    last_output_at: None,
                    script_wait: wait,
                },
            )
            .expect("set_step_progress");
    }

    /// Write `progress`, changed at `progress_at`, and output at `last_output_at` on the
    /// running step `step` of `run`, as the script executor does.
    fn set_progress(
        &self,
        run: &str,
        step: &str,
        progress: Option<runkon_flow::types::StepProgress>,
        progress_at: Option<DateTime<Utc>>,
        last_output_at: Option<DateTime<Utc>>,
    ) {
        self.runs
            .set_step_progress(
                step,
                runkon_flow::traits::persistence::StepProgressUpdate {
                    generation: run_fixtures::generation(self.runs.as_ref(), run),
                    output_file: None,
                    progress,
                    progress_at,
                    last_output_at,
                    script_wait: None,
                },
            )
            .expect("set_step_progress");
    }
}

fn at(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(text)
        .expect("an RFC 3339 time")
        .with_timezone(&Utc)
}

/// The `script_wait` of each step view's JSON is as the ticket shows it: a person; quiet,
/// with an end and without; and `null` for a script that doesn't wait, an agent step, a
/// gate and a step that ended.
fn the_json_of_a_step_view_has_what_a_script_waits_for(open: Open) {
    let s = open();
    let run = s.run();
    let since = at("2026-12-31T18:02:11Z");
    let person = s.running_script_step(&run, "person");
    s.set_script_wait(
        &run,
        &person,
        Some(ScriptWait::Person {
            message: "Allow access in the dialog on this Mac".into(),
            since_at: since,
        }),
    );
    let quiet_until = s.running_script_step(&run, "quiet_until");
    s.set_script_wait(
        &run,
        &quiet_until,
        Some(ScriptWait::Quiet {
            message: "CI checks".into(),
            since_at: since,
            until: Some(at("2026-12-31T18:22:11Z")),
        }),
    );
    let quiet = s.running_script_step(&run, "quiet");
    s.set_script_wait(
        &run,
        &quiet,
        Some(ScriptWait::Quiet {
            message: "CI checks".into(),
            since_at: since,
            until: None,
        }),
    );
    let no_wait = s.running_script_step(&run, "no_wait");
    s.set_script_wait(&run, &no_wait, None);
    let agent = s.insert_step(&run, "agent");
    let gate = s.gate(&run);
    let ended = s.running_script_step(&run, "ended");
    s.set_script_wait(
        &run,
        &ended,
        Some(ScriptWait::Person {
            message: "Allow access in the dialog on this Mac".into(),
            since_at: since,
        }),
    );
    s.runs
        .update_step(
            &ended,
            runkon_flow::traits::persistence::StepUpdate::new(
                run_fixtures::generation(s.runs.as_ref(), &run),
                WorkflowStepStatus::Completed,
            ),
            now(),
        )
        .expect("update_step");

    let detail = s.ops().get(&run, now()).expect("get");
    let json_of = |id: &str| {
        let view = detail
            .steps
            .iter()
            .find(|v| v.id == id)
            .expect("the step's view");
        serde_json::to_value(view).expect("JSON")["script_wait"].clone()
    };
    assert_eq!(
        json_of(&person),
        serde_json::json!({ "kind": "person", "message": "Allow access in the dialog on this Mac", "since_at": "2026-12-31T18:02:11Z" })
    );
    assert_eq!(
        json_of(&quiet_until),
        serde_json::json!({ "kind": "quiet", "message": "CI checks", "since_at": "2026-12-31T18:02:11Z", "until": "2026-12-31T18:22:11Z" })
    );
    assert_eq!(
        json_of(&quiet),
        serde_json::json!({ "kind": "quiet", "message": "CI checks", "since_at": "2026-12-31T18:02:11Z", "until": null })
    );
    for step in [&no_wait, &agent, &gate, &ended] {
        assert_eq!(json_of(step), serde_json::Value::Null, "{step}");
    }
    // The key is there, as `null`, and the view reads back from its JSON.
    let view = detail.steps.iter().find(|v| v.id == agent).unwrap();
    let json = serde_json::to_value(view).unwrap();
    assert!(json.as_object().unwrap().contains_key("script_wait"));
    let back: runkon_ops::StepView = serde_json::from_value(json).unwrap();
    assert_eq!(&back, view);
}

/// The `progress_at` of a step view's JSON (#525): the time of the last change of a
/// script's progress, beside a later `last_output_at`; `null` for a script that reported no
/// progress and for a step that isn't a script. The view reads back from its JSON.
fn the_json_of_a_step_view_says_when_the_progress_last_changed(open: Open) {
    let s = open();
    let run = s.run();
    let reported = s.running_script_step(&run, "reported");
    s.set_progress(
        &run,
        &reported,
        Some(runkon_flow::types::StepProgress {
            doing: "UI tests".into(),
            done: Some(43),
            total: Some(74),
        }),
        Some(at("2026-12-31T18:02:11Z")),
        Some(at("2026-12-31T18:09:40Z")),
    );
    let silent = s.running_script_step(&run, "silent");
    s.set_progress(&run, &silent, None, None, Some(at("2026-12-31T18:09:40Z")));
    let agent = s.insert_step(&run, "agent");

    let detail = s.ops().get(&run, now()).expect("get");
    let json_of = |id: &str| {
        let view = detail
            .steps
            .iter()
            .find(|v| v.id == id)
            .expect("the step's view");
        serde_json::to_value(view).expect("JSON")
    };
    let json = json_of(&reported);
    assert_eq!(
        json["progress"],
        serde_json::json!({ "doing": "UI tests", "done": 43, "total": 74 })
    );
    let progress_at = json["progress_at"].as_str().expect("progress_at is a time");
    assert_eq!(at(progress_at), at("2026-12-31T18:02:11Z"));
    let last_output_at = json["last_output_at"].as_str().expect("a time");
    assert_eq!(at(last_output_at), at("2026-12-31T18:09:40Z"));

    let json = json_of(&silent);
    assert_eq!(json["progress"], serde_json::Value::Null);
    assert_eq!(json["progress_at"], serde_json::Value::Null);
    assert!(json.as_object().unwrap().contains_key("progress_at"));
    let json = json_of(&agent);
    assert_eq!(json["progress_at"], serde_json::Value::Null);
    assert!(json.as_object().unwrap().contains_key("progress_at"));

    for step in [&reported, &silent, &agent] {
        let view = detail.steps.iter().find(|v| &v.id == step).unwrap();
        let back: runkon_ops::StepView =
            serde_json::from_value(serde_json::to_value(view).unwrap()).unwrap();
        assert_eq!(&back, view);
    }
}

/// A real run of a script step that waits for a person: while the script runs, `RunOps`
/// shows the step `running` with the wait; once it ended, without one.
fn a_script_that_waits_for_a_person_is_seen_while_it_runs(open: Open) {
    use runkon_flow::dsl::{ScriptNode, WorkflowNode};

    let s = open();
    let run = s.run();
    let dir = tempfile::tempdir().expect("a temporary directory");
    let go = dir.path().join("go");
    let script = format!(
        r#"printf '%s\n' '{{"at":"2026-12-31T18:02:11Z","kind":"wait_person","message":"Allow access in the dialog on this Mac"}}' >> "$RUNKON_EVENTS_FILE"; i=0; while [ ! -f '{}' ] && [ $i -lt 600 ]; do sleep 0.05; i=$((i+1)); done"#,
        go.display()
    );
    let def = runkon_flow::test_helpers::make_def(
        "ticket-to-pr",
        vec![WorkflowNode::Script(ScriptNode {
            name: "unlock".to_string(),
            run: script,
            env: std::collections::HashMap::new(),
            timeout: Some(60),
            retries: 0,
            on_fail: None,
            as_identity: None,
            resource: None,
        })],
    );
    let engine = {
        let (runs, run) = (Arc::clone(&s.runs), run.clone());
        std::thread::spawn(move || {
            let mut state = runkon_flow::test_helpers::make_test_execution_state(runs, run);
            state.workflow_name = def.name.clone();
            runkon_flow::FlowEngineBuilder::new()
                .build()
                .expect("an engine")
                .run(&def, &mut state)
        })
    };
    let ops = s.ops();
    let view_of_unlock = || {
        ops.get(&run, now())
            .expect("get")
            .steps
            .into_iter()
            .find(|v| v.name == "unlock")
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let waiting = loop {
        if let Some(view) = view_of_unlock().filter(|v| v.script_wait.is_some()) {
            break view;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the wait never showed"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    assert_eq!(waiting.status, WorkflowStepStatus::Running);
    assert_eq!(
        waiting.script_wait,
        Some(ScriptWait::Person {
            message: "Allow access in the dialog on this Mac".into(),
            since_at: at("2026-12-31T18:02:11Z"),
        })
    );
    std::fs::write(&go, "").expect("the go file");
    let result = engine.join().expect("the engine's thread");
    assert!(result.expect("the run").all_succeeded);
    let ended = view_of_unlock().expect("the step");
    assert_eq!(ended.status, WorkflowStepStatus::Completed);
    assert_eq!(ended.script_wait, None);
}

fn no_result_has_the_lease_token(open: Open) {
    let s = open();
    let ops = s.ops_with_queue();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Waiting);
    let gate = s.gate(&run);
    s.lease(&run, now(), 3600);
    let other = s.run();
    s.set_status(&other, WorkflowRunStatus::Waiting);
    let other_gate = s.gate(&other);
    s.lease(&other, now(), 3600);

    let mut bodies = vec![
        serde_json::to_string(&ops.get(&run, now()).expect("get")).expect("json"),
        serde_json::to_string(&ops.list(&RunQuery::new(), now()).expect("list")).expect("json"),
        serde_json::to_string(&ops.gate(&run, &gate).expect("gate")).expect("json"),
        serde_json::to_string(&ops.needs_person(now()).expect("needs_person")).expect("json"),
    ];
    let answered = ops
        .answer_gate(&other, &other_gate, &AnswerGate::approve(), "ann", now())
        .expect("answer");
    bodies.push(serde_json::to_string(&answered).expect("json"));
    bodies
        .push(serde_json::to_string(&ops.cancel(&run, "x", now()).expect("cancel")).expect("json"));
    for body in bodies {
        assert!(!body.contains(TOKEN), "{body}");
        assert!(!body.contains("owner_token"), "{body}");
        assert!(!body.contains("lease_until"), "{body}");
        assert!(!body.contains("generation"), "{body}");
    }
}

// ---------------------------------------------------------------------------------------
// A store that is damaged or fails, on SQLite, whose file a test can change

/// The setup's workflow database, or its queue's, opened again.
fn database(s: &Setup, file: &str) -> rusqlite::Connection {
    let dir = s._dir.as_ref().expect("a SQLite setup");
    rusqlite::Connection::open(dir.path().join(file)).expect("open")
}

#[test]
fn a_failure_after_an_answer_says_the_answer_was_recorded() {
    let s = sqlite();
    let ops = s.ops_with_queue();
    let run = s.run();
    let gate = s.gate(&run);
    database(&s, "queue.db")
        .execute_batch("ALTER TABLE runkon_queue_items RENAME TO gone")
        .expect("rename");

    let error = ops
        .answer_gate(&run, &gate, &AnswerGate::approve(), "ann", now())
        .expect_err("the queue can't be read");
    assert_eq!(error.refusal(), None);
    let message = error.to_string();
    assert!(message.contains("was recorded"), "{message}");
    assert!(message.contains(&gate), "{message}");
    assert_eq!(s.step(&run, &gate).status, WorkflowStepStatus::Completed);
}

#[test]
fn gate_json_that_cant_be_read_is_left_out() {
    let s = sqlite();
    let ops = s.ops();
    let run = s.run();
    let gate = s.waiting_step(&run, "pick", Some(person_gate(vec!["a"])));
    let flow = database(&s, "flow.db");
    let set = |column: &str, json: &str| {
        flow.execute(
            &format!("UPDATE workflow_run_steps SET {column} = ?1 WHERE id = ?2"),
            [json, gate.as_str()],
        )
        .expect("update");
    };

    set("gate_options", "not json");
    assert!(ops.gate(&run, &gate).expect("gate").options.is_empty());
    set("gate_options", r#"[{"label":"no value"},{"value":"b"}]"#);
    let options = ops.gate(&run, &gate).expect("gate").options;
    assert_eq!(options.len(), 1);
    assert_eq!(options[0].value, "b");

    let answered = ops
        .answer_gate(&run, &gate, &AnswerGate::approve(), "ann", now())
        .expect("answered");
    assert!(answered
        .gate
        .answer
        .expect("an answer")
        .selections
        .is_empty());
    set("gate_selections", "not json");
    let detail = ops.get(&run, now()).expect("get");
    assert_eq!(detail.steps.len(), 1);
}

// ---------------------------------------------------------------------------------------
// Pausing a run tree (#447)

/// Whether the stored `run` is paused: `waiting` on `WaitingOn::Paused`.
fn is_paused(s: &Setup, run: &str) -> bool {
    let run = s.runs.get_run(run).expect("get_run").expect("run");
    run.status == WorkflowRunStatus::Waiting
        && matches!(run.waiting_on, Some(WaitingOn::Paused { .. }))
}

fn a_pause_of_a_tree_no_engine_holds_takes_effect_at_once(open: Open) {
    let s = open();
    let ops = s.ops();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Waiting);
    let gate = s.gate(&run);
    let child = s.run_under(Some(&run));
    s.set_status(&child, WorkflowRunStatus::Waiting);

    // Asked of the child, the pause is the root's.
    let paused = ops
        .pause(&child, "ann", Some("upgrade the host"), now())
        .expect("pause");
    assert!(paused.in_effect);
    assert!(!paused.already_requested);
    assert_eq!(paused.run.id, run);
    let request = paused.run.pause.clone().expect("the request");
    assert_eq!(request.by, "ann");
    assert_eq!(request.reason.as_deref(), Some("upgrade the host"));
    assert!(is_paused(&s, &run));
    assert!(is_paused(&s, &child));
    let held = s.runs.get_run(&run).unwrap().unwrap();
    assert!(held.owner_token.is_none(), "no lease is left behind");

    // The gate is still open, and still listed for a person.
    assert_eq!(s.step(&run, &gate).status, WorkflowStepStatus::Waiting);
    let tasks = ops.needs_person(now()).expect("needs_person").tasks;
    assert!(
        tasks
            .iter()
            .any(|t| t.gate.as_ref().is_some_and(|g| g.step_id == gate)),
        "{tasks:?}"
    );

    // Asked again, the first request is kept.
    let again = ops.pause(&run, "bob", None, now()).expect("pause");
    assert!(again.already_requested);
    assert_eq!(again.run.pause.expect("the request").by, "ann");
}

fn a_pause_of_a_held_run_waits_for_its_engine_and_a_resume_takes_it_back(open: Open) {
    let s = open();
    let (ops, resumes) = s.ops_resuming();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Running);
    s.lease(&run, now(), 3600);

    let paused = ops.pause(&run, "ann", None, now()).expect("pause");
    assert!(!paused.in_effect, "the engine pauses at its next step");
    assert!(paused.run.pause.is_some());
    assert_eq!(s.status(&run), WorkflowRunStatus::Running);

    let resumed = ops
        .resume(&run, &ResumeRun::default(), now())
        .expect("resume");
    match resumed {
        RunResumed::PauseTakenBack { run: view } => {
            assert!(view.pause.is_none());
            assert_eq!(view.status, WorkflowRunStatus::Running);
        }
        other => panic!("expected the pause taken back, got {other:?}"),
    }
    assert!(s.runs.get_run(&run).unwrap().unwrap().pause.is_none());
    assert!(calls(&resumes).is_empty(), "the hook isn't called");
}

fn a_pause_of_an_ended_or_cancelling_run_is_refused(open: Open) {
    let s = open();
    let ops = s.ops();
    let ended = s.run();
    s.set_status(&ended, WorkflowRunStatus::Running);
    s.set_status(&ended, WorkflowRunStatus::Completed);
    let refused = refusal(ops.pause(&ended, "ann", None, now()));
    assert_eq!(refused.code, RefusalCode::RunEnded);
    assert_eq!(refused.status.as_deref(), Some("completed"));
    assert!(s.runs.get_run(&ended).unwrap().unwrap().pause.is_none());

    let cancelling = s.run();
    s.set_status(&cancelling, WorkflowRunStatus::Running);
    s.set_status(&cancelling, WorkflowRunStatus::Cancelling);
    let refused = refusal(ops.pause(&cancelling, "ann", None, now()));
    assert_eq!(refused.code, RefusalCode::RunCancelling);
    assert!(s
        .runs
        .get_run(&cancelling)
        .unwrap()
        .unwrap()
        .pause
        .is_none());
}

fn a_paused_run_outside_the_queue_resumes_through_the_hook(open: Open) {
    let s = open();
    let (ops, resumes) = s.ops_resuming();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Waiting);
    assert!(
        ops.pause(&run, "ann", None, now())
            .expect("pause")
            .in_effect
    );

    let view = by_host(
        ops.resume(&run, &ResumeRun::default(), now())
            .expect("resume"),
    );
    assert_eq!(view.id, run);
    let calls = calls(&resumes);
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0.id, run);
    // The engine ends the pause when it resumes the run.
    assert!(is_paused(&s, &run));
}

fn a_cancel_ends_a_paused_run(open: Open) {
    let s = open();
    let ops = s.ops();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Waiting);
    let gate = s.gate(&run);
    assert!(
        ops.pause(&run, "ann", None, now())
            .expect("pause")
            .in_effect
    );

    let cancelled = ops.cancel(&run, "dropped", now()).expect("cancel");
    assert_eq!(cancelled.run.status, WorkflowRunStatus::Cancelled);
    assert!(
        cancelled.run.pause.is_none(),
        "an ending clears the request"
    );
    assert_eq!(s.step(&run, &gate).status, WorkflowStepStatus::Failed);
    let refused = refusal(ops.pause(&run, "ann", None, now()));
    assert_eq!(refused.code, RefusalCode::RunEnded);
}

fn a_paused_queued_run_is_left_to_the_runner(open: Open) {
    let s = open();
    let (ops, resumes) = s.ops_with_queue_resuming();
    let run = s.run();
    s.set_status(&run, WorkflowRunStatus::Waiting);
    let item = s.item_running(1, &run);
    assert!(
        ops.pause(&run, "ann", None, now())
            .expect("pause")
            .in_effect
    );

    match ops
        .resume(&run, &ResumeRun::default(), now())
        .expect("resume")
    {
        RunResumed::Unpaused {
            run: view,
            item: id,
        } => {
            assert_eq!(id, item.id.to_string());
            assert!(view.pause.is_none(), "the request is cleared");
        }
        other => panic!("expected the runner to resume it, got {other:?}"),
    }
    // Still paused until the runner resumes it; the hook isn't called.
    assert!(is_paused(&s, &run));
    assert!(calls(&resumes).is_empty());
}

/// The wait of `item` in a listing of the queue.
fn listed_wait(s: &Setup, item: &StoredItem) -> Option<Wait> {
    let listed = s.queue_ops().list(ItemFilter::Open, now()).expect("list");
    listed
        .items
        .into_iter()
        .find(|row| row.id == item.id)
        .expect("listed")
        .wait
}

fn a_queue_listing_shows_the_pause_of_the_paused_item_only(open: Open) {
    let s = open();
    let paused_run = s.run();
    let other_run = s.run();
    let running_run = s.run();
    for run in [&paused_run, &other_run] {
        s.set_status(run, WorkflowRunStatus::Waiting);
    }
    s.set_status(&running_run, WorkflowRunStatus::Running);
    s.lease(&running_run, now(), 3600);
    let paused_item = s.item_running(1, &paused_run);
    let other_item = s.item_running(2, &other_run);
    let running_item = s.item_running(3, &running_run);
    s.live_runner();

    s.ops()
        .pause(&paused_run, "ann", Some("upgrade the host"), now())
        .expect("pause");
    assert!(is_paused(&s, &paused_run));

    match listed_wait(&s, &paused_item) {
        Some(Wait::RunPaused(pause)) => {
            assert_eq!(pause.run_id, paused_run);
            assert_eq!(pause.by, "ann");
            assert_eq!(pause.reason.as_deref(), Some("upgrade the host"));
        }
        other => panic!("expected the pause, got {other:?}"),
    }
    assert!(
        !matches!(listed_wait(&s, &other_item), Some(Wait::RunPaused(_))),
        "a waiting run nobody paused shows no pause"
    );
    // A run that isn't waiting shows no pause, even with a request stored on it.
    s.ops()
        .pause(&running_run, "bob", None, now())
        .expect("request");
    assert_eq!(s.status(&running_run), WorkflowRunStatus::Running);
    assert!(
        !matches!(listed_wait(&s, &running_item), Some(Wait::RunPaused(_))),
        "a run that isn't waiting shows no pause"
    );
}
