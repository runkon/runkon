//! #270: run status a scheduler can trust, against both the in-memory and SQLite backends.
//!
//! The engine writes `Running`; a stale engine's run-status write changes nothing; a
//! terminal status is kept (only `resume` reopens a `Failed` or `Stopped` run, #279); a
//! `Cancelling` run
//! finishes `Cancelled`; a cancel at a gate leaves no `waiting` row; a takeover at a gate
//! leaves one gate row; answering a gate that is not waiting changes nothing.

mod common;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use runkon_flow::cancellation_reason::CancellationReason;
use runkon_flow::dsl::{OnTimeout, WorkflowDef, WorkflowNode};
use runkon_flow::engine::ExecutionState;
use runkon_flow::engine_error::EngineError;
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::traits::action_executor::{
    ActionExecutor, ActionOutput, ActionParams, ActionRegistry, StepInfo,
};
use runkon_flow::traits::gate_resolver::{GateParams, GatePoll, GateResolver};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::{GateAnswer, NewRun, RunStatusWrite};
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::types::{WaitingOn, WorkflowExecConfig, WorkflowResult, WorkflowRunStep};
use runkon_flow::{FlowEngine, FlowEngineBuilder};

use common::{call_node, gate_node, make_def};

// ---------------------------------------------------------------------------
// Backends
// ---------------------------------------------------------------------------

/// A store, and how to release a run's lease as a host does before handing the run to
/// another engine.
struct Backend {
    p: Arc<dyn WorkflowPersistence>,
    release: Box<dyn Fn(&str) + Send + Sync>,
}

fn memory() -> Backend {
    let p = Arc::new(InMemoryWorkflowPersistence::new());
    let held = Arc::clone(&p);
    Backend {
        p,
        release: Box::new(move |id| held.clear_lease_owner(id, 0)),
    }
}

#[cfg(feature = "sqlite")]
fn sqlite() -> Backend {
    use runkon_flow::{create_canonical_schema, SqliteWorkflowPersistence};
    let conn = runkon_test_support::sql::memory_conn();
    conn.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
    create_canonical_schema(&conn).unwrap();
    let p = Arc::new(SqliteWorkflowPersistence::from_shared_connection(Arc::new(
        Mutex::new(conn),
    )));
    let held = Arc::clone(&p);
    Backend {
        p,
        release: Box::new(move |id| held.clear_lease_owner(id, 0)),
    }
}

/// Run the check `$name(Backend)` once per backend.
macro_rules! against_both_backends {
    ($($name:ident),* $(,)?) => {
        $(
            mod $name {
                #[test]
                fn memory() {
                    super::$name(super::memory());
                }
                #[cfg(feature = "sqlite")]
                #[test]
                fn sqlite() {
                    super::$name(super::sqlite());
                }
            }
        )*
    };
}

against_both_backends!(
    a_run_without_a_gate_reads_running_while_it_runs,
    a_stale_engines_writes_change_nothing_after_a_takeover,
    a_terminal_status_is_kept_against_hosts_and_cancel_run,
    a_run_ended_mid_step_is_not_reported_as_completed,
    run_refuses_a_run_that_has_ended,
    a_resume_that_cannot_start_keeps_the_run_failed,
    a_resume_that_cannot_start_keeps_the_run_stopped,
    resume_refuses_completed_and_cancelled_runs,
    resume_reopens_a_failed_run,
    resume_reopens_a_stopped_run,
    a_cancelling_run_finishes_cancelled,
    a_run_cancelling_before_it_starts_finishes_cancelled,
    cancel_run_at_a_gate_leaves_no_waiting_row,
    a_host_cancel_at_a_gate_leaves_no_waiting_row,
    a_takeover_at_a_gate_leaves_one_gate_row,
    answering_a_decided_or_timed_out_gate_changes_nothing,
);

// ---------------------------------------------------------------------------
// Executors, resolvers and helpers
// ---------------------------------------------------------------------------

/// Records the run's status each time it executes, then succeeds.
struct StatusProbe {
    p: Arc<dyn WorkflowPersistence>,
    run_id: Arc<Mutex<String>>,
    seen: Arc<Mutex<Vec<WorkflowRunStatus>>>,
}

impl ActionExecutor for StatusProbe {
    fn name(&self) -> &str {
        "probe"
    }
    fn execute(
        &self,
        _ctx: &dyn RunContext,
        _info: &StepInfo,
        _params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        let id = self.run_id.lock().unwrap().clone();
        let run = self.p.get_run(&id)?.expect("run exists");
        self.seen.lock().unwrap().push(run.status);
        Ok(ActionOutput::default())
    }
}

/// Fails on its first execution, then succeeds.
struct FailsOnce {
    failed: AtomicBool,
}

impl ActionExecutor for FailsOnce {
    fn name(&self) -> &str {
        "flaky"
    }
    fn execute(
        &self,
        _ctx: &dyn RunContext,
        _info: &StepInfo,
        _params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        if self.failed.swap(true, Ordering::SeqCst) {
            Ok(ActionOutput::default())
        } else {
            Err(EngineError::Workflow("flaky failed".to_string()))
        }
    }
}

/// Tells the test it started, then blocks until the test lets it finish.
struct Blocking {
    started: Mutex<Sender<()>>,
    proceed: Mutex<Receiver<()>>,
}

impl ActionExecutor for Blocking {
    fn name(&self) -> &str {
        "blocking"
    }
    fn execute(
        &self,
        _ctx: &dyn RunContext,
        _info: &StepInfo,
        _params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        self.started.lock().unwrap().send(()).unwrap();
        self.proceed
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(10))
            .expect("the test lets the step finish");
        Ok(ActionOutput::default())
    }
}

/// Writes `status` to the run through the store, as another process ending or cancelling
/// the run while this step runs, then succeeds.
struct WritesMidStep {
    p: Arc<dyn WorkflowPersistence>,
    run_id: Arc<Mutex<String>>,
    status: WorkflowRunStatus,
}

impl ActionExecutor for WritesMidStep {
    fn name(&self) -> &str {
        "writes"
    }
    fn execute(
        &self,
        _ctx: &dyn RunContext,
        _info: &StepInfo,
        _params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        let id = self.run_id.lock().unwrap().clone();
        let write =
            self.p
                .update_run_status(&id, self.status.clone(), None, None, chrono::Utc::now())?;
        assert_eq!(write, RunStatusWrite::Applied);
        Ok(ActionOutput::default())
    }
}

/// Counts executions of the step after the gate.
struct Counting(Arc<AtomicUsize>);

impl ActionExecutor for Counting {
    fn name(&self) -> &str {
        "after"
    }
    fn execute(
        &self,
        _ctx: &dyn RunContext,
        _info: &StepInfo,
        _params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(ActionOutput::default())
    }
}

/// Registers `human_approval` so validation passes; stays pending, so only manual
/// decisions release the gate.
struct ManualOnly;

impl GateResolver for ManualOnly {
    fn gate_kind(&self) -> runkon_flow::dsl::GateKind {
        runkon_flow::dsl::GateKind::parse("human_approval")
    }
    fn poll(
        &self,
        _run_id: &str,
        _params: &GateParams,
        _ctx: &dyn RunContext,
    ) -> Result<GatePoll, EngineError> {
        Ok(GatePoll::Pending)
    }
}

/// Like `ManualOnly`, and sends on its channel at each poll. An engine polls its gate
/// resolver only after it has set the run waiting at the gate, so the first message says
/// that this engine's own wait is on the run.
struct SignalsPoll(Mutex<Sender<()>>);

impl GateResolver for SignalsPoll {
    fn gate_kind(&self) -> runkon_flow::dsl::GateKind {
        runkon_flow::dsl::GateKind::parse("human_approval")
    }
    fn poll(
        &self,
        _run_id: &str,
        _params: &GateParams,
        _ctx: &dyn RunContext,
    ) -> Result<GatePoll, EngineError> {
        // The test stops listening after the first poll; later sends may fail.
        let _ = self.0.lock().unwrap().send(());
        Ok(GatePoll::Pending)
    }
}

fn engine() -> Arc<FlowEngine> {
    engine_with(ManualOnly)
}

fn engine_with(resolver: impl GateResolver + 'static) -> Arc<FlowEngine> {
    Arc::new(
        FlowEngineBuilder::new()
            .gate_resolver(resolver)
            .build()
            .expect("engine build failed"),
    )
}

fn new_run(b: &Backend) -> String {
    b.p.create_run(
        NewRun {
            workflow_name: "wf".to_string(),
            parent_run_id: String::new(),
            dry_run: false,
            trigger: "test".to_string(),
            definition_snapshot: None,
            parent_workflow_run_id: None,
        },
        chrono::Utc::now(),
    )
    .unwrap()
    .id
}

/// An engine state for `run_id` with `executors` and a fast gate poll.
fn state_for(
    b: &Backend,
    run_id: &str,
    executors: Vec<Box<dyn ActionExecutor>>,
    poll_interval: Duration,
) -> ExecutionState {
    let mut state =
        runkon_flow::test_helpers::make_test_execution_state(Arc::clone(&b.p), run_id.to_string());
    state.action_registry = Arc::new(ActionRegistry::from_executors(
        common::named_executors(executors),
        None,
    ));
    state.exec_config = WorkflowExecConfig {
        poll_interval,
        ..WorkflowExecConfig::default()
    };
    state
}

fn fast() -> Duration {
    Duration::from_millis(1)
}

fn status(b: &Backend, run_id: &str) -> WorkflowRunStatus {
    b.p.get_run(run_id).unwrap().unwrap().status
}

fn rows(b: &Backend, run_id: &str, name: &str) -> Vec<WorkflowRunStep> {
    b.p.get_steps(run_id)
        .unwrap()
        .into_iter()
        .filter(|s| s.step_name == name)
        .collect()
}

fn assert_no_waiting_row(b: &Backend, run_id: &str) {
    let steps = b.p.get_steps(run_id).unwrap();
    assert!(
        !steps
            .iter()
            .any(|s| s.status == WorkflowStepStatus::Waiting),
        "no step row may be left waiting: {steps:?}"
    );
}

/// Wait (against a deadline) until `cond` holds.
fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    panic!("timed out waiting for {what}");
}

/// Wait until the run's gate row `name` is waiting; returns its id.
fn wait_for_waiting_gate(b: &Backend, run_id: &str, name: &str) -> String {
    let mut id = None;
    wait_until("the gate to wait", || {
        id = rows(b, run_id, name)
            .into_iter()
            .find(|s| s.status == WorkflowStepStatus::Waiting)
            .map(|s| s.id);
        id.is_some()
    });
    id.unwrap()
}

fn waiting_gate(name: &str) -> WorkflowNode {
    let WorkflowNode::Gate(mut g) = gate_node(name) else {
        unreachable!()
    };
    g.timeout_secs = Some(60);
    WorkflowNode::Gate(g)
}

fn gate_then_after() -> WorkflowDef {
    make_def("wf", vec![waiting_gate("approval"), call_node("after")])
}

type Handle = std::thread::JoinHandle<Result<WorkflowResult, EngineError>>;

/// Run (or, with `resume`, resume) `def` on `run_id` on its own thread.
fn spawn(
    engine: &Arc<FlowEngine>,
    def: WorkflowDef,
    mut state: ExecutionState,
    resume: bool,
) -> Handle {
    let engine = Arc::clone(engine);
    std::thread::spawn(move || {
        if resume {
            engine.resume(&def, &mut state)
        } else {
            engine.run(&def, &mut state)
        }
    })
}

// ---------------------------------------------------------------------------
// Acceptance checks
// ---------------------------------------------------------------------------

fn a_run_without_a_gate_reads_running_while_it_runs(b: Backend) {
    let run_id = new_run(&b);
    assert_eq!(status(&b, &run_id), WorkflowRunStatus::Pending);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let probe = StatusProbe {
        p: Arc::clone(&b.p),
        run_id: Arc::new(Mutex::new(run_id.clone())),
        seen: Arc::clone(&seen),
    };
    let mut state = state_for(&b, &run_id, vec![Box::new(probe)], fast());
    let def = make_def("wf", vec![call_node("probe")]);

    let result = engine().run(&def, &mut state).unwrap();
    assert!(result.all_succeeded);
    assert_eq!(*seen.lock().unwrap(), vec![WorkflowRunStatus::Running]);
    let run = b.p.get_run(&run_id).unwrap().unwrap();
    assert_eq!(run.status, WorkflowRunStatus::Completed);
    assert!(run.ended_at.is_some());
}

fn a_stale_engines_writes_change_nothing_after_a_takeover(b: Backend) {
    let run_id = new_run(&b);
    let (started_tx, started_rx) = mpsc::channel();
    let (proceed_tx, proceed_rx) = mpsc::channel();
    let blocking = Blocking {
        started: Mutex::new(started_tx),
        proceed: Mutex::new(proceed_rx),
    };
    let state = state_for(&b, &run_id, vec![Box::new(blocking)], fast());
    let handle = spawn(
        &engine(),
        make_def("wf", vec![call_node("blocking")]),
        state,
        false,
    );
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let gen_a = b.p.get_run(&run_id).unwrap().unwrap().generation;

    // A host hands the run to engine B while A is mid-step.
    (b.release)(&run_id);
    let gen_b =
        b.p.acquire_lease(&run_id, "engine-b", 3600, chrono::Utc::now())
            .unwrap()
            .unwrap();
    assert_ne!(gen_a, gen_b);
    proceed_tx.send(()).unwrap();

    let result = handle.join().unwrap();
    assert!(
        matches!(
            result,
            Err(EngineError::Cancelled(CancellationReason::LeaseLost))
        ),
        "engine A lost the lease: {result:?}"
    );
    // A wrote no final status: the run is still B's running run.
    let run = b.p.get_run(&run_id).unwrap().unwrap();
    assert_eq!(run.status, WorkflowRunStatus::Running);
    assert!(run.ended_at.is_none());
    assert_eq!(run.generation, gen_b);

    // A stale token or generation is refused; B's own write applies.
    let stale = b.p.update_run_status_fenced(
        &run_id,
        "engine-b",
        gen_a,
        WorkflowRunStatus::Failed,
        None,
        Some("stale"),
        chrono::Utc::now(),
    );
    assert!(matches!(
        stale,
        Err(EngineError::Cancelled(CancellationReason::LeaseLost))
    ));
    assert_eq!(status(&b, &run_id), WorkflowRunStatus::Running);
    assert_eq!(
        b.p.update_run_status_fenced(
            &run_id,
            "engine-b",
            gen_b,
            WorkflowRunStatus::Completed,
            None,
            None,
            chrono::Utc::now()
        )
        .unwrap(),
        RunStatusWrite::Applied
    );
    assert_eq!(status(&b, &run_id), WorkflowRunStatus::Completed);
}

fn a_terminal_status_is_kept_against_hosts_and_cancel_run(b: Backend) {
    let run_id = new_run(&b);
    let (started_tx, started_rx) = mpsc::channel();
    let (proceed_tx, proceed_rx) = mpsc::channel();
    let blocking = Blocking {
        started: Mutex::new(started_tx),
        proceed: Mutex::new(proceed_rx),
    };
    let state = state_for(&b, &run_id, vec![Box::new(blocking)], fast());
    let engine = engine();
    let handle = spawn(
        &engine,
        make_def("wf", vec![call_node("blocking")]),
        state,
        false,
    );
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();

    // A host fails the run while the engine is mid-step; then the run is cancelled.
    assert_eq!(
        b.p.update_run_status(
            &run_id,
            WorkflowRunStatus::Failed,
            None,
            Some("host"),
            chrono::Utc::now()
        )
        .unwrap(),
        RunStatusWrite::Applied
    );
    engine
        .cancel_run(&run_id, CancellationReason::UserRequested(None))
        .unwrap();
    assert_eq!(status(&b, &run_id), WorkflowRunStatus::Failed);
    proceed_tx.send(()).unwrap();
    // The engine reports the status the run kept, not the one it tried to write.
    let result = handle.join().unwrap();
    assert!(
        matches!(result, Err(EngineError::Workflow(ref m)) if m.contains("is failed")),
        "{result:?}"
    );

    // Neither cancel_run nor the engine's own final write replaced it.
    let run = b.p.get_run(&run_id).unwrap().unwrap();
    assert_eq!(run.status, WorkflowRunStatus::Failed);
    assert_eq!(run.error.as_deref(), Some("host"));
    for next in [
        WorkflowRunStatus::Running,
        WorkflowRunStatus::Completed,
        WorkflowRunStatus::Cancelling,
        WorkflowRunStatus::Cancelled,
    ] {
        assert_eq!(
            b.p.update_run_status(&run_id, next, None, None, chrono::Utc::now())
                .unwrap(),
            RunStatusWrite::Kept {
                status: WorkflowRunStatus::Failed
            }
        );
    }
}

fn a_run_ended_mid_step_is_not_reported_as_completed(b: Backend) {
    let run_id = new_run(&b);
    let fails = WritesMidStep {
        p: Arc::clone(&b.p),
        run_id: Arc::new(Mutex::new(run_id.clone())),
        status: WorkflowRunStatus::Failed,
    };
    let mut state = state_for(&b, &run_id, vec![Box::new(fails)], fast());
    let result = engine().run(&make_def("wf", vec![call_node("writes")]), &mut state);
    assert!(
        matches!(result, Err(EngineError::Workflow(ref m))
            if m.contains("is failed") && m.contains("completed")),
        "{result:?}"
    );
    assert_eq!(status(&b, &run_id), WorkflowRunStatus::Failed);
}

fn run_refuses_a_run_that_has_ended(b: Backend) {
    for terminal in [
        WorkflowRunStatus::Completed,
        WorkflowRunStatus::Failed,
        WorkflowRunStatus::Cancelled,
        WorkflowRunStatus::Stopped,
    ] {
        let run_id = new_run(&b);
        end_run(&b, &run_id, terminal.clone());
        let count = Arc::new(AtomicUsize::new(0));
        let mut state = state_for(
            &b,
            &run_id,
            vec![Box::new(Counting(Arc::clone(&count)))],
            fast(),
        );
        let err = engine()
            .run(&make_def("wf", vec![call_node("after")]), &mut state)
            .expect_err("an ended run cannot be run");
        assert!(
            matches!(err, EngineError::Workflow(ref m) if m.contains("cannot be run")),
            "{err}"
        );
        assert_eq!(count.load(Ordering::SeqCst), 0);
        let run = b.p.get_run(&run_id).unwrap().unwrap();
        assert_eq!(run.status, terminal);
        assert_eq!(run.error.as_deref(), Some("why"));
        assert!(b.p.get_steps(&run_id).unwrap().is_empty());
    }
}

/// End a run as a host does, recording a summary and a cause.
fn end_run(b: &Backend, run_id: &str, ended: WorkflowRunStatus) {
    assert_eq!(
        b.p.update_run_status(run_id, ended, Some("sum"), Some("why"), chrono::Utc::now())
            .unwrap(),
        RunStatusWrite::Applied
    );
}

fn a_resume_that_cannot_start_keeps_the_run_ended(b: Backend, ended: WorkflowRunStatus) {
    let run_id = new_run(&b);
    end_run(&b, &run_id, ended.clone());
    let ended_at = b.p.get_run(&run_id).unwrap().unwrap().ended_at;
    assert!(ended_at.is_some());
    // No executor is registered for `missing`, so validation refuses the definition.
    let mut state = state_for(&b, &run_id, vec![], fast());
    engine()
        .resume(&make_def("wf", vec![call_node("missing")]), &mut state)
        .expect_err("the definition does not validate");
    let run = b.p.get_run(&run_id).unwrap().unwrap();
    assert_eq!(run.status, ended);
    assert_eq!(run.error.as_deref(), Some("why"));
    assert_eq!(run.result_summary.as_deref(), Some("sum"));
    assert_eq!(run.ended_at, ended_at);
}

fn a_resume_that_cannot_start_keeps_the_run_failed(b: Backend) {
    a_resume_that_cannot_start_keeps_the_run_ended(b, WorkflowRunStatus::Failed);
}

fn a_resume_that_cannot_start_keeps_the_run_stopped(b: Backend) {
    a_resume_that_cannot_start_keeps_the_run_ended(b, WorkflowRunStatus::Stopped);
}

#[test]
fn a_resume_that_cannot_load_steps_keeps_the_run_failed() {
    let p = Arc::new(runkon_flow::test_helpers::CountingPersistence::new());
    let b = Backend {
        p: Arc::clone(&p) as Arc<dyn WorkflowPersistence>,
        release: Box::new(|_| {}),
    };
    let run_id = new_run(&b);
    end_run(&b, &run_id, WorkflowRunStatus::Failed);
    p.set_step_reads_failing(true);
    let mut state = state_for(&b, &run_id, vec![], fast());
    let err = engine()
        .resume(&make_def("wf", vec![]), &mut state)
        .expect_err("the step read fails");
    assert!(err.to_string().contains("failed to load steps"), "{err}");
    let run = b.p.get_run(&run_id).unwrap().unwrap();
    assert_eq!(run.status, WorkflowRunStatus::Failed);
    assert_eq!(run.error.as_deref(), Some("why"));
}

fn resume_refuses_completed_and_cancelled_runs(b: Backend) {
    for terminal in [WorkflowRunStatus::Completed, WorkflowRunStatus::Cancelled] {
        let run_id = new_run(&b);
        end_run(&b, &run_id, terminal.clone());
        let count = Arc::new(AtomicUsize::new(0));
        let mut state = state_for(
            &b,
            &run_id,
            vec![Box::new(Counting(Arc::clone(&count)))],
            fast(),
        );
        let err = engine()
            .resume(&make_def("wf", vec![call_node("after")]), &mut state)
            .expect_err("a finished run cannot be resumed");
        assert!(
            matches!(err, EngineError::Workflow(ref m)
            if m == &format!(
                "run {run_id} is {terminal}; only a failed or unfinished run can be resumed"
            )),
            "{err}"
        );
        assert_eq!(count.load(Ordering::SeqCst), 0);
        let run = b.p.get_run(&run_id).unwrap().unwrap();
        assert_eq!(run.status, terminal);
        assert_eq!(run.error.as_deref(), Some("why"));
        assert!(b.p.get_steps(&run_id).unwrap().is_empty());
    }
}

fn resume_reopens_a_failed_run(b: Backend) {
    let run_id = new_run(&b);
    let seen = Arc::new(Mutex::new(Vec::new()));
    // `flaky` fails the first run; `probe` records the run's status once it runs.
    let executors = |flaky_failed: bool| -> Vec<Box<dyn ActionExecutor>> {
        vec![
            Box::new(FailsOnce {
                failed: AtomicBool::new(flaky_failed),
            }),
            status_probe(&b, &run_id, &seen),
        ]
    };
    let def = make_def("wf", vec![call_node("flaky"), call_node("probe")]);
    let mut first = state_for(&b, &run_id, executors(false), fast());
    let result = engine().run(&def, &mut first);
    assert!(
        matches!(result, Ok(ref r) if !r.all_succeeded),
        "{result:?}"
    );
    let run = b.p.get_run(&run_id).unwrap().unwrap();
    assert_eq!(run.status, WorkflowRunStatus::Failed);
    assert!(run.ended_at.is_some());
    assert!(seen.lock().unwrap().is_empty());

    // As a host does before resuming a run whose engine has stopped.
    (b.release)(&run_id);
    assert_resume_completes(&b, &run_id, &def, executors(true), &seen);
}

/// A [`StatusProbe`] on `run_id`, recording into `seen`.
fn status_probe(
    b: &Backend,
    run_id: &str,
    seen: &Arc<Mutex<Vec<WorkflowRunStatus>>>,
) -> Box<dyn ActionExecutor> {
    Box::new(StatusProbe {
        p: Arc::clone(&b.p),
        run_id: Arc::new(Mutex::new(run_id.to_string())),
        seen: Arc::clone(seen),
    })
}

/// Resume an ended run: its probe step sees `running`, and the run completes with the
/// recorded cause cleared.
fn assert_resume_completes(
    b: &Backend,
    run_id: &str,
    def: &WorkflowDef,
    executors: Vec<Box<dyn ActionExecutor>>,
    seen: &Mutex<Vec<WorkflowRunStatus>>,
) {
    let mut resumed = state_for(b, run_id, executors, fast());
    let result = engine().resume(def, &mut resumed).unwrap();
    assert!(result.all_succeeded);
    assert_eq!(*seen.lock().unwrap(), vec![WorkflowRunStatus::Running]);
    let run = b.p.get_run(run_id).unwrap().unwrap();
    assert_eq!(run.status, WorkflowRunStatus::Completed);
    assert!(run.error.is_none());
    assert!(run.ended_at.is_some());
}

fn a_cancelling_run_finishes_cancelled(b: Backend) {
    // Every step succeeds, but the run was cancelled while its last step ran.
    let run_id = new_run(&b);
    let cancels = WritesMidStep {
        p: Arc::clone(&b.p),
        run_id: Arc::new(Mutex::new(run_id.clone())),
        status: WorkflowRunStatus::Cancelling,
    };
    let mut state = state_for(&b, &run_id, vec![Box::new(cancels)], fast());
    let result = engine()
        .run(&make_def("wf", vec![call_node("writes")]), &mut state)
        .unwrap();
    assert!(!result.all_succeeded);
    let run = b.p.get_run(&run_id).unwrap().unwrap();
    assert_eq!(run.status, WorkflowRunStatus::Cancelled);
    assert!(run.ended_at.is_some());
}

fn a_run_cancelling_before_it_starts_finishes_cancelled(b: Backend) {
    let run_id = new_run(&b);
    assert_eq!(
        b.p.update_run_status(
            &run_id,
            WorkflowRunStatus::Cancelling,
            None,
            None,
            chrono::Utc::now()
        )
        .unwrap(),
        RunStatusWrite::Applied
    );
    let count = Arc::new(AtomicUsize::new(0));
    let mut state = state_for(
        &b,
        &run_id,
        vec![Box::new(Counting(Arc::clone(&count)))],
        fast(),
    );
    let result = engine().run(&make_def("wf", vec![call_node("after")]), &mut state);
    assert!(
        matches!(result, Ok(ref r) if !r.all_succeeded) || result.is_err(),
        "{result:?}"
    );
    assert_eq!(status(&b, &run_id), WorkflowRunStatus::Cancelled);
}

/// Start `gate_then_after` and wait for its gate; returns (engine, run id, gate id,
/// handle, count of the step after the gate).
fn run_to_gate(b: &Backend) -> (Arc<FlowEngine>, String, String, Handle, Arc<AtomicUsize>) {
    let run_id = new_run(b);
    let count = Arc::new(AtomicUsize::new(0));
    let state = state_for(
        b,
        &run_id,
        vec![Box::new(Counting(Arc::clone(&count)))],
        fast(),
    );
    let engine = engine();
    let handle = spawn(&engine, gate_then_after(), state, false);
    let gate_id = wait_for_waiting_gate(b, &run_id, "approval");
    wait_until("the run to wait", || {
        status(b, &run_id) == WorkflowRunStatus::Waiting
    });
    (engine, run_id, gate_id, handle, count)
}

/// After a cancel at the gate: the run is cancelled, its gate row is `failed` with
/// `step_error = "cancelled"`, no row waits, and an answer to the gate changes nothing.
fn assert_cancelled_at_gate(b: &Backend, run_id: &str, gate_id: &str, count: &AtomicUsize) {
    assert_eq!(status(b, run_id), WorkflowRunStatus::Cancelled);
    assert!(b.p.get_run(run_id).unwrap().unwrap().waiting_on.is_none());
    assert_no_waiting_row(b, run_id);
    let gate = rows(b, run_id, "approval");
    assert_eq!(gate.len(), 1);
    assert_eq!(gate[0].id, gate_id);
    assert_eq!(gate[0].status, WorkflowStepStatus::Failed);
    assert_eq!(gate[0].step_error.as_deref(), Some("cancelled"));
    assert_eq!(count.load(Ordering::SeqCst), 0);

    let not_waiting = GateAnswer::NotWaiting {
        status: WorkflowStepStatus::Failed,
    };
    assert_eq!(
        b.p.approve_gate(
            run_id,
            gate_id,
            "late",
            Some("ok"),
            None,
            chrono::Utc::now(),
        )
        .unwrap(),
        not_waiting
    );
    assert_eq!(
        b.p.reject_gate(run_id, gate_id, "late", Some("no"), chrono::Utc::now())
            .unwrap(),
        not_waiting
    );
    let gate = &rows(b, run_id, "approval")[0];
    assert_eq!(gate.status, WorkflowStepStatus::Failed);
    assert!(gate.gate_approved_by.is_none());
    assert!(gate.gate_feedback.is_none());
}

fn cancel_run_at_a_gate_leaves_no_waiting_row(b: Backend) {
    let (engine, run_id, gate_id, handle, count) = run_to_gate(&b);
    engine
        .cancel_run(&run_id, CancellationReason::UserRequested(None))
        .unwrap();
    let result = handle.join().unwrap();
    assert!(
        matches!(result, Ok(ref r) if !r.all_succeeded),
        "{result:?}"
    );
    assert_cancelled_at_gate(&b, &run_id, &gate_id, &count);
}

fn a_host_cancel_at_a_gate_leaves_no_waiting_row(b: Backend) {
    // Another process writes Cancelling; the polling gate sees it and the run finishes.
    let (_engine, run_id, gate_id, handle, count) = run_to_gate(&b);
    assert_eq!(
        b.p.update_run_status(
            &run_id,
            WorkflowRunStatus::Cancelling,
            None,
            None,
            chrono::Utc::now()
        )
        .unwrap(),
        RunStatusWrite::Applied
    );
    let result = handle.join().unwrap();
    assert!(
        matches!(result, Ok(ref r) if !r.all_succeeded),
        "{result:?}"
    );
    assert_cancelled_at_gate(&b, &run_id, &gate_id, &count);
}

fn a_takeover_at_a_gate_leaves_one_gate_row(b: Backend) {
    let run_id = new_run(&b);
    let count = Arc::new(AtomicUsize::new(0));
    // Engine A polls slowly, so it is asleep while B takes the run over and finishes.
    let state_a = state_for(
        &b,
        &run_id,
        vec![Box::new(Counting(Arc::clone(&count)))],
        Duration::from_millis(300),
    );
    let handle_a = spawn(&engine(), gate_then_after(), state_a, false);
    let gate_id = wait_for_waiting_gate(&b, &run_id, "approval");
    let gen_a = b.p.get_run(&run_id).unwrap().unwrap().generation;

    // A host hands the run to engine B, which resumes at the gate.
    (b.release)(&run_id);
    let state_b = state_for(
        &b,
        &run_id,
        vec![Box::new(Counting(Arc::clone(&count)))],
        fast(),
    );
    let (polled_tx, polled_rx) = mpsc::channel();
    let engine_b = engine_with(SignalsPoll(Mutex::new(polled_tx)));
    let handle_b = spawn(&engine_b, gate_then_after(), state_b, true);
    // Wait for B's first poll of its resolver: B polls only after it has set the run
    // waiting itself. A's earlier wait names the same step and stays on the run until B
    // sets it running, so the run's status and `waiting_on` can't tell the two waits apart.
    polled_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("engine B polls its gate");
    let gate = rows(&b, &run_id, "approval");
    assert_eq!(gate.len(), 1, "B reuses the waiting row: {gate:?}");
    assert_eq!(gate[0].id, gate_id);
    assert_eq!(gate[0].status, WorkflowStepStatus::Waiting);
    let run = b.p.get_run(&run_id).unwrap().unwrap();
    assert_eq!(run.status, WorkflowRunStatus::Waiting);
    assert_ne!(run.generation, gen_a, "B holds the lease");
    let wait = run.waiting_on;
    assert!(
        matches!(&wait, Some(WaitingOn::Person(w)) if w.step_id.as_ref() == Some(&gate_id)),
        "the wait names the same row: {wait:?}"
    );

    assert_eq!(
        b.p.approve_gate(&run_id, &gate_id, "tester", None, None, chrono::Utc::now())
            .unwrap(),
        GateAnswer::Recorded
    );
    let result_b = handle_b.join().unwrap().expect("B finishes the run");
    assert!(result_b.all_succeeded);
    let result_a = handle_a.join().unwrap();
    assert!(
        matches!(
            result_a,
            Err(EngineError::Cancelled(CancellationReason::LeaseLost))
        ),
        "engine A lost the lease: {result_a:?}"
    );

    assert_eq!(status(&b, &run_id), WorkflowRunStatus::Completed);
    let gate = rows(&b, &run_id, "approval");
    assert_eq!(gate.len(), 1, "exactly one gate row: {gate:?}");
    assert_eq!(gate[0].status, WorkflowStepStatus::Completed);
    assert_eq!(gate[0].gate_approved_by.as_deref(), Some("tester"));
    assert_no_waiting_row(&b, &run_id);
    assert_eq!(count.load(Ordering::SeqCst), 1, "the next step ran once");
}

fn answering_a_decided_or_timed_out_gate_changes_nothing(b: Backend) {
    // Approved, then answered again.
    let (_engine, run_id, gate_id, handle, _count) = run_to_gate(&b);
    assert_eq!(
        b.p.approve_gate(
            &run_id,
            &gate_id,
            "alice",
            Some("ship it"),
            None,
            chrono::Utc::now(),
        )
        .unwrap(),
        GateAnswer::Recorded
    );
    assert!(handle.join().unwrap().unwrap().all_succeeded);
    let before = rows(&b, &run_id, "approval").remove(0);
    let completed = GateAnswer::NotWaiting {
        status: WorkflowStepStatus::Completed,
    };
    assert_eq!(
        b.p.reject_gate(&run_id, &gate_id, "bob", Some("no"), chrono::Utc::now())
            .unwrap(),
        completed
    );
    assert_eq!(
        b.p.approve_gate(
            &run_id,
            &gate_id,
            "bob",
            Some("again"),
            None,
            chrono::Utc::now(),
        )
        .unwrap(),
        completed
    );
    let after = rows(&b, &run_id, "approval").remove(0);
    assert_eq!(after.status, WorkflowStepStatus::Completed);
    assert_eq!(after.gate_approved_by, before.gate_approved_by);
    assert_eq!(after.gate_feedback.as_deref(), Some("ship it"));
    assert_eq!(after.gate_approved_at, before.gate_approved_at);

    // Timed out (on_timeout = continue), then answered.
    let run_id = new_run(&b);
    let WorkflowNode::Gate(mut gate) = gate_node("approval") else {
        unreachable!()
    };
    gate.timeout_secs = Some(0);
    gate.on_timeout = OnTimeout::Continue;
    let def = make_def("wf", vec![WorkflowNode::Gate(gate)]);
    let mut state = state_for(&b, &run_id, vec![], fast());
    assert!(engine().run(&def, &mut state).unwrap().all_succeeded);
    let gate_id = rows(&b, &run_id, "approval").remove(0).id;
    assert_eq!(
        b.p.approve_gate(&run_id, &gate_id, "late", None, None, chrono::Utc::now())
            .unwrap(),
        GateAnswer::NotWaiting {
            status: WorkflowStepStatus::TimedOut
        }
    );
    let row = rows(&b, &run_id, "approval").remove(0);
    assert_eq!(row.status, WorkflowStepStatus::TimedOut);
    assert!(row.gate_approved_by.is_none());
}

fn resume_reopens_a_stopped_run(b: Backend) {
    let run_id = new_run(&b);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let def = make_def("wf", vec![call_node("probe")]);
    // The run stopped before `probe` ran, as a host or an earlier engine left it.
    end_run(&b, &run_id, WorkflowRunStatus::Stopped);
    let executors = vec![status_probe(&b, &run_id, &seen)];
    assert_resume_completes(&b, &run_id, &def, executors, &seen);
}
