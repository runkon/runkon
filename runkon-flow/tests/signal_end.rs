//! #527: a step that a signal ended (SIGTERM, SIGINT or SIGHUP, or a script's exit 143, 130
//! or 129) is recorded only after a wait, so an engine that the same shutdown stops leaves
//! the step `running` and the run is resumed from it.
//!
//! Engine A stands for the engine the shutdown stops: it runs on its own thread with a wait
//! far longer than the test, and is taken over in the wait the way a host releases a dead
//! engine's run (`clear_lease_owner`), then resumed by engine B. The tests set the wait per
//! run (`set_signal_end_wait`), so none waits 10 real seconds.
#![cfg(unix)]

mod common;

use std::collections::HashMap;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use runkon_flow::cancellation::CancellationToken;
use runkon_flow::cancellation_reason::CancellationReason;
use runkon_flow::dsl::{ScriptNode, WorkflowDef, WorkflowNode};
use runkon_flow::engine::ExecutionState;
use runkon_flow::engine_error::EngineError;
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::test_helpers::{clear_signal_end_wait, set_signal_end_wait};
use runkon_flow::traits::action_executor::{
    ActionExecutor, ActionOutput, ActionParams, ActionRegistry, StepInfo,
};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::types::{StepFailureCause, WorkflowExecConfig, WorkflowResult, WorkflowRunStep};
use runkon_flow::{FlowEngine, FlowEngineBuilder};

use common::{call_node, make_def, make_persistence};

/// A wait far longer than any of these tests: a step that waited would not end in time.
const LONG_WAIT: Duration = Duration::from_secs(60);
/// The most a test waits for the engine to do what it must.
const DEADLINE: Duration = Duration::from_secs(20);
/// Time for an engine that doesn't wait to record the step, before a test checks it didn't.
const SETTLE: Duration = Duration::from_millis(500);

const STEP: &str = "check";
const LATER: &str = "after";
const AGENT: &str = "fixer";

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Clears a run's wait override when the test ends, however it ends.
struct WaitOverride(String);

impl WaitOverride {
    fn set(run_id: &str, wait: Duration) -> Self {
        set_signal_end_wait(run_id, wait);
        Self(run_id.to_string())
    }
}

impl Drop for WaitOverride {
    fn drop(&mut self) {
        clear_signal_end_wait(&self.0);
    }
}

fn script(name: &str, run: String, timeout: Option<u64>) -> WorkflowNode {
    WorkflowNode::Script(ScriptNode {
        name: name.to_string(),
        run,
        env: HashMap::new(),
        timeout,
        retries: 0,
        on_fail: None,
        as_identity: None,
        resource: None,
    })
}

/// A script that counts its runs in `dir/count` and writes its pid to `dir/pid`. On its
/// first run it does `first` (end itself with a signal); on a later one it does `later`.
fn first_run_then(dir: &Path, first: &str, later: &str) -> String {
    format!(
        "echo ran >> '{count}'; echo $$ > '{pid}'; \
         if [ ! -f '{marker}' ]; then touch '{marker}'; {first}; fi; {later}",
        count = dir.join("count").display(),
        pid = dir.join("pid").display(),
        marker = dir.join("first-done").display(),
    )
}

fn runs(dir: &Path) -> usize {
    std::fs::read_to_string(dir.join("count"))
        .map(|s| s.lines().count())
        .unwrap_or(0)
}

/// Whether the process whose pid is in `pid_file` has been reaped.
fn reaped(pid_file: &Path) -> bool {
    let Some(pid) = std::fs::read_to_string(pid_file)
        .ok()
        .and_then(|s| s.trim().parse::<libc::pid_t>().ok())
        .filter(|pid| *pid > 0)
    else {
        return false;
    };
    // SAFETY: signal 0 sends nothing and has no memory effects; `pid` is positive.
    let ret = unsafe { libc::kill(pid, 0) };
    ret == -1 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + DEADLINE;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

type MakeExecutors = Arc<dyn Fn() -> Vec<Box<dyn ActionExecutor>> + Send + Sync>;

fn no_executors() -> MakeExecutors {
    Arc::new(Vec::new)
}

fn build_engine(make: &MakeExecutors) -> FlowEngine {
    make()
        .into_iter()
        .fold(FlowEngineBuilder::new(), |b, e| b.action(e))
        .build()
        .expect("engine build")
}

/// A state for `run_id`, or for a new run when `None`.
fn new_state(
    p: &Arc<InMemoryWorkflowPersistence>,
    run_id: Option<&str>,
    make: &MakeExecutors,
) -> ExecutionState {
    let mut state = match run_id {
        Some(id) => runkon_flow::test_helpers::make_test_execution_state(
            Arc::clone(p) as Arc<dyn WorkflowPersistence>,
            id.to_string(),
        ),
        None => common::make_state("wf", Arc::clone(p), HashMap::new()),
    };
    state.action_registry = Arc::new(ActionRegistry::from_executors(
        common::named_executors(make()),
        None,
    ));
    state.workflow_name = "wf".to_string();
    state
}

fn rows(p: &InMemoryWorkflowPersistence, run_id: &str, step: &str) -> Vec<WorkflowRunStep> {
    p.get_steps(run_id)
        .unwrap()
        .into_iter()
        .filter(|s| s.step_name == step)
        .collect()
}

fn one_row(p: &InMemoryWorkflowPersistence, run_id: &str, step: &str) -> WorkflowRunStep {
    let mut rows = rows(p, run_id, step);
    assert_eq!(rows.len(), 1, "one row for '{step}': {rows:?}");
    rows.remove(0)
}

/// The engine the shutdown stops, running on its own thread.
struct EngineA {
    run_id: String,
    token: CancellationToken,
    handle: std::thread::JoinHandle<Result<WorkflowResult, EngineError>>,
    _wait: WaitOverride,
}

/// Start `def` on engine A, with a wait after a signal end far longer than the test.
fn spawn_engine_a(
    p: &Arc<InMemoryWorkflowPersistence>,
    def: &WorkflowDef,
    make: &MakeExecutors,
) -> EngineA {
    let (tx, rx) = mpsc::channel();
    let (p2, def2, make2) = (Arc::clone(p), def.clone(), Arc::clone(make));
    let handle = std::thread::spawn(move || {
        let engine = build_engine(&make2);
        let mut state = new_state(&p2, None, &make2);
        set_signal_end_wait(&state.workflow_run_id, LONG_WAIT);
        tx.send((state.workflow_run_id.clone(), state.cancellation.clone()))
            .unwrap();
        engine.run(&def2, &mut state)
    });
    let (run_id, token) = rx.recv_timeout(DEADLINE).unwrap();
    EngineA {
        _wait: WaitOverride(run_id.clone()),
        run_id,
        token,
        handle,
    }
}

/// The step ended but nothing was recorded: its row is `running` with no end, no later
/// step started, and engine A is still in the wait.
fn assert_left_running(p: &InMemoryWorkflowPersistence, a: &EngineA) {
    std::thread::sleep(SETTLE);
    assert!(!a.handle.is_finished(), "engine A is in the wait");
    let row = one_row(p, &a.run_id, STEP);
    assert_eq!(row.status, WorkflowStepStatus::Running, "{row:?}");
    assert!(row.ended_at.is_none(), "no end recorded: {row:?}");
    assert!(row.step_error.is_none(), "no error recorded: {row:?}");
    assert!(
        rows(p, &a.run_id, LATER).is_empty() && rows(p, &a.run_id, AGENT).is_empty(),
        "no later step started: {:?}",
        p.get_steps(&a.run_id).unwrap()
    );
    let run = p.get_run(&a.run_id).unwrap().unwrap();
    assert_eq!(run.status, WorkflowRunStatus::Running);
}

/// Take the run from engine A, as a host does for a dead engine, and resume it with engine
/// B. Then let engine A go, as its lost lease would: its late writes are refused.
fn take_over_and_resume(
    p: &Arc<InMemoryWorkflowPersistence>,
    a: EngineA,
    def: &WorkflowDef,
    make: &MakeExecutors,
) -> WorkflowResult {
    p.clear_lease_owner(&a.run_id, 60);
    let engine_b = build_engine(make);
    let mut state_b = new_state(p, Some(&a.run_id), make);
    let result = engine_b.resume(def, &mut state_b).expect("resume");

    a.token.cancel(CancellationReason::LeaseLost);
    let result_a = a.handle.join().unwrap();
    assert!(result_a.is_err(), "engine A lost the run: {result_a:?}");
    result
}

/// After the resume: the step ran again and completed, the later step ran, and the run
/// completed.
fn assert_resumed(p: &InMemoryWorkflowPersistence, run_id: &str, result: &WorkflowResult) {
    assert!(result.all_succeeded, "{result:?}");
    let steps = rows(p, run_id, STEP);
    assert!(
        steps
            .iter()
            .any(|s| s.status == WorkflowStepStatus::Completed),
        "the step ran again and completed: {steps:?}"
    );
    assert_eq!(
        one_row(p, run_id, LATER).status,
        WorkflowStepStatus::Completed
    );
    let run = p.get_run(run_id).unwrap().unwrap();
    assert_eq!(run.status, WorkflowRunStatus::Completed);
}

fn later_step() -> WorkflowNode {
    script(LATER, "true".to_string(), None)
}

// ---------------------------------------------------------------------------
// Ended within the wait: nothing recorded, and a resume runs the step again
// ---------------------------------------------------------------------------

#[test]
fn a_script_ended_by_sigterm_is_left_running_and_a_resume_runs_it_again() {
    let p = make_persistence();
    let dir = tempfile::tempdir().unwrap();
    let def = make_def(
        "wf",
        vec![
            script(
                STEP,
                first_run_then(dir.path(), "kill -TERM $$; sleep 5", "exit 0"),
                None,
            ),
            later_step(),
        ],
    );
    let make = no_executors();
    let a = spawn_engine_a(&p, &def, &make);
    wait_until("the first run's end", || reaped(&dir.path().join("pid")));
    assert_left_running(&p, &a);

    let run_id = a.run_id.clone();
    let result = take_over_and_resume(&p, a, &def, &make);
    assert_eq!(runs(dir.path()), 2, "the resume ran the step again");
    assert_resumed(&p, &run_id, &result);
}

#[test]
fn a_script_that_catches_sigterm_prints_an_output_and_exits_143_is_left_running() {
    let p = make_persistence();
    let dir = tempfile::tempdir().unwrap();
    // The trap prints an output with a marker, and the stop marker, then exits 143. On
    // the resumed run the script prints an output of its own.
    let caught = "trap 'echo \"<<<FLOW_OUTPUT>>>\"; \
                  echo \"{\\\"markers\\\":[\\\"from_the_trap\\\"],\\\"context\\\":\\\"trap\\\"}\"; \
                  echo \"<<<END_FLOW_OUTPUT>>>\"; echo \"FLOW_STOP: caught\" >&2; exit 143' TERM; \
                  kill -TERM $$; sleep 5";
    let later = "echo '<<<FLOW_OUTPUT>>>'; \
                 echo '{\"markers\":[\"second_run\"],\"context\":\"ok\"}'; \
                 echo '<<<END_FLOW_OUTPUT>>>'";
    let def = make_def(
        "wf",
        vec![
            script(STEP, first_run_then(dir.path(), caught, later), None),
            later_step(),
        ],
    );
    let make = no_executors();
    let a = spawn_engine_a(&p, &def, &make);
    wait_until("the first run's end", || reaped(&dir.path().join("pid")));
    assert_left_running(&p, &a);

    let run_id = a.run_id.clone();
    let result = take_over_and_resume(&p, a, &def, &make);
    assert_eq!(runs(dir.path()), 2, "the resume ran the step again");
    assert_resumed(&p, &run_id, &result);
    for row in rows(&p, &run_id, STEP) {
        assert_ne!(row.status, WorkflowStepStatus::Stopped, "{row:?}");
        assert!(
            !row.markers_out
                .unwrap_or_default()
                .contains("from_the_trap"),
            "what the caught script printed doesn't count"
        );
    }
}

/// An agent executor whose process is ended by SIGTERM on its first call, reported as the
/// runtimes do (`StepFailureCause::Signal`), and that succeeds on later calls.
struct AgentEndedOnce {
    calls: Arc<AtomicUsize>,
    ended: Arc<AtomicBool>,
}

impl ActionExecutor for AgentEndedOnce {
    fn name(&self) -> &str {
        AGENT
    }

    fn execute(
        &self,
        _ctx: &dyn RunContext,
        _info: &StepInfo,
        _params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) > 0 {
            return Ok(ActionOutput::default());
        }
        let status = std::process::Command::new("sh")
            .args(["-c", "kill -TERM $$; sleep 5"])
            .status()
            .expect("sh must be available");
        let signal = status
            .signal()
            .expect("the agent's process died of a signal");
        self.ended.store(true, Ordering::SeqCst);
        Err(EngineError::StepFailed {
            message: format!("agent was ended by signal {signal} (SIGTERM) without result"),
            cause: StepFailureCause::Signal { signal },
        })
    }
}

#[test]
fn an_agent_step_whose_process_sigterm_ended_is_left_running_and_a_resume_runs_it_again() {
    let p = make_persistence();
    let calls = Arc::new(AtomicUsize::new(0));
    let ended = Arc::new(AtomicBool::new(false));
    let make: MakeExecutors = {
        let (calls, ended) = (Arc::clone(&calls), Arc::clone(&ended));
        Arc::new(move || {
            vec![Box::new(AgentEndedOnce {
                calls: Arc::clone(&calls),
                ended: Arc::clone(&ended),
            }) as Box<dyn ActionExecutor>]
        })
    };
    let def = make_def("wf", vec![call_node(AGENT), later_step()]);
    let a = spawn_engine_a(&p, &def, &make);
    wait_until("the agent's end", || ended.load(Ordering::SeqCst));

    std::thread::sleep(SETTLE);
    assert!(!a.handle.is_finished(), "engine A is in the wait");
    let row = one_row(&p, &a.run_id, AGENT);
    assert_eq!(row.status, WorkflowStepStatus::Running, "{row:?}");
    assert!(row.ended_at.is_none(), "no end recorded: {row:?}");
    assert!(row.failure_cause.is_none(), "no cause recorded: {row:?}");
    assert!(
        rows(&p, &a.run_id, LATER).is_empty(),
        "no later step started"
    );

    let run_id = a.run_id.clone();
    let result = take_over_and_resume(&p, a, &def, &make);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the resume ran the agent again"
    );
    assert!(result.all_succeeded, "{result:?}");
    assert!(rows(&p, &run_id, AGENT)
        .iter()
        .any(|s| s.status == WorkflowStepStatus::Completed));
    assert_eq!(
        one_row(&p, &run_id, LATER).status,
        WorkflowStepStatus::Completed
    );
}

// ---------------------------------------------------------------------------
// The engine lives on: the step fails after the wait
// ---------------------------------------------------------------------------

#[test]
fn a_script_ended_by_sigterm_while_the_engine_lives_on_fails_with_the_signal() {
    let p = make_persistence();
    let wait = Duration::from_millis(300);
    let def = make_def(
        "wf",
        vec![
            script(STEP, "kill -TERM $$; sleep 5".to_string(), None),
            later_step(),
        ],
    );
    let make = no_executors();
    let engine = build_engine(&make);
    let mut state = new_state(&p, None, &make);
    let run_id = state.workflow_run_id.clone();
    let _wait = WaitOverride::set(&run_id, wait);

    let start = Instant::now();
    let result = engine.run(&def, &mut state);
    let elapsed = start.elapsed();

    assert!(
        !result.map(|r| r.all_succeeded).unwrap_or(false),
        "the run fails"
    );
    let row = one_row(&p, &run_id, STEP);
    assert_eq!(row.status, WorkflowStepStatus::Failed, "{row:?}");
    assert!(row.ended_at.is_some());
    let error = row.step_error.unwrap_or_default();
    assert!(
        error.contains("signal 15") && error.contains("SIGTERM"),
        "the error names the signal: {error}"
    );
    assert_eq!(
        row.failure_cause,
        Some(StepFailureCause::Signal { signal: 15 }),
        "the signal is the cause of the failure"
    );
    assert!(elapsed >= wait, "the engine waited first: {elapsed:?}");
    assert!(rows(&p, &run_id, LATER).is_empty(), "no later step started");
}

/// The agent's cause is kept on the row that failed after the wait.
#[test]
fn an_agent_ended_by_sigterm_while_the_engine_lives_on_fails_with_the_signal_cause() {
    let p = make_persistence();
    let wait = Duration::from_millis(300);
    let make: MakeExecutors = {
        let calls = Arc::new(AtomicUsize::new(0));
        let ended = Arc::new(AtomicBool::new(false));
        Arc::new(move || {
            vec![Box::new(AgentEndedOnce {
                calls: Arc::clone(&calls),
                ended: Arc::clone(&ended),
            }) as Box<dyn ActionExecutor>]
        })
    };
    let def = make_def("wf", vec![call_node(AGENT)]);
    let engine = build_engine(&make);
    let mut state = new_state(&p, None, &make);
    let run_id = state.workflow_run_id.clone();
    let _wait = WaitOverride::set(&run_id, wait);

    let start = Instant::now();
    let _ = engine.run(&def, &mut state);
    let elapsed = start.elapsed();

    let row = one_row(&p, &run_id, AGENT);
    assert_eq!(row.status, WorkflowStepStatus::Failed, "{row:?}");
    assert_eq!(
        row.failure_cause,
        Some(StepFailureCause::Signal { signal: 15 })
    );
    assert!(elapsed >= wait, "the engine waited first: {elapsed:?}");
}

// ---------------------------------------------------------------------------
// Ended by the engine itself: recorded without the wait
// ---------------------------------------------------------------------------

/// Run `def` with a wait far longer than the test, `during` doing something to the run
/// once `started` exists. Returns the run id, the run's result and how long it took.
fn run_with_long_wait(
    p: &Arc<InMemoryWorkflowPersistence>,
    def: &WorkflowDef,
    make: &MakeExecutors,
    exec_config: WorkflowExecConfig,
    started: impl Fn() -> bool + Send + 'static,
    during: impl FnOnce(&FlowEngine, &str) + Send + 'static,
) -> (String, Result<WorkflowResult, EngineError>, Duration) {
    let engine = Arc::new(build_engine(make));
    let mut state = new_state(p, None, make);
    state.exec_config = exec_config;
    let run_id = state.workflow_run_id.clone();
    let _wait = WaitOverride::set(&run_id, LONG_WAIT);
    let actor = {
        let (engine, run_id) = (Arc::clone(&engine), run_id.clone());
        std::thread::spawn(move || {
            wait_until("the step to start", started);
            during(&engine, &run_id);
        })
    };
    let start = Instant::now();
    let result = engine.run(def, &mut state);
    let elapsed = start.elapsed();
    actor.join().unwrap();
    (run_id, result, elapsed)
}

fn file_exists(path: std::path::PathBuf) -> impl Fn() -> bool + Send + 'static {
    move || path.exists()
}

fn assert_no_wait(elapsed: Duration) {
    assert!(
        elapsed < DEADLINE,
        "recorded without the {LONG_WAIT:?} wait, in {elapsed:?}"
    );
}

#[test]
fn a_cancel_is_recorded_without_the_wait() {
    let p = make_persistence();
    let dir = tempfile::tempdir().unwrap();
    let started = dir.path().join("started");
    let def = make_def(
        "wf",
        vec![
            script(
                STEP,
                format!("touch '{}'; sleep 30", started.display()),
                None,
            ),
            later_step(),
        ],
    );
    let (run_id, _, elapsed) = run_with_long_wait(
        &p,
        &def,
        &no_executors(),
        WorkflowExecConfig::default(),
        file_exists(started),
        |engine, run_id| {
            engine
                .cancel_run(run_id, CancellationReason::UserRequested(None))
                .unwrap();
        },
    );
    assert_no_wait(elapsed);
    let row = one_row(&p, &run_id, STEP);
    assert_eq!(row.status, WorkflowStepStatus::Failed, "{row:?}");
    assert_eq!(row.step_error.as_deref(), Some("cancelled"));
}

#[test]
fn a_time_limit_is_recorded_without_the_wait() {
    let p = make_persistence();
    let def = make_def(
        "wf",
        vec![script(STEP, "sleep 30".to_string(), Some(1)), later_step()],
    );
    let (run_id, _, elapsed) = run_with_long_wait(
        &p,
        &def,
        &no_executors(),
        WorkflowExecConfig::default(),
        || true,
        |_, _| {},
    );
    assert_no_wait(elapsed);
    let row = one_row(&p, &run_id, STEP);
    assert_eq!(row.status, WorkflowStepStatus::Failed, "{row:?}");
    let error = row.step_error.unwrap_or_default();
    assert!(error.contains("timed out"), "{error}");
}

#[test]
fn a_lost_lease_is_acted_on_without_the_wait() {
    let p = make_persistence();
    let dir = tempfile::tempdir().unwrap();
    let started = dir.path().join("started");
    let def = make_def(
        "wf",
        vec![
            script(
                STEP,
                format!("touch '{}'; sleep 30", started.display()),
                None,
            ),
            later_step(),
        ],
    );
    let stealer = Arc::clone(&p);
    let (run_id, result, elapsed) = run_with_long_wait(
        &p,
        &def,
        &no_executors(),
        WorkflowExecConfig {
            lease_refresh_interval: Duration::from_millis(50),
            ..WorkflowExecConfig::default()
        },
        file_exists(started),
        move |_, run_id| stealer.expire_and_steal_lease(run_id, "another-engine"),
    );
    assert_no_wait(elapsed);
    assert!(
        result.is_err(),
        "the engine stops on the lost lease: {result:?}"
    );
    assert!(rows(&p, &run_id, LATER).is_empty(), "no later step started");
}

/// An agent that blocks until the test has cancelled its run, then reports that its
/// process was ended by SIGTERM, as an agent the run's cancel killed would.
struct AgentEndedByTheCancel {
    started: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
}

impl ActionExecutor for AgentEndedByTheCancel {
    fn name(&self) -> &str {
        AGENT
    }

    fn execute(
        &self,
        _ctx: &dyn RunContext,
        _info: &StepInfo,
        _params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        self.started.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + DEADLINE;
        while !self.cancelled.load(Ordering::SeqCst) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        Err(EngineError::StepFailed {
            message: "agent was ended by signal 15 (SIGTERM) without result".to_string(),
            cause: StepFailureCause::Signal { signal: 15 },
        })
    }
}

#[test]
fn an_agent_the_cancel_ended_is_recorded_without_the_wait() {
    let p = make_persistence();
    let started = Arc::new(AtomicBool::new(false));
    let cancelled = Arc::new(AtomicBool::new(false));
    let make: MakeExecutors = {
        let (started, cancelled) = (Arc::clone(&started), Arc::clone(&cancelled));
        Arc::new(move || {
            vec![Box::new(AgentEndedByTheCancel {
                started: Arc::clone(&started),
                cancelled: Arc::clone(&cancelled),
            }) as Box<dyn ActionExecutor>]
        })
    };
    let def = make_def("wf", vec![call_node(AGENT), later_step()]);
    let seen = Arc::clone(&started);
    let (run_id, _, elapsed) = run_with_long_wait(
        &p,
        &def,
        &make,
        WorkflowExecConfig::default(),
        move || seen.load(Ordering::SeqCst),
        move |engine, run_id| {
            engine
                .cancel_run(run_id, CancellationReason::UserRequested(None))
                .unwrap();
            cancelled.store(true, Ordering::SeqCst);
        },
    );
    assert_no_wait(elapsed);
    let row = one_row(&p, &run_id, AGENT);
    assert_eq!(row.status, WorkflowStepStatus::Failed, "{row:?}");
    assert_eq!(row.step_error.as_deref(), Some("cancelled"));
    assert!(rows(&p, &run_id, LATER).is_empty(), "no later step started");
}
