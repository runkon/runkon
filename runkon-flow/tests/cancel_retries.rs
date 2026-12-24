//! Cancelling a run while a step with `retries` runs starts no retry (#301).
//!
//! The executors here act like a host's agent that the cancel killed: they block until the
//! root run is cancelled in the store, then return a plain error (or, for a late success,
//! `Ok`). The interrupted attempt's row is `failed` with `step_error = "cancelled"`, no
//! retry, `on_fail` or later step runs, and no row of the cancelled run reads `completed`.

mod common;

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use runkon_flow::cancellation_reason::CancellationReason;
use runkon_flow::dsl::{parse_workflow_str, ScriptNode, WorkflowDef, WorkflowNode};
use runkon_flow::engine::ExecutionState;
use runkon_flow::engine::{ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner};
use runkon_flow::engine_error::{EngineError, Result as EngineResult};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::traits::action_executor::{ActionOutput, ActionParams, ActionRegistry, StepInfo};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::{NewRun, RunStatusWrite};
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::types::{WorkflowResult, WorkflowRun, WorkflowRunStep};
use runkon_flow::{FlowEngine, FlowEngineBuilder};

use common::{named_executors, ActionExecutor, MockItemProvider};

/// How long an executor waits for the cancel before giving up.
const CANCEL_WAIT: Duration = Duration::from_secs(10);

/// `result_text` of an attempt that succeeded after its run was cancelled.
const FINISHED_AFTER_CANCEL: &str = "cancelled after the attempt finished";

// ---------------------------------------------------------------------------
// Executors
// ---------------------------------------------------------------------------

/// What a blocking executor does once its run is cancelled.
#[derive(Clone, Copy)]
enum AfterCancel {
    /// Return a plain error, as a host's agent that the cancel killed does.
    Fail,
    /// Return `Ok`, as an agent that finished on its own after the cancel does.
    Succeed,
}

/// Tells the test it started, blocks until the root run is cancelled in the store, then
/// fails or succeeds. Counts its calls.
struct BlocksUntilCancelled {
    label: &'static str,
    then: AfterCancel,
    p: Arc<dyn WorkflowPersistence>,
    root: String,
    calls: Arc<AtomicUsize>,
    started: Mutex<Sender<()>>,
}

impl ActionExecutor for BlocksUntilCancelled {
    fn name(&self) -> &str {
        self.label
    }

    fn execute(
        &self,
        _ctx: &dyn RunContext,
        _info: &StepInfo,
        _params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        // The test may have stopped listening after the first start.
        let _ = self.started.lock().unwrap().send(());
        let deadline = Instant::now() + CANCEL_WAIT;
        while !self.p.is_run_cancelled(&self.root).unwrap_or(false) {
            if Instant::now() > deadline {
                return Err(EngineError::Workflow("the run was never cancelled".into()));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        match self.then {
            AfterCancel::Fail => Err(EngineError::Workflow("agent killed".into())),
            AfterCancel::Succeed => Ok(ActionOutput::default()),
        }
    }
}

/// Counts its calls and succeeds.
struct Counting {
    label: &'static str,
    calls: Arc<AtomicUsize>,
}

impl ActionExecutor for Counting {
    fn name(&self) -> &str {
        self.label
    }

    fn execute(
        &self,
        _ctx: &dyn RunContext,
        _info: &StepInfo,
        _params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ActionOutput::default())
    }
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

/// How the test cancels the root run once the blocking step has started.
#[derive(Clone, Copy)]
enum CancelBy {
    /// Another process writes `cancelling` to the run in the store.
    Host,
    /// `FlowEngine::cancel_run` on the root run.
    Engine,
}

struct Counters {
    killed: Arc<AtomicUsize>,
    late: Arc<AtomicUsize>,
    after: Arc<AtomicUsize>,
    fixer: Arc<AtomicUsize>,
}

struct Harness {
    p: Arc<dyn WorkflowPersistence>,
    root: String,
    counters: Counters,
    started_tx: Sender<()>,
}

impl Harness {
    fn new(p: Arc<dyn WorkflowPersistence>, root_name: &str) -> (Self, Receiver<()>) {
        let root = new_run(p.as_ref(), root_name, None).id;
        let (started_tx, started_rx) = mpsc::channel();
        let h = Harness {
            p,
            root,
            counters: Counters {
                killed: Arc::new(AtomicUsize::new(0)),
                late: Arc::new(AtomicUsize::new(0)),
                after: Arc::new(AtomicUsize::new(0)),
                fixer: Arc::new(AtomicUsize::new(0)),
            },
            started_tx,
        };
        (h, started_rx)
    }

    fn executors(&self) -> Vec<Box<dyn ActionExecutor>> {
        let blocking = |label, then, calls: &Arc<AtomicUsize>| {
            Box::new(BlocksUntilCancelled {
                label,
                then,
                p: Arc::clone(&self.p),
                root: self.root.clone(),
                calls: Arc::clone(calls),
                started: Mutex::new(self.started_tx.clone()),
            }) as Box<dyn ActionExecutor>
        };
        vec![
            blocking("killed", AfterCancel::Fail, &self.counters.killed),
            blocking("late", AfterCancel::Succeed, &self.counters.late),
            Box::new(Counting {
                label: "after",
                calls: Arc::clone(&self.counters.after),
            }),
            Box::new(Counting {
                label: "fixer",
                calls: Arc::clone(&self.counters.fixer),
            }),
        ]
    }

    fn registry(&self) -> Arc<ActionRegistry> {
        Arc::new(ActionRegistry::from_executors(
            named_executors(self.executors()),
            None,
        ))
    }

    fn engine(&self) -> Arc<FlowEngine> {
        let builder = self
            .executors()
            .into_iter()
            .fold(FlowEngineBuilder::new(), |b, e| b.action(e));
        Arc::new(builder.build().expect("engine build"))
    }

    fn state(&self, run_id: &str, name: &str) -> ExecutionState {
        let mut state = runkon_flow::test_helpers::make_test_execution_state(
            Arc::clone(&self.p),
            run_id.to_string(),
        );
        state.action_registry = self.registry();
        state.workflow_name = name.to_string();
        state
    }

    fn status(&self, run_id: &str) -> WorkflowRunStatus {
        self.p.get_run(run_id).unwrap().unwrap().status
    }

    fn rows(&self, run_id: &str, name: &str) -> Vec<WorkflowRunStep> {
        self.p
            .get_steps(run_id)
            .unwrap()
            .into_iter()
            .filter(|s| s.step_name == name)
            .collect()
    }
}

fn new_run(p: &dyn WorkflowPersistence, name: &str, parent: Option<&str>) -> WorkflowRun {
    p.create_run(
        NewRun {
            workflow_name: name.to_string(),
            parent_run_id: parent.unwrap_or_default().to_string(),
            parent_workflow_run_id: parent.map(str::to_string),
            dry_run: false,
            trigger: "test".to_string(),
            definition_snapshot: None,
        },
        chrono::Utc::now(),
    )
    .expect("create_run")
}

fn memory() -> Arc<dyn WorkflowPersistence> {
    Arc::new(InMemoryWorkflowPersistence::new())
}

#[cfg(feature = "sqlite")]
fn sqlite() -> Arc<dyn WorkflowPersistence> {
    use runkon_flow::{create_canonical_schema, SqliteWorkflowPersistence};
    let conn = runkon_test_support::sql::memory_conn();
    conn.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
    create_canonical_schema(&conn).unwrap();
    Arc::new(SqliteWorkflowPersistence::from_shared_connection(Arc::new(
        Mutex::new(conn),
    )))
}

fn parse(src: &str) -> WorkflowDef {
    parse_workflow_str(src, "test.wf").expect("DSL should parse")
}

/// Cancel the root run once the first blocking step reports that it started.
fn spawn_canceller(
    h: &Harness,
    engine: &Arc<FlowEngine>,
    started_rx: Receiver<()>,
    by: CancelBy,
) -> std::thread::JoinHandle<()> {
    let p = Arc::clone(&h.p);
    let root = h.root.clone();
    let engine = Arc::clone(engine);
    std::thread::spawn(move || {
        started_rx
            .recv_timeout(CANCEL_WAIT)
            .expect("the blocking step started");
        cancel_root(p.as_ref(), &engine, &root, by);
    })
}

fn cancel_root(p: &dyn WorkflowPersistence, engine: &FlowEngine, root: &str, by: CancelBy) {
    match by {
        CancelBy::Host => {
            let write = p
                .update_run_status(
                    root,
                    WorkflowRunStatus::Cancelling,
                    None,
                    None,
                    chrono::Utc::now(),
                )
                .expect("host cancel");
            assert_eq!(write, RunStatusWrite::Applied);
        }
        CancelBy::Engine => engine
            .cancel_run(root, CancellationReason::UserRequested(None))
            .expect("cancel_run"),
    }
}

/// Run `def` as the root run, cancelling it `by` once its blocking step starts.
fn run_and_cancel(h: &Harness, started_rx: Receiver<()>, def: &WorkflowDef, by: CancelBy) {
    let engine = h.engine();
    let canceller = spawn_canceller(h, &engine, started_rx, by);
    let mut state = h.state(&h.root, &def.name);
    let result = engine.run(def, &mut state);
    canceller.join().unwrap();
    let result = result.expect("the run returns a result");
    assert!(!result.all_succeeded);
}

/// The one row of `name` on `run_id` is failed with `step_error = "cancelled"`.
fn assert_one_cancelled_row(h: &Harness, run_id: &str, name: &str) -> WorkflowRunStep {
    let rows = h.rows(run_id, name);
    assert_eq!(rows.len(), 1, "one attempt row for '{name}': {rows:?}");
    let row = rows.into_iter().next().unwrap();
    assert_eq!(row.status, WorkflowStepStatus::Failed, "{row:?}");
    assert_eq!(row.step_error.as_deref(), Some("cancelled"), "{row:?}");
    assert_eq!(row.retry_count, 0, "{row:?}");
    row
}

fn assert_no_completed_row(h: &Harness, run_id: &str) {
    let steps = h.p.get_steps(run_id).unwrap();
    assert!(
        !steps
            .iter()
            .any(|s| s.status == WorkflowStepStatus::Completed),
        "no row of a cancelled run may be completed: {steps:?}"
    );
}

fn assert_root_cancelled(h: &Harness) {
    assert_eq!(h.status(&h.root), WorkflowRunStatus::Cancelled);
    assert_eq!(
        h.counters.after.load(Ordering::SeqCst),
        0,
        "a later step ran"
    );
    assert_eq!(h.counters.fixer.load(Ordering::SeqCst), 0, "on_fail ran");
    assert_no_completed_row(h, &h.root);
}

// ---------------------------------------------------------------------------
// call
// ---------------------------------------------------------------------------

fn call_with_retries_is_not_retried(p: Arc<dyn WorkflowPersistence>, by: CancelBy) {
    let (h, started_rx) = Harness::new(p, "top");
    let def = parse("workflow top {\n  call killed { retries = 2 }\n  call after\n}");
    run_and_cancel(&h, started_rx, &def, by);
    assert_eq!(h.counters.killed.load(Ordering::SeqCst), 1, "no retry");
    assert_one_cancelled_row(&h, &h.root, "killed");
    assert_root_cancelled(&h);
}

#[test]
fn call_with_retries_host_cancel_starts_no_retry() {
    call_with_retries_is_not_retried(memory(), CancelBy::Host);
}

#[test]
fn call_with_retries_cancel_run_starts_no_retry() {
    call_with_retries_is_not_retried(memory(), CancelBy::Engine);
}

#[cfg(feature = "sqlite")]
#[test]
fn call_with_retries_host_cancel_starts_no_retry_sqlite() {
    call_with_retries_is_not_retried(sqlite(), CancelBy::Host);
}

#[cfg(feature = "sqlite")]
#[test]
fn call_with_retries_cancel_run_starts_no_retry_sqlite() {
    call_with_retries_is_not_retried(sqlite(), CancelBy::Engine);
}

#[test]
fn call_with_on_fail_runs_no_on_fail_agent() {
    for by in [CancelBy::Host, CancelBy::Engine] {
        let (h, started_rx) = Harness::new(memory(), "top");
        let def =
            parse("workflow top {\n  call killed { retries = 1 on_fail = fixer }\n  call after\n}");
        run_and_cancel(&h, started_rx, &def, by);
        assert_eq!(h.counters.killed.load(Ordering::SeqCst), 1, "no retry");
        assert_one_cancelled_row(&h, &h.root, "killed");
        assert!(h.rows(&h.root, "fixer").is_empty(), "no on_fail row");
        assert_root_cancelled(&h);
    }
}

#[test]
fn call_that_finishes_after_the_cancel_is_not_recorded_completed() {
    for by in [CancelBy::Host, CancelBy::Engine] {
        let (h, started_rx) = Harness::new(memory(), "top");
        let def = parse("workflow top {\n  call late { retries = 2 }\n  call after\n}");
        run_and_cancel(&h, started_rx, &def, by);
        assert_eq!(h.counters.late.load(Ordering::SeqCst), 1);
        let row = assert_one_cancelled_row(&h, &h.root, "late");
        assert_eq!(row.result_text.as_deref(), Some(FINISHED_AFTER_CANCEL));
        assert_root_cancelled(&h);
    }
}

// ---------------------------------------------------------------------------
// script
// ---------------------------------------------------------------------------

/// A script that appends to `count`, signals `started`, waits for `cancelled` to exist,
/// then exits with `exit_code`.
fn blocking_script(name: &str, dir: &Path, retries: u32, exit_code: i32) -> WorkflowNode {
    let count = dir.join("count");
    let started = dir.join("started");
    let cancelled = dir.join("cancelled");
    WorkflowNode::Script(ScriptNode {
        name: name.to_string(),
        run: format!(
            "echo ran >> '{count}'; touch '{started}'; i=0; \
             while [ ! -f '{cancelled}' ] && [ $i -lt 400 ]; do sleep 0.025; i=$((i+1)); done; \
             exit {exit_code}",
            count = count.display(),
            started = started.display(),
            cancelled = cancelled.display(),
        ),
        env: HashMap::new(),
        timeout: None,
        retries,
        on_fail: None,
        as_identity: None,
        resource: None,
    })
}

fn wait_for_file(path: &Path) {
    let deadline = Instant::now() + CANCEL_WAIT;
    while !path.exists() {
        assert!(Instant::now() < deadline, "timed out waiting for {path:?}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Run a `blocking_script` step, cancelling the run `by` while it runs, and check that it
/// ran once and left one cancelled row, which is returned.
fn run_cancelled_script(by: CancelBy, exit_code: i32) -> WorkflowRunStep {
    let dir = tempfile::tempdir().unwrap();
    let (h, _started_rx) = Harness::new(memory(), "top");
    let def = common::make_def(
        "top",
        vec![
            blocking_script("s", dir.path(), 2, exit_code),
            common::call_node("after"),
        ],
    );
    let engine = h.engine();
    let canceller = {
        let p = Arc::clone(&h.p);
        let root = h.root.clone();
        let engine = Arc::clone(&engine);
        let dir = dir.path().to_path_buf();
        std::thread::spawn(move || {
            wait_for_file(&dir.join("started"));
            cancel_root(p.as_ref(), &engine, &root, by);
            std::fs::write(dir.join("cancelled"), "").unwrap();
        })
    };
    let mut state = h.state(&h.root, "top");
    let result = engine.run(&def, &mut state);
    canceller.join().unwrap();
    assert!(!result.expect("the run returns a result").all_succeeded);

    let runs = std::fs::read_to_string(dir.path().join("count")).unwrap();
    assert_eq!(runs.lines().count(), 1, "no retry");
    let row = assert_one_cancelled_row(&h, &h.root, "s");
    assert_root_cancelled(&h);
    row
}

#[test]
fn script_with_retries_is_not_retried() {
    for by in [CancelBy::Host, CancelBy::Engine] {
        run_cancelled_script(by, 1);
    }
}

/// A script that writes its pid to `pid`, appends to `count` and exits 0 at once. Its
/// output goes to /dev/null first, so the executor's output readers are done before it
/// exits.
#[cfg(unix)]
fn finishing_script(name: &str, dir: &Path) -> WorkflowNode {
    WorkflowNode::Script(ScriptNode {
        name: name.to_string(),
        run: format!(
            "exec >/dev/null 2>&1; echo $$ > '{pid}'; echo ran >> '{count}'; exit 0",
            pid = dir.join("pid").display(),
            count = dir.join("count").display(),
        ),
        env: HashMap::new(),
        timeout: None,
        retries: 2,
        on_fail: None,
        as_identity: None,
        resource: None,
    })
}

/// Whether the process whose pid is in `pid_file` has been reaped. A missing or partly
/// written file, and a zombie not yet waited for, answer false.
#[cfg(unix)]
fn reaped(pid_file: &Path) -> bool {
    let Some(pid) = std::fs::read_to_string(pid_file)
        .ok()
        .and_then(|s| s.trim().parse::<libc::pid_t>().ok())
        .filter(|pid| *pid > 0)
    else {
        return false;
    };
    // SAFETY: `kill` with signal 0 sends no signal and has no memory effects; it only
    // reports whether `pid` names a process, and `pid` is positive.
    let ret = unsafe { libc::kill(pid, 0) };
    ret == -1 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

/// Run a `finishing_script` step and cancel the run `by` only once the script has ended,
/// then check that it ran once and left one cancelled row, which is returned.
///
/// The order is certain: the cancel fires from inside a store read of the root's cancel
/// state, and only once the shell has been reaped. Until then the token isn't set and the
/// store doesn't read `cancelling`, so the executor's monitor can't see the cancel while
/// the script runs. The monitor loop ends at the reap (`try_wait`), and the first store
/// read after it is the executor's check after the attempt, which then sees the cancel.
#[cfg(unix)]
fn run_script_cancelled_after_its_end(by: CancelBy) -> WorkflowRunStep {
    use std::sync::atomic::AtomicBool;
    use std::sync::Weak;

    use runkon_flow::test_helpers::CountingPersistence;

    let dir = tempfile::tempdir().unwrap();
    let p = Arc::new(CountingPersistence::new());
    let (h, _started_rx) = Harness::new(p.clone() as Arc<dyn WorkflowPersistence>, "top");
    let def = common::make_def(
        "top",
        vec![
            finishing_script("s", dir.path()),
            common::call_node("after"),
        ],
    );
    let engine = h.engine();
    let fired = Arc::new(AtomicBool::new(false));
    {
        // Weak, so the store and the engine don't keep each other alive through the hook.
        let store: Weak<CountingPersistence> = Arc::downgrade(&p);
        let engine = Arc::downgrade(&engine);
        let fired = Arc::clone(&fired);
        let root = h.root.clone();
        let pid_file = dir.path().join("pid");
        p.set_cancel_read_hook(move |run_id| {
            if run_id != root || fired.load(Ordering::SeqCst) || !reaped(&pid_file) {
                return;
            }
            // Set before cancelling: `cancel_run` may read the cancel state again.
            if fired.swap(true, Ordering::SeqCst) {
                return;
            }
            let (Some(store), Some(engine)) = (store.upgrade(), engine.upgrade()) else {
                return;
            };
            cancel_root(store.as_ref(), &engine, &root, by);
        });
    }
    let mut state = h.state(&h.root, "top");
    let result = engine.run(&def, &mut state);
    assert!(
        fired.load(Ordering::SeqCst),
        "the cancel fired after the script ended"
    );
    assert!(!result.expect("the run returns a result").all_succeeded);

    let runs = std::fs::read_to_string(dir.path().join("count")).unwrap();
    assert_eq!(runs.lines().count(), 1, "no retry");
    let row = assert_one_cancelled_row(&h, &h.root, "s");
    assert_root_cancelled(&h);
    row
}

#[cfg(unix)]
#[test]
fn script_that_finishes_after_the_cancel_is_not_recorded_completed() {
    for by in [CancelBy::Host, CancelBy::Engine] {
        let row = run_script_cancelled_after_its_end(by);
        assert_eq!(row.result_text.as_deref(), Some(FINISHED_AFTER_CANCEL));
    }
}

// ---------------------------------------------------------------------------
// parallel
// ---------------------------------------------------------------------------

#[test]
fn parallel_branch_with_retries_is_not_retried() {
    for by in [CancelBy::Host, CancelBy::Engine] {
        let (h, started_rx) = Harness::new(memory(), "top");
        let def = parse(
            "workflow top {\n  parallel {\n    call killed { retries = 2 }\n  }\n  call after\n}",
        );
        run_and_cancel(&h, started_rx, &def, by);
        assert_eq!(h.counters.killed.load(Ordering::SeqCst), 1, "no retry");
        let row = assert_one_cancelled_row(&h, &h.root, "killed");
        let text = row.result_text.unwrap_or_default();
        assert!(text.contains("agent killed"), "attempt error lost: {text}");
        assert_root_cancelled(&h);
    }
}

#[test]
fn parallel_branch_that_finishes_after_the_cancel_is_not_recorded_completed() {
    for by in [CancelBy::Host, CancelBy::Engine] {
        let (h, started_rx) = Harness::new(memory(), "top");
        let def = parse(
            "workflow top {\n  parallel {\n    call late { retries = 2 }\n  }\n  call after\n}",
        );
        run_and_cancel(&h, started_rx, &def, by);
        assert_eq!(h.counters.late.load(Ordering::SeqCst), 1);
        let row = assert_one_cancelled_row(&h, &h.root, "late");
        assert_eq!(row.result_text.as_deref(), Some(FINISHED_AFTER_CANCEL));
        assert_root_cancelled(&h);
    }
}

// ---------------------------------------------------------------------------
// call workflow and foreach children
// ---------------------------------------------------------------------------

/// Runs child workflows on the real engine, recording each child run's id.
struct ChildRunner {
    engine: Arc<FlowEngine>,
    p: Arc<dyn WorkflowPersistence>,
    registry: Arc<ActionRegistry>,
    defs: HashMap<String, WorkflowDef>,
    child_runs: Arc<Mutex<Vec<String>>>,
}

impl ChildWorkflowRunner for ChildRunner {
    fn execute_child(
        &self,
        workflow_name: &str,
        parent_ctx: &ChildWorkflowContext,
        params: ChildWorkflowInput,
    ) -> EngineResult<WorkflowResult> {
        let def = self.defs.get(workflow_name).expect("unknown child def");
        let run = new_run(
            self.p.as_ref(),
            workflow_name,
            Some(&parent_ctx.workflow_run_id),
        );
        self.child_runs.lock().unwrap().push(run.id.clone());
        let mut state = runkon_flow::test_helpers::make_test_execution_state(
            Arc::clone(&self.p),
            run.id.clone(),
        );
        state.action_registry = Arc::clone(&self.registry);
        state.workflow_name = workflow_name.to_string();
        state.inputs = params.inputs;
        state.parent_run_id = parent_ctx.workflow_run_id.clone();
        state.depth = params.depth;
        state.cancellation = params.cancellation;
        self.engine.run(def, &mut state)
    }

    fn resume_child(
        &self,
        _workflow_run_id: &str,
        _model: Option<&str>,
        _parent_ctx: &ChildWorkflowContext,
    ) -> EngineResult<WorkflowResult> {
        Err(EngineError::Workflow("no child is resumed here".into()))
    }

    fn find_resumable_child(
        &self,
        _parent_run_id: &str,
        _workflow_name: &str,
    ) -> EngineResult<Option<WorkflowRun>> {
        Ok(None)
    }
}

/// Run `top` with `child` as its child workflow, cancelling the root `by` once the
/// child's blocking step starts. Returns the child run ids.
fn run_with_child(
    h: &Harness,
    started_rx: Receiver<()>,
    top: &WorkflowDef,
    child: WorkflowDef,
    by: CancelBy,
) -> Vec<String> {
    let engine = h.engine();
    let child_runs = Arc::new(Mutex::new(Vec::new()));
    let runner = ChildRunner {
        engine: Arc::clone(&engine),
        p: Arc::clone(&h.p),
        registry: h.registry(),
        defs: HashMap::from([(child.name.clone(), child)]),
        child_runs: Arc::clone(&child_runs),
    };
    let canceller = spawn_canceller(h, &engine, started_rx, by);
    let mut state = h.state(&h.root, &top.name);
    state.child_runner = Some(Arc::new(runner));
    let mut item_providers = runkon_flow::traits::item_provider::ItemProviderRegistry::new();
    item_providers.register(MockItemProvider::new(
        "tickets",
        vec![("ticket", "a", "A"), ("ticket", "b", "B")],
    ));
    state.registry = Arc::new(item_providers);
    let result = engine.run(top, &mut state);
    canceller.join().unwrap();
    assert!(!result.expect("the run returns a result").all_succeeded);
    child_runs.lock().map(|ids| ids.to_vec()).unwrap()
}

fn assert_child_cancelled(h: &Harness, child_runs: &[String]) {
    assert_eq!(child_runs.len(), 1, "one child run: {child_runs:?}");
    let child = &child_runs[0];
    assert_eq!(h.counters.killed.load(Ordering::SeqCst), 1, "no retry");
    assert_one_cancelled_row(h, child, "killed");
    assert_no_completed_row(h, child);
    assert!(
        matches!(
            h.status(child),
            WorkflowRunStatus::Cancelled | WorkflowRunStatus::Cancelling
        ),
        "child run is {:?}",
        h.status(child)
    );
    assert_root_cancelled(h);
}

#[test]
fn call_workflow_child_with_retries_is_not_retried() {
    for by in [CancelBy::Host, CancelBy::Engine] {
        let (h, started_rx) = Harness::new(memory(), "top");
        let child = parse("workflow child {\n  call killed { retries = 2 }\n}");
        let top = parse("workflow top {\n  call workflow child { retries = 2 }\n  call after\n}");
        let child_runs = run_with_child(&h, started_rx, &top, child, by);
        assert_child_cancelled(&h, &child_runs);
        assert_eq!(
            h.rows(&h.root, "workflow:child").len(),
            1,
            "the call workflow step is not retried"
        );
    }
}

#[test]
fn foreach_child_with_retries_is_not_retried() {
    for by in [CancelBy::Host, CancelBy::Engine] {
        let (h, started_rx) = Harness::new(memory(), "top");
        let child = parse("workflow child {\n  call killed { retries = 2 }\n}");
        let top = parse(
            "workflow top {\n  foreach fan {\n    over = tickets\n    max_parallel = 1\n    workflow = child\n  }\n  call after\n}",
        );
        let child_runs = run_with_child(&h, started_rx, &top, child, by);
        assert_child_cancelled(&h, &child_runs);
    }
}
