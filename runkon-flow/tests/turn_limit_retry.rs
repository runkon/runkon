//! A step whose agent is stopped at its turn limit (#493): the failure has a cause of its
//! own, `StepFailureCause::TurnLimit`, stored on the failed step row and on the run's
//! failure, and the stop is retried once in a row at most. Each check runs against both
//! the in-memory and SQLite backends.

mod common;

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use runkon_flow::dsl::{AgentRef, CallNode, OnFail, ParallelNode, WorkflowDef, WorkflowNode};
use runkon_flow::engine::{find_run_failure_cause, ExecutionState};
use runkon_flow::engine_error::EngineError;
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::traits::action_executor::{ActionOutput, ActionParams, ActionRegistry, StepInfo};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::NewRun;
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::types::{PauseRequest, StepFailureCause, WorkflowResult, WorkflowRunStep};
use runkon_flow::{FlowEngine, FlowEngineBuilder, RunFailureCause};

use common::{make_def, ActionExecutor, MockExecutor};

// ---------------------------------------------------------------------------
// Backends
// ---------------------------------------------------------------------------

/// A store, and how to open it again as an engine that restarted would.
struct Backend {
    p: Arc<dyn WorkflowPersistence>,
    /// A new handle on the same stored data: for SQLite a new connection to the same
    /// file, for the in-memory store the store itself (it lives as long as the process).
    reopen: Box<dyn Fn() -> Arc<dyn WorkflowPersistence>>,
    /// Keeps the SQLite file alive for the test.
    _dir: Option<tempfile::TempDir>,
}

fn memory() -> Backend {
    let p: Arc<dyn WorkflowPersistence> = Arc::new(InMemoryWorkflowPersistence::new());
    let held = Arc::clone(&p);
    Backend {
        p,
        reopen: Box::new(move || Arc::clone(&held)),
        _dir: None,
    }
}

#[cfg(feature = "sqlite")]
fn sqlite() -> Backend {
    use runkon_flow::{create_canonical_schema, SqliteWorkflowPersistence};
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("flow.db");
    let open = move || -> Arc<dyn WorkflowPersistence> {
        let conn = runkon_test_support::sql::file_conn(&path);
        conn.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
        create_canonical_schema(&conn).unwrap();
        Arc::new(SqliteWorkflowPersistence::from_shared_connection(Arc::new(
            Mutex::new(conn),
        )))
    };
    Backend {
        p: open(),
        reopen: Box::new(open),
        _dir: Some(dir),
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
    with_two_retries_a_stop_then_a_success_completes_the_step,
    with_two_retries_two_stops_in_a_row_fail_the_step_after_two_attempts,
    with_two_retries_stop_other_failure_stop_uses_all_three_attempts,
    with_no_retries_the_first_stop_fails_the_step,
    other_failures_are_retried_as_before,
    on_fail_continue_applies_to_a_turn_limit_failure,
    an_on_fail_agent_runs_after_a_turn_limit_failure,
    the_cause_survives_a_restart_of_the_engine_and_a_resume,
    a_pause_when_a_retry_is_due_keeps_the_turn_limit_count,
    a_parallel_call_stopped_twice_in_a_row_fails_with_the_cause,
);

// ---------------------------------------------------------------------------
// Scripted agent
// ---------------------------------------------------------------------------

const TURNS: u32 = 5;
const STOP_TEXT: &str = "turn_cap_reached: 5 turns";

fn turn_limit() -> StepFailureCause {
    StepFailureCause::TurnLimit {
        turns: TURNS,
        limit: TURNS,
    }
}

/// How one attempt of a scripted agent ends.
#[derive(Clone, Copy, Debug)]
enum Attempt {
    /// Stopped at its turn limit, as `runkon-flow-executors` reports it.
    Stop,
    /// Any other failure.
    Other,
    Ok,
}

/// The attempts an agent makes, in order (an attempt past the end succeeds), and what each
/// dispatch saw.
#[derive(Default)]
struct Script {
    attempts: Mutex<VecDeque<Attempt>>,
    inputs: Mutex<Vec<HashMap<String, String>>>,
    during_first: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Script {
    fn set(&self, attempts: &[Attempt]) {
        *self.attempts.lock().unwrap() = attempts.iter().copied().collect();
    }

    fn dispatches(&self) -> usize {
        self.inputs.lock().unwrap().len()
    }
}

struct ScriptedExecutor {
    name: String,
    script: Arc<Script>,
}

impl ActionExecutor for ScriptedExecutor {
    fn name(&self) -> &str {
        &self.name
    }

    fn execute(
        &self,
        _ctx: &dyn RunContext,
        _info: &StepInfo,
        params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        self.script
            .inputs
            .lock()
            .unwrap()
            .push((*params.inputs).clone());
        let during = self.script.during_first.lock().unwrap().take();
        if let Some(during) = during {
            during();
        }
        let attempt = self
            .script
            .attempts
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Attempt::Ok);
        match attempt {
            Attempt::Stop => Err(EngineError::StepFailed {
                message: STOP_TEXT.to_string(),
                cause: turn_limit(),
            }),
            Attempt::Other => Err(EngineError::Workflow("boom".to_string())),
            Attempt::Ok => Ok(ActionOutput::default()),
        }
    }
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

struct Harness {
    p: Arc<dyn WorkflowPersistence>,
    engine: FlowEngine,
    agent: Arc<Script>,
    fallback: Arc<Script>,
    after: Arc<Script>,
}

impl Harness {
    fn new(p: Arc<dyn WorkflowPersistence>) -> Self {
        let engine = FlowEngineBuilder::new()
            .action(Box::new(MockExecutor::new("ok-agent")))
            .build()
            .expect("engine build");
        Self {
            p,
            engine,
            agent: Arc::default(),
            fallback: Arc::default(),
            after: Arc::default(),
        }
    }

    /// The same scripts on another store handle, with a new engine, as after a restart.
    fn restarted(&self, p: Arc<dyn WorkflowPersistence>) -> Self {
        Self {
            agent: Arc::clone(&self.agent),
            fallback: Arc::clone(&self.fallback),
            after: Arc::clone(&self.after),
            ..Self::new(p)
        }
    }

    fn state(&self, run_id: &str, workflow_name: &str) -> ExecutionState {
        let mut state = runkon_flow::test_helpers::make_test_execution_state(
            Arc::clone(&self.p),
            run_id.to_string(),
        );
        let executors: Vec<Box<dyn ActionExecutor>> = [
            ("agent", &self.agent),
            ("fallback", &self.fallback),
            ("after", &self.after),
        ]
        .into_iter()
        .map(|(name, script)| {
            Box::new(ScriptedExecutor {
                name: name.to_string(),
                script: Arc::clone(script),
            }) as Box<dyn ActionExecutor>
        })
        .collect();
        state.action_registry = Arc::new(ActionRegistry::from_executors(
            common::named_executors(executors),
            None,
        ));
        state.workflow_name = workflow_name.to_string();
        state
    }

    fn new_run(&self, workflow_name: &str) -> String {
        self.p
            .create_run(
                NewRun {
                    workflow_name: workflow_name.to_string(),
                    parent_run_id: String::new(),
                    parent_workflow_run_id: None,
                    dry_run: false,
                    trigger: "test".to_string(),
                    definition_snapshot: None,
                },
                chrono::Utc::now(),
            )
            .expect("create_run")
            .id
    }

    fn start(&self, def: &WorkflowDef) -> (String, WorkflowResult) {
        let run_id = self.new_run(&def.name);
        let mut state = self.state(&run_id, &def.name);
        let result = self
            .engine
            .run(def, &mut state)
            .expect("run returns a result");
        (run_id, result)
    }

    /// Resume `run_id`, after releasing a lease the ended run still holds, as a host does
    /// before handing a run to another engine.
    fn resume(&self, def: &WorkflowDef, run_id: &str) -> WorkflowResult {
        let run = self.p.get_run(run_id).unwrap().expect("run exists");
        if let Some(token) = run.owner_token.as_deref() {
            self.p
                .release_lease(run_id, token, run.generation)
                .expect("release_lease");
        }
        let mut state = self.state(run_id, &def.name);
        self.engine
            .resume(def, &mut state)
            .expect("resume returns a result")
    }

    fn status(&self, run_id: &str) -> WorkflowRunStatus {
        self.p.get_run(run_id).unwrap().expect("run exists").status
    }

    /// The `agent` rows of `run_id`, in the order their attempts started.
    fn agent_rows(&self, run_id: &str) -> Vec<WorkflowRunStep> {
        let mut rows: Vec<_> = self
            .p
            .get_steps(run_id)
            .unwrap()
            .into_iter()
            .filter(|s| s.step_name == "agent")
            .collect();
        rows.sort_by(|a, b| {
            (&a.started_at, a.retry_count, &a.id).cmp(&(&b.started_at, b.retry_count, &b.id))
        });
        rows
    }
}

fn agent_call(retries: u32, on_fail: Option<OnFail>) -> WorkflowNode {
    WorkflowNode::Call(CallNode {
        optional: false,
        agent: AgentRef::Name("agent".to_string()),
        retries,
        on_fail,
        output: None,
        with: vec![],
        as_identity: None,
        plugin_dirs: vec![],
        timeout: None,
        max_turns: Some(TURNS),
        require_output: None,
        resource: None,
    })
}

fn after_call() -> WorkflowNode {
    WorkflowNode::Call(CallNode {
        optional: false,
        agent: AgentRef::Name("after".to_string()),
        retries: 0,
        on_fail: None,
        output: None,
        with: vec![],
        as_identity: None,
        plugin_dirs: vec![],
        timeout: None,
        max_turns: None,
        require_output: None,
        resource: None,
    })
}

fn def_with(call: WorkflowNode) -> WorkflowDef {
    make_def("wf", vec![call, after_call()])
}

/// The failure the engine attached to `result`, which must have failed.
fn result_cause(result: &WorkflowResult) -> RunFailureCause {
    assert!(!result.all_succeeded);
    let cause = result
        .extensions
        .get::<RunFailureCause>()
        .expect("a failed run has a failure cause");
    (*cause).clone()
}

fn assert_failed_with_turn_limit(h: &Harness, run_id: &str, result: &WorkflowResult) {
    assert_eq!(h.status(run_id), WorkflowRunStatus::Failed);
    let cause = result_cause(result);
    assert_eq!(cause.step_name.as_deref(), Some("agent"));
    assert_eq!(cause.error, STOP_TEXT);
    assert_eq!(cause.cause, Some(turn_limit()));
    assert_eq!(h.after.dispatches(), 0, "the run went no further");
}

// ---------------------------------------------------------------------------
// Checks
// ---------------------------------------------------------------------------

fn with_two_retries_a_stop_then_a_success_completes_the_step(b: Backend) {
    let h = Harness::new(Arc::clone(&b.p));
    h.agent.set(&[Attempt::Stop, Attempt::Ok]);
    let (run_id, result) = h.start(&def_with(agent_call(2, None)));

    assert!(result.all_succeeded);
    assert_eq!(h.status(&run_id), WorkflowRunStatus::Completed);
    assert_eq!(h.agent.dispatches(), 2);
    let rows = h.agent_rows(&run_id);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].status, WorkflowStepStatus::Failed);
    assert_eq!(rows[0].failure_cause, Some(turn_limit()));
    assert_eq!(rows[1].status, WorkflowStepStatus::Completed);
    assert_eq!(rows[1].failure_cause, None);
    assert_eq!(h.after.dispatches(), 1);
}

fn with_two_retries_two_stops_in_a_row_fail_the_step_after_two_attempts(b: Backend) {
    let h = Harness::new(Arc::clone(&b.p));
    // A third attempt would succeed: the step must fail before it.
    h.agent.set(&[Attempt::Stop, Attempt::Stop, Attempt::Ok]);
    let (run_id, result) = h.start(&def_with(agent_call(2, None)));

    assert_eq!(h.agent.dispatches(), 2, "no third attempt");
    assert_failed_with_turn_limit(&h, &run_id, &result);
    let rows = h.agent_rows(&run_id);
    assert_eq!(rows.len(), 2);
    for row in &rows {
        assert_eq!(row.status, WorkflowStepStatus::Failed);
        assert_eq!(row.step_error.as_deref(), Some(STOP_TEXT));
        assert_eq!(row.failure_cause, Some(turn_limit()));
    }
    // The run's cause, read back from the store.
    let stored = find_run_failure_cause(b.p.as_ref(), &run_id).expect("a stored cause");
    assert_eq!(stored.cause, Some(turn_limit()));
}

fn with_two_retries_stop_other_failure_stop_uses_all_three_attempts(b: Backend) {
    let h = Harness::new(Arc::clone(&b.p));
    h.agent.set(&[Attempt::Stop, Attempt::Other, Attempt::Stop]);
    let (run_id, result) = h.start(&def_with(agent_call(2, None)));

    assert_eq!(h.agent.dispatches(), 3);
    assert_failed_with_turn_limit(&h, &run_id, &result);
    let rows = h.agent_rows(&run_id);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].failure_cause, Some(turn_limit()));
    assert_eq!(
        rows[1].failure_cause, None,
        "the other failure has no cause"
    );
    assert!(rows[1]
        .step_error
        .as_deref()
        .is_some_and(|e| e.contains("boom")));
    assert_eq!(rows[2].failure_cause, Some(turn_limit()));
}

fn with_no_retries_the_first_stop_fails_the_step(b: Backend) {
    let h = Harness::new(Arc::clone(&b.p));
    h.agent.set(&[Attempt::Stop, Attempt::Ok]);
    let (run_id, result) = h.start(&def_with(agent_call(0, None)));

    assert_eq!(h.agent.dispatches(), 1);
    assert_failed_with_turn_limit(&h, &run_id, &result);
    let rows = h.agent_rows(&run_id);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].failure_cause, Some(turn_limit()));
}

fn other_failures_are_retried_as_before(b: Backend) {
    let h = Harness::new(Arc::clone(&b.p));
    h.agent
        .set(&[Attempt::Other, Attempt::Other, Attempt::Other]);
    let (run_id, result) = h.start(&def_with(agent_call(2, None)));

    assert_eq!(h.agent.dispatches(), 3, "every retry is used");
    assert_eq!(h.status(&run_id), WorkflowRunStatus::Failed);
    assert_eq!(result_cause(&result).cause, None);
    assert!(h
        .agent_rows(&run_id)
        .iter()
        .all(|r| r.failure_cause.is_none()));
}

fn on_fail_continue_applies_to_a_turn_limit_failure(b: Backend) {
    let h = Harness::new(Arc::clone(&b.p));
    h.agent.set(&[Attempt::Stop, Attempt::Stop, Attempt::Ok]);
    let (run_id, result) = h.start(&def_with(agent_call(2, Some(OnFail::Continue))));

    assert_eq!(h.agent.dispatches(), 2);
    assert!(result.all_succeeded, "the failed step was skipped");
    assert_eq!(h.status(&run_id), WorkflowRunStatus::Completed);
    assert_eq!(h.after.dispatches(), 1, "the run went on");
    assert!(h
        .agent_rows(&run_id)
        .iter()
        .all(|r| r.failure_cause == Some(turn_limit())));
}

fn an_on_fail_agent_runs_after_a_turn_limit_failure(b: Backend) {
    let h = Harness::new(Arc::clone(&b.p));
    h.agent.set(&[Attempt::Stop, Attempt::Stop, Attempt::Ok]);
    let on_fail = OnFail::Agent(AgentRef::Name("fallback".to_string()));
    let (run_id, _result) = h.start(&def_with(agent_call(2, Some(on_fail))));

    assert_eq!(h.agent.dispatches(), 2);
    let seen = h.fallback.inputs.lock().unwrap().clone();
    assert_eq!(seen.len(), 1, "the on_fail agent ran once");
    assert_eq!(
        seen[0].get("failed_step").map(String::as_str),
        Some("agent")
    );
    assert_eq!(
        seen[0].get("failure_reason").map(String::as_str),
        Some(STOP_TEXT)
    );
    // One retry was made, not the two the step allowed.
    assert_eq!(seen[0].get("retry_count").map(String::as_str), Some("1"));
    assert_eq!(h.status(&run_id), WorkflowRunStatus::Failed);
}

fn the_cause_survives_a_restart_of_the_engine_and_a_resume(b: Backend) {
    let def = def_with(agent_call(2, None));
    let first = Harness::new(Arc::clone(&b.p));
    first.agent.set(&[Attempt::Stop, Attempt::Stop]);
    let (run_id, result) = first.start(&def);
    assert_failed_with_turn_limit(&first, &run_id, &result);

    // A restarted engine on a new handle reads the cause back from the store.
    let h = Harness::new((b.reopen)());
    let rows = h.agent_rows(&run_id);
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| r.failure_cause == Some(turn_limit())));
    let stored = find_run_failure_cause(h.p.as_ref(), &run_id).expect("a stored cause");
    assert_eq!(stored.step_name.as_deref(), Some("agent"));
    assert_eq!(stored.error, STOP_TEXT);
    assert_eq!(
        stored.cause,
        Some(StepFailureCause::TurnLimit {
            turns: TURNS,
            limit: TURNS
        })
    );

    // Resumed, the failed run starts the count again: two more stops, not one.
    let h = first.restarted(Arc::clone(&h.p));
    h.agent.set(&[Attempt::Stop, Attempt::Stop, Attempt::Ok]);
    let resumed = h.resume(&def, &run_id);
    assert_eq!(h.agent.dispatches(), 4, "two attempts in each run");
    assert_failed_with_turn_limit(&h, &run_id, &resumed);
    let rows = h.agent_rows(&run_id);
    assert_eq!(rows.len(), 4, "the earlier rows are kept");
    assert!(rows
        .iter()
        .all(|r| r.status == WorkflowStepStatus::Failed && r.failure_cause == Some(turn_limit())));
    let stored = find_run_failure_cause(h.p.as_ref(), &run_id).expect("a stored cause");
    assert_eq!(stored.cause, Some(turn_limit()));
}

fn a_pause_when_a_retry_is_due_keeps_the_turn_limit_count(b: Backend) {
    let def = def_with(agent_call(2, None));
    let h = Harness::new(Arc::clone(&b.p));
    let run_id = h.new_run(&def.name);
    // The first attempt stops at the limit while a pause is asked for: the retry that is
    // then due waits for the resume.
    let (p, root) = (Arc::clone(&h.p), run_id.clone());
    *h.agent.during_first.lock().unwrap() = Some(Box::new(move || {
        let stored = p
            .request_pause(
                &root,
                &PauseRequest {
                    by: "ann".to_string(),
                    reason: None,
                    requested_at: chrono::Utc::now().to_rfc3339(),
                },
            )
            .expect("request_pause");
        assert_eq!(
            stored,
            runkon_flow::traits::persistence::PauseWrite::Requested
        );
    }));
    // Without the count kept, the second stop would be retried and the third attempt
    // would complete the step.
    h.agent.set(&[Attempt::Stop, Attempt::Stop, Attempt::Ok]);
    let mut state = h.state(&run_id, &def.name);
    let paused = h
        .engine
        .run(&def, &mut state)
        .expect("run returns a result");
    assert!(
        paused.suspended.as_ref().is_some_and(|s| s.is_paused()),
        "{:?}",
        paused.suspended
    );
    assert_eq!(h.agent.dispatches(), 1);

    let resumed = h.resume(&def, &run_id);
    assert_eq!(
        h.agent.dispatches(),
        2,
        "the second stop in a row fails the step"
    );
    assert_failed_with_turn_limit(&h, &run_id, &resumed);
    let rows = h.agent_rows(&run_id);
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| r.failure_cause == Some(turn_limit())));
}

fn a_parallel_call_stopped_twice_in_a_row_fails_with_the_cause(b: Backend) {
    let h = Harness::new(Arc::clone(&b.p));
    h.agent.set(&[Attempt::Stop, Attempt::Stop, Attempt::Ok]);
    let parallel = WorkflowNode::Parallel(ParallelNode {
        fail_fast: false,
        min_success: None,
        calls: vec![AgentRef::Name("agent".to_string())],
        output: None,
        call_outputs: HashMap::new(),
        with: vec![],
        call_with: HashMap::new(),
        call_if: HashMap::new(),
        call_retries: HashMap::from([("0".to_string(), 2)]),
        call_require_output: HashMap::new(),
        resource: None,
    });
    let (run_id, result) = h.start(&def_with(parallel));

    assert_eq!(h.agent.dispatches(), 2, "no third attempt");
    assert!(!result.all_succeeded);
    assert_eq!(h.status(&run_id), WorkflowRunStatus::Failed);
    let rows = h.agent_rows(&run_id);
    assert_eq!(rows.len(), 1, "a branch records one row");
    assert_eq!(rows[0].status, WorkflowStepStatus::Failed);
    assert_eq!(rows[0].step_error.as_deref(), Some(STOP_TEXT));
    assert_eq!(rows[0].failure_cause, Some(turn_limit()));
}
