//! A deliberate stop ends a run `stopped`, not `failed` (#256): from a script's
//! `FLOW_STOP:` line, from a DSL `stop`, and from a stopped `call workflow` child.

mod common;

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use runkon_flow::dsl::{
    CallWorkflowNode, Condition, IfNode, OnChildStop, ScriptNode, StopNode, WorkflowDef,
    WorkflowNode,
};
use runkon_flow::engine::ExecutionState;
use runkon_flow::engine::{ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner};
use runkon_flow::engine_error::{EngineError, Result as EngineResult};
use runkon_flow::events::{EngineEvent, EngineEventData, EventSink};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::traits::action_executor::ActionRegistry;
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::NewRun;
use runkon_flow::types::{WorkflowResult, WorkflowRun};
use runkon_flow::{FlowEngine, FlowEngineBuilder, RunFailureCause, RunStopCause};

use common::{make_def, make_def_with_always, make_persistence, ActionExecutor, MockExecutor};

fn test_executors() -> Vec<Box<dyn ActionExecutor>> {
    vec![Box::new(MockExecutor::new("ok-agent"))]
}

/// Collects every event the engine emits.
#[derive(Default)]
struct CollectingSink(Mutex<Vec<EngineEvent>>);

impl EventSink for CollectingSink {
    fn emit(&self, event: &EngineEventData) {
        self.0.lock().unwrap().push(event.event.clone());
    }
}

struct ForwardSink(Arc<CollectingSink>);

impl EventSink for ForwardSink {
    fn emit(&self, event: &EngineEventData) {
        self.0.emit(event);
    }
}

fn test_engine(sink: Option<Arc<CollectingSink>>) -> Arc<FlowEngine> {
    let mut builder = test_executors()
        .into_iter()
        .fold(FlowEngineBuilder::new(), |b, e| b.action(e));
    if let Some(sink) = sink {
        builder = builder.event_sink(Box::new(ForwardSink(sink)));
    }
    Arc::new(builder.build().expect("engine build"))
}

fn new_run(
    p: &InMemoryWorkflowPersistence,
    workflow_name: &str,
    parent: Option<&str>,
) -> WorkflowRun {
    p.create_run(
        NewRun {
            workflow_name: workflow_name.to_string(),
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

fn test_state(
    p: &Arc<InMemoryWorkflowPersistence>,
    run_id: &str,
    workflow_name: &str,
) -> ExecutionState {
    let mut state = runkon_flow::test_helpers::make_test_execution_state(
        Arc::clone(p) as Arc<dyn WorkflowPersistence>,
        run_id.to_string(),
    );
    state.action_registry = Arc::new(ActionRegistry::from_executors(
        common::named_executors(test_executors()),
        None,
    ));
    state.workflow_name = workflow_name.to_string();
    state
}

/// Runs child workflows by name against one shared persistence. It never offers a
/// resumable child, so a resumed parent starts a fresh child.
#[derive(Clone)]
struct ChildRunner {
    engine: Arc<FlowEngine>,
    persistence: Arc<InMemoryWorkflowPersistence>,
    defs: HashMap<String, WorkflowDef>,
}

impl ChildWorkflowRunner for ChildRunner {
    fn execute_child(
        &self,
        workflow_name: &str,
        parent_ctx: &ChildWorkflowContext,
        params: ChildWorkflowInput,
    ) -> EngineResult<WorkflowResult> {
        let def = self.defs.get(workflow_name).expect("unknown child def");
        let child_run = new_run(
            &self.persistence,
            workflow_name,
            Some(&parent_ctx.workflow_run_id),
        );
        let mut state = test_state(&self.persistence, &child_run.id, workflow_name);
        state.inputs = params.inputs;
        state.parent_run_id = parent_ctx.workflow_run_id.clone();
        state.depth = params.depth;
        state.cancellation = params.cancellation;
        state.child_runner = Some(Arc::new(self.clone()));
        self.engine.run(def, &mut state)
    }

    fn resume_child(
        &self,
        _workflow_run_id: &str,
        _model: Option<&str>,
        _parent_ctx: &ChildWorkflowContext,
    ) -> EngineResult<WorkflowResult> {
        unimplemented!("find_resumable_child never offers a child")
    }

    fn find_resumable_child(
        &self,
        _parent_run_id: &str,
        _workflow_name: &str,
    ) -> EngineResult<Option<WorkflowRun>> {
        Ok(None)
    }
}

fn script(name: &str, run: &str) -> WorkflowNode {
    WorkflowNode::Script(ScriptNode {
        name: name.to_string(),
        run: run.to_string(),
        env: HashMap::new(),
        timeout: None,
        retries: 0,
        on_fail: None,
        as_identity: None,
    })
}

fn call_wf(name: &str, on_child_stop: OnChildStop) -> WorkflowNode {
    WorkflowNode::CallWorkflow(CallWorkflowNode {
        optional: false,
        workflow: name.to_string(),
        inputs: HashMap::new(),
        retries: 0,
        on_fail: None,
        as_identity: None,
        on_child_stop,
    })
}

/// A script that stops with `reason` until `flag` exists, then succeeds.
fn stop_until(name: &str, flag: &Path, reason: &str) -> WorkflowNode {
    script(
        name,
        &format!(
            "if [ -f '{}' ]; then exit 0; fi; echo 'FLOW_STOP: {reason}' >&2; exit 1",
            flag.display()
        ),
    )
}

/// A script that appends a line to `file`, to count how often it ran.
fn count_into(name: &str, file: &Path) -> WorkflowNode {
    script(name, &format!("echo ran >> '{}'", file.display()))
}

fn line_count(file: &Path) -> usize {
    std::fs::read_to_string(file)
        .map(|s| s.lines().count())
        .unwrap_or(0)
}

/// Run `top` with `defs` as callable children.
fn run_top(
    top: &WorkflowDef,
    defs: &[WorkflowDef],
    persistence: &Arc<InMemoryWorkflowPersistence>,
    sink: Option<Arc<CollectingSink>>,
) -> (WorkflowResult, ChildRunner) {
    let engine = test_engine(sink);
    let runner = ChildRunner {
        engine: Arc::clone(&engine),
        persistence: Arc::clone(persistence),
        defs: defs.iter().map(|d| (d.name.clone(), d.clone())).collect(),
    };
    let run = new_run(persistence, &top.name, None);
    let mut state = test_state(persistence, &run.id, &top.name);
    state.child_runner = Some(Arc::new(runner.clone()));
    let result = engine.run(top, &mut state).expect("run returns a result");
    (result, runner)
}

fn resume_top(
    top: &WorkflowDef,
    run_id: &str,
    runner: &ChildRunner,
    persistence: &Arc<InMemoryWorkflowPersistence>,
) -> EngineResult<WorkflowResult> {
    // The stopped run's lease is still held by the first run; let it lapse, as a host would.
    persistence.expire_lease(run_id);
    for step in persistence.get_steps(run_id).unwrap() {
        if let Some(child_id) = step.child_run_id {
            persistence.expire_lease(&child_id);
        }
    }
    let mut state = test_state(persistence, run_id, &top.name);
    state.child_runner = Some(Arc::new(runner.clone()));
    runner.engine.resume(top, &mut state)
}

/// Resuming the stopped run `run_id` is refused, and leaves the run and its steps as
/// they were.
fn assert_resume_refused(
    top: &WorkflowDef,
    run_id: &str,
    runner: &ChildRunner,
    persistence: &Arc<InMemoryWorkflowPersistence>,
) {
    let steps_before = persistence.get_steps(run_id).unwrap().len();
    let err =
        resume_top(top, run_id, runner, persistence).expect_err("a stopped run cannot be resumed");
    assert!(
        matches!(err, EngineError::Workflow(ref m) if m.contains("stopped")),
        "{err}"
    );
    let run = run_of(persistence, run_id);
    assert_eq!(run.status, WorkflowRunStatus::Stopped);
    assert_eq!(run.error.as_deref(), Some("not ready"));
    assert!(run.ended_at.is_some());
    assert_eq!(persistence.get_steps(run_id).unwrap().len(), steps_before);
}

fn run_of(p: &InMemoryWorkflowPersistence, run_id: &str) -> WorkflowRun {
    p.get_run(run_id).unwrap().expect("run exists")
}

#[test]
fn script_stop_ends_the_run_stopped_and_runs_always() {
    let dir = tempfile::tempdir().unwrap();
    let status_file = dir.path().join("status");
    let after = dir.path().join("after");
    let top = make_def_with_always(
        "top",
        vec![
            stop_until("check", &dir.path().join("never"), "PR not ready"),
            count_into("after", &after),
        ],
        vec![script(
            "record-status",
            &format!(
                "printf '%s' \"$FLOW_WORKFLOW_STATUS\" > '{}'",
                status_file.display()
            ),
        )],
    );
    let persistence = make_persistence();
    let sink = Arc::new(CollectingSink::default());
    let (result, _) = run_top(&top, &[], &persistence, Some(Arc::clone(&sink)));

    assert!(!result.all_succeeded);
    let cause = result
        .extensions
        .get::<RunStopCause>()
        .expect("RunStopCause on the result");
    assert_eq!(cause.reason, "PR not ready");
    assert_eq!(cause.step_name.as_deref(), Some("check"));
    assert!(result.extensions.get::<RunFailureCause>().is_none());

    let run = run_of(&persistence, &result.workflow_run_id);
    assert_eq!(run.status, WorkflowRunStatus::Stopped);
    assert_eq!(run.error.as_deref(), Some("PR not ready"));
    assert_eq!(line_count(&after), 0, "steps after the stop must not run");
    assert_eq!(
        std::fs::read_to_string(&status_file).unwrap(),
        "stopped",
        "always sees workflow_status = stopped"
    );

    let events = sink.0.lock().unwrap();
    assert!(events
        .iter()
        .any(|e| matches!(e, EngineEvent::RunStopped { reason } if reason == "PR not ready")));
    assert!(!events
        .iter()
        .any(|e| matches!(e, EngineEvent::RunCompleted { .. })));
}

#[test]
fn plain_non_zero_exit_still_fails_the_run() {
    let top = make_def("top", vec![script("check", "echo boom >&2; exit 1")]);
    let persistence = make_persistence();
    let (result, _) = run_top(&top, &[], &persistence, None);
    assert!(result.extensions.get::<RunStopCause>().is_none());
    assert_eq!(
        run_of(&persistence, &result.workflow_run_id).status,
        WorkflowRunStatus::Failed
    );
}

#[test]
fn a_failure_before_the_stop_ends_the_run_failed() {
    let dir = tempfile::tempdir().unwrap();
    let top = make_def(
        "top",
        vec![
            script("broken", "exit 1"),
            stop_until("check", &dir.path().join("never"), "not ready"),
        ],
    );
    let persistence = make_persistence();
    let engine = test_engine(None);
    let run = new_run(&persistence, "top", None);
    let mut state = test_state(&persistence, &run.id, "top");
    state.exec_config.fail_fast = false;
    let result = engine.run(&top, &mut state).unwrap();

    let run = run_of(&persistence, &result.workflow_run_id);
    assert_eq!(run.status, WorkflowRunStatus::Failed);
    assert!(result.extensions.get::<RunStopCause>().is_none());
    assert!(
        run.result_summary.unwrap_or_default().contains("not ready"),
        "the stop reason is in the summary"
    );
}

#[test]
fn dsl_stop_ends_the_run_stopped_with_its_reason() {
    let dir = tempfile::tempdir().unwrap();
    let after = dir.path().join("after");
    let top = make_def(
        "top",
        vec![
            WorkflowNode::If(IfNode {
                condition: Condition::BoolInput {
                    input: "halt".to_string(),
                },
                body: vec![WorkflowNode::Stop(StopNode {
                    reason: "halted: {{why}}".to_string(),
                })],
            }),
            count_into("after", &after),
        ],
    );
    let persistence = make_persistence();
    let engine = test_engine(None);
    let run = new_run(&persistence, "top", None);
    let mut state = test_state(&persistence, &run.id, "top");
    state.inputs.insert("halt".to_string(), "true".to_string());
    state
        .inputs
        .insert("why".to_string(), "not today".to_string());
    let result = engine.run(&top, &mut state).unwrap();

    let run = run_of(&persistence, &result.workflow_run_id);
    assert_eq!(run.status, WorkflowRunStatus::Stopped);
    assert_eq!(run.error.as_deref(), Some("halted: not today"));
    let cause = result.extensions.get::<RunStopCause>().unwrap();
    assert_eq!(cause.step_name, None);
    assert_eq!(line_count(&after), 0);
    assert!(
        persistence
            .get_steps(&result.workflow_run_id)
            .unwrap()
            .is_empty(),
        "stop records no step row"
    );
}

#[test]
fn stopped_child_stops_the_parent_and_parent_always_runs() {
    let dir = tempfile::tempdir().unwrap();
    let status_file = dir.path().join("status");
    let after = dir.path().join("after");
    let child = make_def(
        "verify-and-merge",
        vec![stop_until(
            "check-pr-ready",
            &dir.path().join("never"),
            "review predates head",
        )],
    );
    let top = make_def_with_always(
        "ticket-to-pr",
        vec![
            call_wf("verify-and-merge", OnChildStop::Stop),
            count_into("after", &after),
        ],
        vec![script(
            "record-status",
            &format!(
                "printf '%s' \"$FLOW_WORKFLOW_STATUS\" > '{}'",
                status_file.display()
            ),
        )],
    );
    let persistence = make_persistence();
    let (result, _) = run_top(&top, &[child], &persistence, None);

    let run = run_of(&persistence, &result.workflow_run_id);
    assert_eq!(run.status, WorkflowRunStatus::Stopped);
    assert_eq!(run.error.as_deref(), Some("review predates head"));
    let cause = result.extensions.get::<RunStopCause>().unwrap();
    assert_eq!(cause.reason, "review predates head");
    assert_eq!(
        cause.step_name.as_deref(),
        Some("workflow:verify-and-merge")
    );
    assert_eq!(line_count(&after), 0);
    assert_eq!(std::fs::read_to_string(&status_file).unwrap(), "stopped");

    let steps = persistence.get_steps(&result.workflow_run_id).unwrap();
    let call = steps
        .iter()
        .find(|s| s.step_name == "workflow:verify-and-merge")
        .expect("call workflow row");
    assert_eq!(call.status, WorkflowStepStatus::Stopped);
    assert!(call.child_run_id.is_some());
    assert_eq!(call.step_error.as_deref(), Some("review predates head"));
}

#[test]
fn on_child_stop_continue_lets_the_parent_complete() {
    let dir = tempfile::tempdir().unwrap();
    let after = dir.path().join("after");
    let child = make_def(
        "verify-and-merge",
        vec![stop_until("check", &dir.path().join("never"), "not ready")],
    );
    let top = make_def(
        "ticket-to-pr",
        vec![
            call_wf("verify-and-merge", OnChildStop::Continue),
            count_into("after", &after),
        ],
    );
    let persistence = make_persistence();
    let (result, _) = run_top(&top, &[child], &persistence, None);

    assert!(result.all_succeeded);
    assert_eq!(
        run_of(&persistence, &result.workflow_run_id).status,
        WorkflowRunStatus::Completed
    );
    assert_eq!(line_count(&after), 1);
    let steps = persistence.get_steps(&result.workflow_run_id).unwrap();
    let call = steps
        .iter()
        .find(|s| s.step_name == "workflow:verify-and-merge")
        .unwrap();
    assert_eq!(call.status, WorkflowStepStatus::Skipped);
    assert!(call
        .result_text
        .as_deref()
        .unwrap_or_default()
        .contains("not ready"));
}

// A stopped run is final (#270): resuming it is refused, even once the cause of the stop
// is fixed. A host starts a new run instead.
#[test]
fn resume_refuses_a_run_a_script_step_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let flag = dir.path().join("ready");
    let before = dir.path().join("before");
    let top = make_def(
        "top",
        vec![
            count_into("before", &before),
            stop_until("check", &flag, "not ready"),
        ],
    );
    let persistence = make_persistence();
    let (result, runner) = run_top(&top, &[], &persistence, None);
    let run_id = result.workflow_run_id.clone();
    assert_eq!(
        run_of(&persistence, &run_id).status,
        WorkflowRunStatus::Stopped
    );

    std::fs::write(&flag, "").unwrap();
    assert_resume_refused(&top, &run_id, &runner, &persistence);
    assert_eq!(line_count(&before), 1, "nothing ran again");
    let checks: Vec<WorkflowStepStatus> = persistence
        .get_steps(&run_id)
        .unwrap()
        .into_iter()
        .filter(|s| s.step_name == "check")
        .map(|s| s.status)
        .collect();
    assert_eq!(checks, vec![WorkflowStepStatus::Stopped]);
}

#[test]
fn resume_refuses_a_run_whose_call_workflow_child_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let flag = dir.path().join("ready");
    let child = make_def(
        "verify-and-merge",
        vec![stop_until("check", &flag, "not ready")],
    );
    let top = make_def(
        "ticket-to-pr",
        vec![call_wf("verify-and-merge", OnChildStop::Stop)],
    );
    let persistence = make_persistence();
    let (result, runner) = run_top(&top, &[child], &persistence, None);
    let run_id = result.workflow_run_id.clone();
    assert_eq!(
        run_of(&persistence, &run_id).status,
        WorkflowRunStatus::Stopped
    );

    std::fs::write(&flag, "").unwrap();
    assert_resume_refused(&top, &run_id, &runner, &persistence);
}
