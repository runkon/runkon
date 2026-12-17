//! A child run's user cancel under `call workflow` cancels the parent instead of failing it.

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use runkon_flow::cancellation_reason::CancellationReason;
use runkon_flow::dsl::{parse_workflow_str, CallWorkflowNode, WorkflowDef, WorkflowNode};
use runkon_flow::engine::ExecutionState;
use runkon_flow::engine::{ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner};
use runkon_flow::engine_error::{EngineError, Result as EngineResult};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::traits::action_executor::{ActionOutput, ActionParams, ActionRegistry, StepInfo};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::NewRun;
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::types::{WorkflowResult, WorkflowRun};
use runkon_flow::{FlowEngine, FlowEngineBuilder, RunCancellationCause, RunFailureCause};

use common::{
    make_persistence, named_executors, ActionExecutor, FailingExecutor, MockExecutor,
    MockItemProvider,
};

/// Returns `Err(Cancelled(reason))` and counts its calls.
struct CancelExecutor {
    label: &'static str,
    reason: CancellationReason,
    calls: Arc<AtomicUsize>,
}

impl ActionExecutor for CancelExecutor {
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
        Err(EngineError::Cancelled(self.reason.clone()))
    }
}

/// Counts its calls and succeeds.
struct CountingExecutor {
    calls: Arc<AtomicUsize>,
}

impl ActionExecutor for CountingExecutor {
    fn name(&self) -> &str {
        "after"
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

struct Counters {
    stopper: Arc<AtomicUsize>,
    after: Arc<AtomicUsize>,
}

fn executors(c: &Counters) -> Vec<Box<dyn ActionExecutor>> {
    vec![
        Box::new(FailingExecutor),
        Box::new(MockExecutor::new("clean")),
        Box::new(CancelExecutor {
            label: "stopper",
            reason: CancellationReason::UserRequested(Some("dry-run stop".into())),
            calls: Arc::clone(&c.stopper),
        }),
        Box::new(CancelExecutor {
            label: "timeouter",
            reason: CancellationReason::Timeout,
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        Box::new(CountingExecutor {
            calls: Arc::clone(&c.after),
        }),
    ]
}

fn registry(c: &Counters) -> Arc<ActionRegistry> {
    Arc::new(ActionRegistry::from_executors(
        named_executors(executors(c)),
        None,
    ))
}

fn engine(c: &Counters) -> Arc<FlowEngine> {
    let builder = executors(c)
        .into_iter()
        .fold(FlowEngineBuilder::new(), |b, e| b.action(e));
    Arc::new(builder.build().expect("engine build"))
}

fn new_run(p: &InMemoryWorkflowPersistence, name: &str, parent: Option<&str>) -> WorkflowRun {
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

fn test_state(
    p: &Arc<InMemoryWorkflowPersistence>,
    run_id: &str,
    name: &str,
    reg: Arc<ActionRegistry>,
) -> ExecutionState {
    let mut state = runkon_flow::test_helpers::make_test_execution_state(
        Arc::clone(p) as Arc<dyn WorkflowPersistence>,
        run_id.to_string(),
    );
    state.action_registry = reg;
    state.workflow_name = name.to_string();
    state
}

struct ChildRunner {
    engine: Arc<FlowEngine>,
    persistence: Arc<InMemoryWorkflowPersistence>,
    registry: Arc<ActionRegistry>,
    defs: HashMap<String, WorkflowDef>,
    child_runs: Arc<AtomicUsize>,
    /// A prior child run to offer for resume, and how `resume_child` reports its user cancel.
    resumable: Option<(WorkflowRun, ResumeCancel)>,
}

/// How a resumed child reports its user cancel.
#[derive(Clone, Copy)]
enum ResumeCancel {
    /// `Err(EngineError::Cancelled(UserRequested))`.
    Err,
    /// `Ok(WorkflowResult)` carrying a user-cancel `RunCancellationCause`.
    OkWithCause,
}

impl ChildWorkflowRunner for ChildRunner {
    fn execute_child(
        &self,
        workflow_name: &str,
        parent_ctx: &ChildWorkflowContext,
        params: ChildWorkflowInput,
    ) -> EngineResult<WorkflowResult> {
        self.child_runs.fetch_add(1, Ordering::SeqCst);
        let def = self.defs.get(workflow_name).expect("unknown child def");
        let run = new_run(
            &self.persistence,
            workflow_name,
            Some(&parent_ctx.workflow_run_id),
        );
        let mut state = test_state(
            &self.persistence,
            &run.id,
            workflow_name,
            Arc::clone(&self.registry),
        );
        state.inputs = params.inputs;
        state.parent_run_id = parent_ctx.workflow_run_id.clone();
        state.depth = params.depth;
        state.cancellation = params.cancellation;
        self.engine.run(def, &mut state)
    }

    fn resume_child(
        &self,
        workflow_run_id: &str,
        _model: Option<&str>,
        _parent_ctx: &ChildWorkflowContext,
    ) -> EngineResult<WorkflowResult> {
        self.child_runs.fetch_add(1, Ordering::SeqCst);
        let reason = CancellationReason::UserRequested(None);
        match self.resumable.as_ref().map(|(_, mode)| *mode) {
            Some(ResumeCancel::OkWithCause) => {
                let mut extensions = runkon_flow::extensions::Extensions::default();
                extensions.insert(RunCancellationCause { reason });
                Ok(WorkflowResult {
                    workflow_run_id: workflow_run_id.to_string(),
                    workflow_name: "child".to_string(),
                    all_succeeded: false,
                    total_duration_ms: 0,
                    extensions,
                    suspended: None,
                })
            }
            _ => Err(EngineError::Cancelled(reason)),
        }
    }

    fn find_resumable_child(
        &self,
        _parent_run_id: &str,
        _workflow_name: &str,
    ) -> EngineResult<Option<WorkflowRun>> {
        Ok(self.resumable.as_ref().map(|(run, _)| run.clone()))
    }
}

struct Outcome {
    result: WorkflowResult,
    persistence: Arc<InMemoryWorkflowPersistence>,
    counters: Counters,
    child_runs: usize,
    /// Id of the prior child run offered for resume, if any.
    prior_child_id: Option<String>,
}

fn run_top(top: &WorkflowDef, children: Vec<WorkflowDef>) -> Outcome {
    run_top_with(top, children, None)
}

fn run_top_with(
    top: &WorkflowDef,
    children: Vec<WorkflowDef>,
    resumable: Option<(ResumeCancel, WorkflowRunStatus)>,
) -> Outcome {
    let counters = Counters {
        stopper: Arc::new(AtomicUsize::new(0)),
        after: Arc::new(AtomicUsize::new(0)),
    };
    let persistence = make_persistence();
    let child_runs = Arc::new(AtomicUsize::new(0));
    let resumable = resumable.map(|(mode, status)| {
        let mut run = new_run(&persistence, "child", None);
        run.status = status;
        (run, mode)
    });
    let prior_child_id = resumable.as_ref().map(|(run, _)| run.id.clone());
    let runner = ChildRunner {
        engine: engine(&counters),
        persistence: Arc::clone(&persistence),
        registry: registry(&counters),
        defs: children.into_iter().map(|d| (d.name.clone(), d)).collect(),
        child_runs: Arc::clone(&child_runs),
        resumable,
    };
    let run = new_run(&persistence, &top.name, None);
    let mut state = test_state(&persistence, &run.id, &top.name, registry(&counters));
    state.child_runner = Some(Arc::new(runner));
    let mut item_providers = runkon_flow::traits::item_provider::ItemProviderRegistry::new();
    item_providers.register(MockItemProvider::new(
        "tickets",
        vec![("ticket", "a", "A"), ("ticket", "b", "B")],
    ));
    state.registry = Arc::new(item_providers);
    let result = engine(&counters)
        .run(top, &mut state)
        .expect("run returns a result");
    Outcome {
        result,
        persistence,
        counters,
        child_runs: child_runs.load(Ordering::SeqCst),
        prior_child_id,
    }
}

fn parse(src: &str) -> WorkflowDef {
    parse_workflow_str(src, "test.wf").expect("DSL should parse")
}

fn run_status(o: &Outcome, run_id: &str) -> WorkflowRunStatus {
    o.persistence.get_run(run_id).unwrap().unwrap().status
}

fn assert_parent_cancelled(o: &Outcome) {
    assert_eq!(
        run_status(o, &o.result.workflow_run_id),
        WorkflowRunStatus::Cancelled
    );
    assert!(!o.result.all_succeeded);
    let cause = o
        .result
        .extensions
        .get::<RunCancellationCause>()
        .expect("cancellation cause on the parent result");
    assert!(
        matches!(cause.reason, CancellationReason::UserRequested(_)),
        "{:?}",
        cause.reason
    );
    assert!(o.result.extensions.get::<RunFailureCause>().is_none());
    assert_eq!(o.counters.after.load(Ordering::SeqCst), 0, "later step ran");
    let steps = o.persistence.get_steps(&o.result.workflow_run_id).unwrap();
    let wf_step = steps
        .iter()
        .find(|s| s.step_name == "workflow:child")
        .expect("workflow:child step row");
    assert!(wf_step.step_error.is_none(), "{:?}", wf_step.step_error);
}

#[test]
fn child_user_cancel_at_agent_step_cancels_parent() {
    let child = parse("workflow child {\n  call stopper\n}");
    let top = parse("workflow top {\n  call workflow child\n  call after\n}");
    let o = run_top(&top, vec![child]);
    assert_parent_cancelled(&o);
}

#[test]
fn child_user_cancel_inside_parallel_cancels_parent() {
    let child = parse("workflow child {\n  parallel {\n    call stopper\n    call clean\n  }\n}");
    let top = parse("workflow top {\n  call workflow child\n  call after\n}");
    let o = run_top(&top, vec![child]);
    assert_parent_cancelled(&o);
}

fn assert_resumed_cancel_keeps_prior_child_id(mode: ResumeCancel, prior: WorkflowRunStatus) {
    let top = parse("workflow top {\n  call workflow child\n  call after\n}");
    let o = run_top_with(&top, vec![], Some((mode, prior)));
    assert_parent_cancelled(&o);
    assert_eq!(o.child_runs, 1, "the resume path ran once");
    let steps = o.persistence.get_steps(&o.result.workflow_run_id).unwrap();
    let wf_step = steps
        .iter()
        .find(|s| s.step_name == "workflow:child")
        .expect("workflow:child step row");
    assert!(o.prior_child_id.is_some());
    assert_eq!(
        wf_step.child_run_id, o.prior_child_id,
        "the step row keeps the prior child run id"
    );
}

#[test]
fn resumed_child_user_cancel_err_cancels_parent_and_keeps_prior_child_id() {
    assert_resumed_cancel_keeps_prior_child_id(ResumeCancel::Err, WorkflowRunStatus::Failed);
}

#[test]
fn resumed_child_user_cancel_ok_result_cancels_parent_and_keeps_prior_child_id() {
    assert_resumed_cancel_keeps_prior_child_id(
        ResumeCancel::OkWithCause,
        WorkflowRunStatus::Failed,
    );
}

// A stopped prior child is resumable (#279), so it goes to `resume_child` like a failed
// one, rather than being replaced by a new child run.
#[test]
fn a_stopped_prior_child_is_resumed() {
    assert_resumed_cancel_keeps_prior_child_id(ResumeCancel::Err, WorkflowRunStatus::Stopped);
}

#[test]
fn a_final_prior_child_is_not_resumed_and_a_new_child_runs() {
    for status in [WorkflowRunStatus::Completed, WorkflowRunStatus::Cancelled] {
        let child = parse("workflow child {\n  call clean\n}");
        let top = parse("workflow top {\n  call workflow child\n  call after\n}");
        // `resume_child` would report a user cancel, so a resume would cancel the parent.
        let o = run_top_with(&top, vec![child], Some((ResumeCancel::Err, status.clone())));
        assert_eq!(
            run_status(&o, &o.result.workflow_run_id),
            WorkflowRunStatus::Completed,
            "prior child {status}"
        );
        assert_eq!(o.child_runs, 1, "one new child run for prior {status}");
        let steps = o.persistence.get_steps(&o.result.workflow_run_id).unwrap();
        let wf_step = steps
            .iter()
            .find(|s| s.step_name == "workflow:child")
            .expect("workflow:child step row");
        assert_ne!(
            wf_step.child_run_id, o.prior_child_id,
            "prior child {status}"
        );
    }
}

#[test]
fn user_cancelled_child_is_not_retried() {
    let child = parse("workflow child {\n  call stopper\n}");
    let top = WorkflowDef {
        body: vec![WorkflowNode::CallWorkflow(CallWorkflowNode {
            optional: false,
            workflow: "child".to_string(),
            inputs: HashMap::new(),
            retries: 2,
            on_fail: None,
            as_identity: None,
            on_child_stop: Default::default(),
            resource: None,
        })],
        ..parse("workflow top {\n  call after\n}")
    };
    let o = run_top(&top, vec![child]);
    assert_eq!(o.child_runs, 1, "a user cancel must not be retried");
    assert_eq!(o.counters.stopper.load(Ordering::SeqCst), 1);
    assert_eq!(
        run_status(&o, &o.result.workflow_run_id),
        WorkflowRunStatus::Cancelled
    );
}

#[test]
fn failing_child_still_fails_parent() {
    let child = parse("workflow child {\n  call failing\n}");
    let top = parse("workflow top {\n  call workflow child\n  call after\n}");
    let o = run_top(&top, vec![child]);
    assert_eq!(
        run_status(&o, &o.result.workflow_run_id),
        WorkflowRunStatus::Failed
    );
    assert!(o.result.extensions.get::<RunFailureCause>().is_some());
    assert!(o.result.extensions.get::<RunCancellationCause>().is_none());
}

#[test]
fn child_timeout_cancel_still_fails_parent_step() {
    let child = parse("workflow child {\n  call timeouter\n}");
    let top = parse("workflow top {\n  call workflow child\n  call after\n}");
    let o = run_top(&top, vec![child]);
    assert_eq!(
        run_status(&o, &o.result.workflow_run_id),
        WorkflowRunStatus::Failed,
        "a child's step timeout is a failure, not a user cancel"
    );
    assert_eq!(o.counters.after.load(Ordering::SeqCst), 0);
}

#[test]
fn cancelled_run_reports_the_body_reason_when_the_token_is_not_cancelled() {
    let counters = Counters {
        stopper: Arc::new(AtomicUsize::new(0)),
        after: Arc::new(AtomicUsize::new(0)),
    };
    let persistence = make_persistence();
    let def = parse("workflow w {\n  call timeouter\n}");
    let run = new_run(&persistence, "w", None);
    let mut state = test_state(&persistence, &run.id, "w", registry(&counters));
    let result = engine(&counters).run(&def, &mut state).expect("result");
    let cause = result
        .extensions
        .get::<RunCancellationCause>()
        .expect("cancellation cause");
    assert_eq!(cause.reason, CancellationReason::Timeout);
}

#[test]
fn foreach_child_user_cancel_cancels_parent_and_skips_later_step() {
    let child = parse("workflow child {\n  call stopper\n}");
    let top = parse(
        "workflow top {\n  foreach fan {\n    over = tickets\n    max_parallel = 1\n    workflow = child\n  }\n  call after\n}",
    );
    let o = run_top(&top, vec![child]);
    assert_eq!(
        run_status(&o, &o.result.workflow_run_id),
        WorkflowRunStatus::Cancelled
    );
    assert!(!o.result.all_succeeded);
    let cause = o
        .result
        .extensions
        .get::<RunCancellationCause>()
        .expect("cancellation cause on the parent result");
    assert!(
        matches!(cause.reason, CancellationReason::UserRequested(_)),
        "{:?}",
        cause.reason
    );
    assert!(o.result.extensions.get::<RunFailureCause>().is_none());
    assert_eq!(o.counters.after.load(Ordering::SeqCst), 0, "later step ran");
    assert_eq!(o.child_runs, 1, "the cancel must stop further items");
}
