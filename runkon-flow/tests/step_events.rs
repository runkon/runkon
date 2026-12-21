//! #272: every step kind emits `StepStarted` (one per attempt) and `StepCompleted` with
//! the step's terminal status. A step skipped by its condition emits nothing.

mod common;

use std::collections::HashMap;
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use runkon_flow::dsl::{
    AgentRef, ApprovalMode, CallWorkflowNode, GateKind, GateNode, OnChildFail, OnChildStop,
    OnFailAction, OnTimeout, ParallelNode, QualityGateConfig, ScriptNode, WorkflowDef,
    WorkflowNode,
};
use runkon_flow::engine::{
    ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner, ExecutionState,
};
use runkon_flow::engine_error::{EngineError, Result as EngineResult};
use runkon_flow::events::EngineEvent;
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::WorkflowStepStatus;
use runkon_flow::traits::action_executor::{ActionOutput, ActionParams, ActionRegistry, StepInfo};
use runkon_flow::traits::gate_resolver::{GateParams, GatePoll, GateResolver};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::{GateAnswer, NewRun};
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::types::{WorkflowExecConfig, WorkflowResult, WorkflowRun};
use runkon_flow::{FlowEngine, FlowEngineBuilder, ItemProviderRegistry};

use common::{
    call_node, foreach_node, gate_node, make_def, make_persistence, make_state, named_executors,
    ActionExecutor, FailingExecutor, ForwardSink, MockExecutor, MockItemProvider, VecSink,
};

use WorkflowStepStatus::{Completed, Failed};

/// A step event, without its timestamp.
#[derive(Debug, Clone, PartialEq)]
enum Ev {
    Started(String),
    Completed(String, WorkflowStepStatus),
    Retrying(String, u32),
}

fn started(name: &str) -> Ev {
    Ev::Started(name.to_string())
}

fn completed(name: &str, status: WorkflowStepStatus) -> Ev {
    Ev::Completed(name.to_string(), status)
}

/// The step events `sink` received for `run_id`, in order. Checks that `succeeded`
/// agrees with `status` on every `StepCompleted`.
fn step_events(sink: &VecSink, run_id: &str) -> Vec<Ev> {
    sink.collected()
        .into_iter()
        .filter(|e| e.run_id == run_id)
        .filter_map(|e| match e.event {
            EngineEvent::StepStarted { step_name } => Some(Ev::Started(step_name)),
            EngineEvent::StepCompleted {
                step_name,
                succeeded,
                status,
            } => {
                assert_eq!(succeeded, status == Completed, "{step_name}: {status:?}");
                Some(Ev::Completed(step_name, status))
            }
            EngineEvent::StepRetrying { step_name, attempt } => {
                Some(Ev::Retrying(step_name, attempt))
            }
            _ => None,
        })
        .collect()
}

/// Every `StepStarted` is followed by one `StepCompleted` for the same step.
fn assert_paired(events: &[Ev]) {
    let mut open: Vec<&str> = Vec::new();
    for e in events {
        match e {
            Ev::Started(name) => open.push(name),
            Ev::Completed(name, _) => {
                let i = open
                    .iter()
                    .position(|n| *n == name.as_str())
                    .unwrap_or_else(|| panic!("StepCompleted without StepStarted: {name}"));
                open.remove(i);
            }
            Ev::Retrying(..) => {}
        }
    }
    assert!(
        open.is_empty(),
        "StepStarted without StepCompleted: {open:?}"
    );
}

fn script(name: &str, run: &str, retries: u32) -> WorkflowNode {
    WorkflowNode::Script(ScriptNode {
        name: name.to_string(),
        run: run.to_string(),
        env: HashMap::new(),
        timeout: None,
        retries,
        on_fail: None,
        as_identity: None,
        resource: None,
    })
}

fn call_wf(name: &str) -> WorkflowNode {
    WorkflowNode::CallWorkflow(CallWorkflowNode {
        optional: false,
        workflow: name.to_string(),
        inputs: HashMap::new(),
        retries: 0,
        on_fail: None,
        as_identity: None,
        on_child_stop: OnChildStop::default(),
        resource: None,
    })
}

/// An engine with `executors` and a sink, and a state for `def` on a fresh run.
fn setup(
    def_name: &str,
    executors: impl Fn() -> Vec<Box<dyn ActionExecutor>>,
) -> (
    Arc<FlowEngine>,
    Arc<VecSink>,
    Arc<InMemoryWorkflowPersistence>,
    ExecutionState,
) {
    let sink = VecSink::new();
    let engine = executors()
        .into_iter()
        .fold(FlowEngineBuilder::new(), |b, e| b.action(e))
        .gate_resolver(StubApprovalResolver)
        .event_sink(Box::new(ForwardSink(Arc::clone(&sink))))
        .build()
        .expect("engine build failed");
    let persistence = make_persistence();
    let state = make_state(
        def_name,
        Arc::clone(&persistence),
        named_executors(executors()),
    );
    (Arc::new(engine), sink, persistence, state)
}

/// Registers `human_approval`; stays Pending, so only manual decisions release a gate.
struct StubApprovalResolver;

impl GateResolver for StubApprovalResolver {
    fn gate_kind(&self) -> GateKind {
        GateKind::parse("human_approval")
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

/// Returns a confidence score as structured output, for quality gates.
struct Scored;

impl ActionExecutor for Scored {
    fn name(&self) -> &str {
        "prior"
    }
    fn execute(
        &self,
        _ctx: &dyn RunContext,
        _info: &StepInfo,
        _params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        Ok(ActionOutput {
            structured_output: Some(r#"{"confidence": 90}"#.to_string()),
            ..Default::default()
        })
    }
}

/// Runs child workflows by name on the same engine and persistence, so their events reach
/// the same sink under the child run's id.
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
        let run = self.persistence.create_run(
            NewRun {
                workflow_name: workflow_name.to_string(),
                parent_run_id: parent_ctx.workflow_run_id.clone(),
                parent_workflow_run_id: Some(parent_ctx.workflow_run_id.clone()),
                dry_run: false,
                trigger: "test".to_string(),
                definition_snapshot: None,
            },
            chrono::Utc::now(),
        )?;
        let mut state = runkon_flow::test_helpers::make_test_execution_state(
            Arc::clone(&self.persistence) as Arc<dyn WorkflowPersistence>,
            run.id,
        );
        state.action_registry = Arc::new(ActionRegistry::from_executors(
            named_executors(worker()),
            None,
        ));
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
        unimplemented!("children are not resumed in these tests")
    }

    fn find_resumable_child(
        &self,
        _parent_run_id: &str,
        _workflow_name: &str,
    ) -> EngineResult<Option<WorkflowRun>> {
        Ok(None)
    }
}

fn worker() -> Vec<Box<dyn ActionExecutor>> {
    vec![Box::new(MockExecutor::new("worker"))]
}

fn child_runner(
    engine: &Arc<FlowEngine>,
    persistence: &Arc<InMemoryWorkflowPersistence>,
) -> Arc<ChildRunner> {
    let child = make_def("child", vec![call_node("worker")]);
    Arc::new(ChildRunner {
        engine: Arc::clone(engine),
        persistence: Arc::clone(persistence),
        defs: HashMap::from([(child.name.clone(), child)]),
    })
}

/// The run ids other than `parent` that `sink` received events for, in first-seen order.
fn other_runs(sink: &VecSink, parent: &str) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    for e in sink.collected() {
        if e.run_id != parent && !ids.contains(&e.run_id) {
            ids.push(e.run_id);
        }
    }
    ids
}

// ---------------------------------------------------------------------------
// script
// ---------------------------------------------------------------------------

#[test]
fn script_step_emits_started_and_completed() {
    let (engine, sink, _p, mut state) = setup("script", Vec::new);
    let def = make_def("script", vec![script("say", "echo ok", 0)]);
    let run_id = state.workflow_run_id.clone();

    let result = engine.run(&def, &mut state).expect("run should succeed");
    assert!(result.all_succeeded);

    let events = step_events(&sink, &run_id);
    assert_eq!(events, vec![started("say"), completed("say", Completed)]);
}

#[test]
fn script_retry_emits_one_started_per_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let flag = dir.path().join("ran-once");
    // Fails the first time (and leaves the flag), succeeds the second.
    let run = format!(
        "if [ -f '{0}' ]; then exit 0; fi; touch '{0}'; exit 1",
        flag.display()
    );
    let (engine, sink, _p, mut state) = setup("retry", Vec::new);
    let def = make_def("retry", vec![script("flaky", &run, 1)]);
    let run_id = state.workflow_run_id.clone();

    let result = engine.run(&def, &mut state).expect("run should succeed");
    assert!(result.all_succeeded);

    let events = step_events(&sink, &run_id);
    assert_eq!(
        events,
        vec![
            started("flaky"),
            completed("flaky", Failed),
            Ev::Retrying("flaky".to_string(), 1),
            started("flaky"),
            completed("flaky", Completed),
        ]
    );
}

// ---------------------------------------------------------------------------
// call
// ---------------------------------------------------------------------------

#[test]
fn failed_call_emits_completed_with_failed_status() {
    let (engine, sink, _p, mut state) = setup("call-fail", || {
        vec![Box::new(FailingExecutor) as Box<dyn ActionExecutor>]
    });
    state.exec_config.fail_fast = false;
    let def = make_def("call-fail", vec![call_node("failing")]);
    let run_id = state.workflow_run_id.clone();

    let _ = engine.run(&def, &mut state);

    let events = step_events(&sink, &run_id);
    assert_eq!(
        events,
        vec![started("failing"), completed("failing", Failed)]
    );
}

// ---------------------------------------------------------------------------
// gates
// ---------------------------------------------------------------------------

#[test]
fn human_gate_emits_started_while_waiting_and_completed_when_approved() {
    let sink = VecSink::new();
    let p = make_persistence();
    let (tx, rx) = mpsc::channel();
    let (thread_sink, thread_p) = (Arc::clone(&sink), Arc::clone(&p));
    // The engine and state are built on the run's thread.
    let handle = std::thread::spawn(move || {
        let engine = FlowEngineBuilder::new()
            .gate_resolver(StubApprovalResolver)
            .event_sink(Box::new(ForwardSink(thread_sink)))
            .build()
            .expect("engine build failed");
        let mut gate = match gate_node("review") {
            WorkflowNode::Gate(g) => g,
            _ => unreachable!(),
        };
        gate.timeout_secs = Some(60);
        let def = make_def("gate", vec![WorkflowNode::Gate(gate)]);
        let mut state = make_state("gate", thread_p, HashMap::new());
        state.exec_config = WorkflowExecConfig {
            poll_interval: Duration::from_millis(1),
            ..WorkflowExecConfig::default()
        };
        tx.send(state.workflow_run_id.clone()).unwrap();
        engine.run(&def, &mut state)
    });
    let run_id = rx.recv_timeout(Duration::from_secs(10)).unwrap();

    // Wait for the waiting gate row and its event (emitted just after the row is written).
    let deadline = Instant::now() + Duration::from_secs(10);
    let gate_id = loop {
        let steps = p.get_steps(&run_id).unwrap_or_default();
        let waiting = steps
            .iter()
            .find(|s| s.step_name == "review" && s.status == WorkflowStepStatus::Waiting);
        if let Some(g) = waiting.filter(|_| !step_events(&sink, &run_id).is_empty()) {
            break g.id.clone();
        }
        assert!(Instant::now() < deadline, "gate never reached Waiting");
        std::thread::sleep(Duration::from_millis(2));
    };
    assert_eq!(step_events(&sink, &run_id), vec![started("review")]);

    assert_eq!(
        p.approve_gate(&run_id, &gate_id, "tester", None, None, chrono::Utc::now())
            .unwrap(),
        GateAnswer::Recorded
    );
    let result = handle.join().unwrap().expect("run should succeed");
    assert!(result.all_succeeded);

    assert_eq!(
        step_events(&sink, &run_id),
        vec![started("review"), completed("review", Completed)]
    );
}

#[test]
fn quality_gate_emits_started_and_completed() {
    let (engine, sink, _p, mut state) =
        setup("qg", || vec![Box::new(Scored) as Box<dyn ActionExecutor>]);
    let def = make_def(
        "qg",
        vec![
            call_node("prior"),
            WorkflowNode::Gate(GateNode {
                name: "quality_check".to_string(),
                gate_type: GateKind::Quality,
                prompt: None,
                min_approvals: 1,
                approval_mode: ApprovalMode::default(),
                timeout_secs: Some(0),
                on_timeout: OnTimeout::Fail,
                on_reject: Default::default(),
                as_identity: None,
                quality_gate: Some(QualityGateConfig {
                    source: "prior".to_string(),
                    threshold: 80,
                    on_fail_action: OnFailAction::Fail,
                }),
                options: None,
            }),
        ],
    );
    let run_id = state.workflow_run_id.clone();

    let result = engine.run(&def, &mut state).expect("run should succeed");
    assert!(result.all_succeeded);

    assert_eq!(
        step_events(&sink, &run_id),
        vec![
            started("prior"),
            completed("prior", Completed),
            started("quality_check"),
            completed("quality_check", Completed),
        ]
    );
}

#[test]
fn dry_run_gate_emits_started_and_completed() {
    let (engine, sink, _p, mut state) = setup("gate-dry-run", Vec::new);
    state.exec_config = WorkflowExecConfig {
        dry_run: true,
        ..WorkflowExecConfig::default()
    };
    let def = make_def("gate-dry-run", vec![gate_node("approval")]);
    let run_id = state.workflow_run_id.clone();

    let result = engine.run(&def, &mut state).expect("run should succeed");
    assert!(result.all_succeeded);

    assert_eq!(
        step_events(&sink, &run_id),
        vec![started("approval"), completed("approval", Completed)]
    );
}

// ---------------------------------------------------------------------------
// call workflow
// ---------------------------------------------------------------------------

#[test]
fn call_workflow_emits_for_the_parent_step_and_the_child_runs_steps() {
    let (engine, sink, p, mut state) = setup("parent", worker);
    state.child_runner = Some(child_runner(&engine, &p));
    let def = make_def("parent", vec![call_wf("child")]);
    let run_id = state.workflow_run_id.clone();

    let result = engine.run(&def, &mut state).expect("run should succeed");
    assert!(result.all_succeeded);

    assert_eq!(
        step_events(&sink, &run_id),
        vec![
            started("workflow:child"),
            completed("workflow:child", Completed)
        ]
    );
    let child_run_id = p
        .get_steps(&run_id)
        .unwrap()
        .into_iter()
        .find(|s| s.step_name == "workflow:child")
        .and_then(|s| s.child_run_id)
        .expect("the step records its child run");
    assert_eq!(other_runs(&sink, &run_id), vec![child_run_id.clone()]);
    assert_eq!(
        step_events(&sink, &child_run_id),
        vec![started("worker"), completed("worker", Completed)]
    );
}

// ---------------------------------------------------------------------------
// parallel
// ---------------------------------------------------------------------------

#[test]
fn parallel_emits_for_the_block_and_each_call_but_not_a_skipped_call() {
    let (engine, sink, _p, mut state) = setup("par", || {
        vec![
            Box::new(MockExecutor::new("first")) as Box<dyn ActionExecutor>,
            Box::new(MockExecutor::new("a")),
            Box::new(MockExecutor::new("b")),
            Box::new(MockExecutor::new("c")),
        ]
    });
    let def = make_def(
        "par",
        vec![
            call_node("first"),
            WorkflowNode::Parallel(ParallelNode {
                fail_fast: true,
                min_success: None,
                calls: vec![
                    AgentRef::Name("a".to_string()),
                    AgentRef::Name("b".to_string()),
                    AgentRef::Name("c".to_string()),
                ],
                output: None,
                call_outputs: HashMap::new(),
                with: vec![],
                call_with: HashMap::new(),
                // `c` runs only if `first` emitted `go`, which it does not: it is skipped.
                call_if: HashMap::from([(
                    "2".to_string(),
                    ("first".to_string(), "go".to_string()),
                )]),
                call_retries: HashMap::new(),
                call_require_output: HashMap::new(),
                resource: None,
            }),
        ],
    );
    let run_id = state.workflow_run_id.clone();

    let result = engine.run(&def, &mut state).expect("run should succeed");
    assert!(result.all_succeeded);

    let events = step_events(&sink, &run_id);
    assert_paired(&events);
    let block = "parallel(a, b, c)";
    assert_eq!(
        events.get(..5),
        Some(
            &[
                started("first"),
                completed("first", Completed),
                started(block),
                started("a"),
                started("b"),
            ][..]
        )
    );
    assert_eq!(events.last(), Some(&completed(block, Completed)));
    for name in ["a", "b"] {
        assert!(events.contains(&completed(name, Completed)), "{events:?}");
    }
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Ev::Started(n) | Ev::Completed(n, _) if n == "c")),
        "a call skipped by its condition emits nothing: {events:?}"
    );
    assert_eq!(events.len(), 8, "{events:?}");
}

// ---------------------------------------------------------------------------
// foreach
// ---------------------------------------------------------------------------

#[test]
fn foreach_emits_for_the_block_row_and_each_items_child_steps() {
    let (engine, sink, p, mut state) = setup("fan", worker);
    state.child_runner = Some(child_runner(&engine, &p));
    let mut registry = ItemProviderRegistry::new();
    registry.register(MockItemProvider::new(
        "items",
        vec![("issue", "1", "r1"), ("issue", "2", "r2")],
    ));
    state.registry = Arc::new(registry);
    let def = make_def(
        "fan",
        vec![WorkflowNode::ForEach(foreach_node(
            "each",
            "items",
            "child",
            1,
            OnChildFail::Continue,
        ))],
    );
    let run_id = state.workflow_run_id.clone();

    let result = engine.run(&def, &mut state).expect("run should succeed");
    assert!(result.all_succeeded);

    assert_eq!(
        step_events(&sink, &run_id),
        vec![
            started("foreach:each"),
            completed("foreach:each", Completed)
        ]
    );
    let children = other_runs(&sink, &run_id);
    assert_eq!(children.len(), 2, "one child run per item: {children:?}");
    for child in children {
        assert_eq!(
            step_events(&sink, &child),
            vec![started("worker"), completed("worker", Completed)]
        );
    }
}

// ---------------------------------------------------------------------------
// A whole run
// ---------------------------------------------------------------------------

#[test]
fn every_started_step_completes_in_a_finished_run() {
    let (engine, sink, p, mut state) = setup("mixed", worker);
    state.child_runner = Some(child_runner(&engine, &p));
    let def = make_def(
        "mixed",
        vec![
            script("say", "echo ok", 0),
            call_node("worker"),
            call_wf("child"),
        ],
    );
    let run_id = state.workflow_run_id.clone();

    let result = engine.run(&def, &mut state).expect("run should succeed");
    assert!(result.all_succeeded);

    for run in std::iter::once(run_id.clone()).chain(other_runs(&sink, &run_id)) {
        let events = step_events(&sink, &run);
        assert!(!events.is_empty(), "{run}");
        assert_paired(&events);
    }
}
