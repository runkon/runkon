mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use runkon_flow::dsl::{
    ApprovalMode, GateNode, GateOptions, OnFailAction, OnTimeout, QualityGateConfig, WorkflowNode,
};
use runkon_flow::engine_error::EngineError;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::traits::action_executor::ActionOutput;
use runkon_flow::traits::gate_resolver::{GateParams, GatePoll, GateResolver};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::types::WorkflowExecConfig;
use runkon_flow::CancellationReason;
use runkon_flow::FlowEngineBuilder;

use common::{
    call_node, gate_node, make_def, make_def_with_always, make_persistence, make_state,
    named_executors, timeout_gate, ActionExecutor, FailingExecutor, ForwardSink, MockExecutor,
    VecSink,
};

// ---------------------------------------------------------------------------
// Stub gate resolver — satisfies validation; stays Pending so the gate waits on
// manual decisions (or its timeout).
// ---------------------------------------------------------------------------

struct StubApprovalResolver;

impl GateResolver for StubApprovalResolver {
    fn gate_kind(&self) -> runkon_flow::dsl::GateKind {
        runkon_flow::dsl::GateKind::parse("human_approval")
    }
    fn poll(
        &self,
        _run_id: &str,
        _params: &GateParams,
        _ctx: &dyn RunContext,
    ) -> Result<GatePoll, runkon_flow::engine_error::EngineError> {
        Ok(GatePoll::Pending)
    }
}

// ---------------------------------------------------------------------------
// Gate dry-run auto-approve
// ---------------------------------------------------------------------------

#[test]
fn gate_dry_run_auto_approve() {
    let engine = FlowEngineBuilder::new()
        .gate_resolver(StubApprovalResolver)
        .build()
        .expect("engine build failed");

    let def = make_def("gate-dry-run", vec![gate_node("approval")]);

    let persistence = make_persistence();
    let mut state = make_state("gate-dry-run", Arc::clone(&persistence), HashMap::new());
    // dry_run = true auto-approves all gates
    state.exec_config = WorkflowExecConfig {
        dry_run: true,
        ..WorkflowExecConfig::default()
    };

    let result = engine.run(&def, &mut state).expect("run should succeed");

    assert!(result.all_succeeded, "dry-run gate should auto-approve");

    let steps = persistence
        .get_steps(&result.workflow_run_id)
        .expect("get_steps failed");
    assert_eq!(steps.len(), 1, "one step for the gate");
    assert_eq!(
        steps[0].status,
        WorkflowStepStatus::Completed,
        "gate step should be Completed in dry-run"
    );
}

// ---------------------------------------------------------------------------
// Gate timeout → fail
// ---------------------------------------------------------------------------

#[test]
fn gate_timeout_fail() {
    let engine = FlowEngineBuilder::new()
        .gate_resolver(StubApprovalResolver)
        .build()
        .expect("engine build failed");

    // timeout_secs = 0 with a very short poll_interval causes the gate to time
    // out after a single poll cycle. on_timeout = Fail so the run fails.
    let def = make_def("gate-timeout", vec![timeout_gate(OnTimeout::Fail)]);

    let persistence = make_persistence();
    let mut state = make_state("gate-timeout", Arc::clone(&persistence), HashMap::new());
    state.exec_config = WorkflowExecConfig {
        poll_interval: Duration::from_millis(1),
        ..WorkflowExecConfig::default()
    };

    // run may return Ok(result) with all_succeeded=false or Err on timeout
    let run_id = state.workflow_run_id.clone();
    let _ = engine.run(&def, &mut state);

    let steps = persistence.get_steps(&run_id).expect("get_steps failed");

    // on_timeout=Fail marks the step as Failed (not TimedOut); TimedOut is used
    // only by on_timeout=Continue so the distinction is observable in the DB.
    let timed_out_or_failed = steps.iter().any(|s| {
        matches!(
            s.status,
            WorkflowStepStatus::Failed | WorkflowStepStatus::TimedOut
        )
    });
    assert!(
        timed_out_or_failed,
        "gate step should be marked Failed or TimedOut on timeout; got: {:?}",
        steps
    );
    // Verify the gate step was recorded with the timeout error text
    let gate_step = steps.iter().find(|s| s.step_name == "approval");
    assert!(gate_step.is_some(), "gate step record should exist");
    let result_text = gate_step.unwrap().result_text.as_deref().unwrap_or("");
    assert!(
        result_text.contains("timed out"),
        "result_text should mention timeout; got: {result_text}"
    );
}

// ---------------------------------------------------------------------------
// Gate timeout → continue
// ---------------------------------------------------------------------------

#[test]
fn gate_timeout_continue_succeeds() {
    let engine = FlowEngineBuilder::new()
        .gate_resolver(StubApprovalResolver)
        .build()
        .expect("engine build failed");

    let def = make_def(
        "gate-timeout-continue",
        vec![timeout_gate(OnTimeout::Continue)],
    );

    let persistence = make_persistence();
    let mut state = make_state(
        "gate-timeout-continue",
        Arc::clone(&persistence),
        HashMap::new(),
    );
    state.exec_config = WorkflowExecConfig {
        poll_interval: Duration::from_millis(1),
        ..WorkflowExecConfig::default()
    };

    let result = engine
        .run(&def, &mut state)
        .expect("run should succeed with on_timeout=continue");

    assert!(
        result.all_succeeded,
        "on_timeout=continue should let the workflow succeed"
    );
}

// ---------------------------------------------------------------------------
// Step failure propagates — WorkflowResult.all_succeeded = false
// ---------------------------------------------------------------------------

#[test]
fn step_failure_marks_run_failed() {
    let engine = FlowEngineBuilder::new()
        .action(Box::new(FailingExecutor))
        .build()
        .expect("engine build failed");

    let def = make_def("step-fail", vec![call_node("failing")]);

    let persistence = make_persistence();
    let mut state = make_state(
        "step-fail",
        Arc::clone(&persistence),
        named_executors([Box::new(FailingExecutor) as Box<dyn ActionExecutor>]),
    );

    let result = engine
        .run(&def, &mut state)
        .expect("run returns Ok even on step failure");

    assert!(
        !result.all_succeeded,
        "failed step should set all_succeeded = false"
    );

    let steps = persistence
        .get_steps(&result.workflow_run_id)
        .expect("get_steps failed");
    let failed_step = steps.iter().find(|s| s.step_name == "failing");
    assert!(failed_step.is_some(), "failing step should be recorded");
    assert_eq!(
        failed_step.unwrap().status,
        WorkflowStepStatus::Failed,
        "failing step status should be Failed"
    );
}

// ---------------------------------------------------------------------------
// Always block runs even when body step fails
// ---------------------------------------------------------------------------

#[test]
fn always_block_runs_on_failure() {
    let engine = FlowEngineBuilder::new()
        .action(Box::new(FailingExecutor))
        .action(Box::new(MockExecutor::new("cleanup")))
        .build()
        .expect("engine build failed");

    let def = make_def_with_always(
        "always-fail",
        vec![call_node("failing")],
        vec![call_node("cleanup")],
    );

    let persistence = make_persistence();
    let mut state = make_state(
        "always-fail",
        Arc::clone(&persistence),
        named_executors([
            Box::new(FailingExecutor) as Box<dyn ActionExecutor>,
            Box::new(MockExecutor::new("cleanup")) as Box<dyn ActionExecutor>,
        ]),
    );

    let result = engine.run(&def, &mut state).expect("run returns Ok");

    assert!(
        !result.all_succeeded,
        "body failure should set all_succeeded = false"
    );

    let run_id = &result.workflow_run_id;
    let steps = persistence.get_steps(run_id).expect("get_steps failed");

    let cleanup_ran = steps.iter().any(|s| s.step_name == "cleanup");
    assert!(
        cleanup_ran,
        "always-block cleanup step should run even when body fails"
    );
}

// ---------------------------------------------------------------------------
// Pre-cancelled token stops execution
// ---------------------------------------------------------------------------

#[test]
fn pre_cancelled_token_stops_run() {
    let engine = FlowEngineBuilder::new()
        .action(Box::new(MockExecutor::new("should-not-run")))
        .build()
        .expect("engine build failed");

    let def = make_def("cancel-test", vec![call_node("should-not-run")]);

    let persistence = make_persistence();
    let mut state = make_state(
        "cancel-test",
        Arc::clone(&persistence),
        named_executors([Box::new(MockExecutor::new("should-not-run")) as Box<dyn ActionExecutor>]),
    );

    // Cancel before run starts
    state
        .cancellation
        .cancel(CancellationReason::UserRequested(None));

    let outcome = engine.run(&def, &mut state);
    let did_not_succeed = match outcome {
        Ok(wr) => !wr.all_succeeded,
        Err(_) => true,
    };
    assert!(
        did_not_succeed,
        "run with pre-cancelled token should not complete successfully"
    );
}

// ---------------------------------------------------------------------------
// ChannelEventSink — ordered event assertions
// ---------------------------------------------------------------------------

#[test]
fn channel_event_sink_records_events_in_order() {
    use runkon_flow::events::{EngineEventData, EventSink};
    use runkon_flow::EngineEvent;
    use std::sync::mpsc;

    struct TestChannelSink(mpsc::Sender<EngineEventData>);
    impl EventSink for TestChannelSink {
        fn emit(&self, event: &EngineEventData) {
            let _ = self.0.send(event.clone());
        }
    }

    let (tx, rx) = mpsc::channel();
    let engine = FlowEngineBuilder::new()
        .action(Box::new(MockExecutor::new("worker")))
        .event_sink(Box::new(TestChannelSink(tx)))
        .build()
        .expect("engine build failed");

    let def = make_def("channel-sink", vec![call_node("worker")]);

    let persistence = make_persistence();
    let mut state = make_state(
        "channel-sink",
        Arc::clone(&persistence),
        named_executors([Box::new(MockExecutor::new("worker")) as Box<dyn ActionExecutor>]),
    );

    engine.run(&def, &mut state).expect("run should succeed");

    let events: Vec<_> = rx.try_iter().collect();
    assert!(
        !events.is_empty(),
        "channel event sink should receive events"
    );

    let first = &events[0].event;
    assert!(
        matches!(first, EngineEvent::RunStarted { .. }),
        "first event should be RunStarted; got: {:?}",
        first
    );
    let last = &events.last().unwrap().event;
    assert!(
        matches!(last, EngineEvent::RunCompleted { .. }),
        "last event should be RunCompleted; got: {:?}",
        last
    );
}

// ---------------------------------------------------------------------------
// Multi-step with failure: fail_fast stops subsequent steps
// ---------------------------------------------------------------------------

#[test]
fn fail_fast_stops_after_first_failure() {
    let engine = FlowEngineBuilder::new()
        .action(Box::new(FailingExecutor))
        .action(Box::new(MockExecutor::new("subsequent")))
        .build()
        .expect("engine build failed");

    let def = make_def(
        "fail-fast",
        vec![call_node("failing"), call_node("subsequent")],
    );

    let persistence = make_persistence();
    let mut state = make_state(
        "fail-fast",
        Arc::clone(&persistence),
        named_executors([
            Box::new(FailingExecutor) as Box<dyn ActionExecutor>,
            Box::new(MockExecutor::new("subsequent")) as Box<dyn ActionExecutor>,
        ]),
    );
    // fail_fast = true is the default
    state.exec_config = WorkflowExecConfig {
        fail_fast: true,
        ..WorkflowExecConfig::default()
    };

    let result = engine.run(&def, &mut state).expect("run returns Ok");

    assert!(!result.all_succeeded);

    let steps = persistence
        .get_steps(&result.workflow_run_id)
        .expect("get_steps failed");

    let subsequent_ran = steps.iter().any(|s| s.step_name == "subsequent");
    assert!(
        !subsequent_ran,
        "subsequent step should be skipped due to fail_fast; got steps: {:?}",
        steps
    );
}

// ---------------------------------------------------------------------------
// Event sink: VecSink captures StepStarted and StepCompleted
// ---------------------------------------------------------------------------

#[test]
fn event_sink_captures_step_events() {
    let sink = VecSink::new();
    let sink_ref = Arc::clone(&sink);

    let engine = FlowEngineBuilder::new()
        .action(Box::new(MockExecutor::new("step-a")))
        .event_sink(Box::new(ForwardSink(sink_ref)))
        .build()
        .expect("engine build failed");

    let def = make_def("step-events", vec![call_node("step-a")]);

    let persistence = make_persistence();
    let mut state = make_state(
        "step-events",
        Arc::clone(&persistence),
        named_executors([Box::new(MockExecutor::new("step-a")) as Box<dyn ActionExecutor>]),
    );

    engine.run(&def, &mut state).expect("run should succeed");

    let events = sink.collected();
    let kinds: Vec<&str> = events
        .iter()
        .map(|e| match &e.event {
            runkon_flow::EngineEvent::RunStarted { .. } => "RunStarted",
            runkon_flow::EngineEvent::RunCompleted { .. } => "RunCompleted",
            runkon_flow::EngineEvent::RunResumed { .. } => "RunResumed",
            runkon_flow::EngineEvent::RunCancelled { .. } => "RunCancelled",
            runkon_flow::EngineEvent::StepStarted { .. } => "StepStarted",
            runkon_flow::EngineEvent::StepCompleted { .. } => "StepCompleted",
            runkon_flow::EngineEvent::StepRetrying { .. } => "StepRetrying",
            runkon_flow::EngineEvent::GateWaiting { .. } => "GateWaiting",
            runkon_flow::EngineEvent::GateResolved { .. } => "GateResolved",
            runkon_flow::EngineEvent::FanOutItemsCollected { .. } => "FanOutItemsCollected",
            runkon_flow::EngineEvent::FanOutItemStarted { .. } => "FanOutItemStarted",
            runkon_flow::EngineEvent::FanOutItemCompleted { .. } => "FanOutItemCompleted",
            runkon_flow::EngineEvent::MetricsUpdated { .. } => "MetricsUpdated",
            _ => "Other",
        })
        .collect();

    assert!(
        kinds.contains(&"StepStarted"),
        "should have StepStarted event; got: {:?}",
        kinds
    );
    assert!(
        kinds.contains(&"StepCompleted"),
        "should have StepCompleted event; got: {:?}",
        kinds
    );
}

// ---------------------------------------------------------------------------
// Quality gate helpers
// ---------------------------------------------------------------------------

fn quality_gate_node(
    name: &str,
    source: &str,
    threshold: u32,
    on_fail: OnFailAction,
) -> WorkflowNode {
    WorkflowNode::Gate(GateNode {
        name: name.to_string(),
        gate_type: runkon_flow::dsl::GateKind::Quality,
        prompt: None,
        min_approvals: 1,
        approval_mode: ApprovalMode::default(),
        timeout_secs: Some(0),
        on_timeout: OnTimeout::Fail,
        on_reject: Default::default(),
        as_identity: None,
        quality_gate: Some(QualityGateConfig {
            source: source.to_string(),
            threshold,
            on_fail_action: on_fail,
        }),
        options: None,
    })
}

struct StructuredOutputExecutor {
    label: String,
    confidence: u32,
}

impl common::ActionExecutor for StructuredOutputExecutor {
    fn name(&self) -> &str {
        &self.label
    }

    fn execute(
        &self,
        _ctx: &dyn runkon_flow::traits::run_context::RunContext,
        _info: &runkon_flow::traits::action_executor::StepInfo,
        _params: &runkon_flow::traits::action_executor::ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        Ok(ActionOutput {
            structured_output: Some(format!(r#"{{"confidence": {}}}"#, self.confidence)),
            ..Default::default()
        })
    }
}

// ---------------------------------------------------------------------------
// Gate options StepRef that cannot be resolved → no waiting row, no event
// ---------------------------------------------------------------------------

#[test]
fn human_gate_with_unresolvable_options_step_ref_writes_no_row() {
    let sink = VecSink::new();
    let engine = FlowEngineBuilder::new()
        .gate_resolver(StubApprovalResolver)
        .action(Box::new(StructuredOutputExecutor {
            label: "prior".to_string(),
            confidence: 90,
        }))
        .event_sink(Box::new(ForwardSink(Arc::clone(&sink))))
        .build()
        .expect("engine build failed");

    // `prior` emits {"confidence": 90}, so `prior.choices` names a missing field.
    let mut gate = gate_node("approval");
    if let WorkflowNode::Gate(g) = &mut gate {
        g.options = Some(GateOptions::StepRef("prior.choices".to_string()));
    }
    let def = make_def("gate-stepref-missing", vec![call_node("prior"), gate]);

    let persistence = make_persistence();
    let mut state = make_state(
        "gate-stepref-missing",
        Arc::clone(&persistence),
        named_executors([Box::new(StructuredOutputExecutor {
            label: "prior".to_string(),
            confidence: 90,
        }) as Box<dyn ActionExecutor>]),
    );
    let run_id = state.workflow_run_id.clone();

    let result = engine
        .run(&def, &mut state)
        .expect("run returns Ok on a body error");
    assert!(
        !result.all_succeeded,
        "unresolvable options StepRef should fail the run"
    );

    let run = persistence
        .get_run(&run_id)
        .expect("get_run failed")
        .expect("run should exist");
    assert_eq!(run.status, WorkflowRunStatus::Failed);

    let steps = persistence.get_steps(&run_id).expect("get_steps failed");
    assert!(
        steps.iter().any(|s| s.step_name == "prior"),
        "run should have reached the gate (prior step recorded)"
    );
    assert!(
        !steps.iter().any(|s| s.step_name == "approval"),
        "no gate step row should be written; got: {:?}",
        steps.iter().map(|s| &s.step_name).collect::<Vec<_>>()
    );

    let events = sink.collected();
    assert!(
        !events
            .iter()
            .any(|e| matches!(e.event, runkon_flow::EngineEvent::GateWaiting { .. })),
        "no GateWaiting event should be emitted"
    );
}

// ---------------------------------------------------------------------------
// Quality gate — confidence above threshold → passes
// ---------------------------------------------------------------------------

#[test]
fn quality_gate_passes_when_confidence_above_threshold() {
    let engine = FlowEngineBuilder::new()
        .action(Box::new(StructuredOutputExecutor {
            label: "prior".to_string(),
            confidence: 90,
        }))
        .build()
        .expect("engine build failed");

    let def = make_def(
        "qg-pass",
        vec![
            common::call_node("prior"),
            quality_gate_node("quality_check", "prior", 80, OnFailAction::Fail),
        ],
    );

    let persistence = make_persistence();
    let mut state = make_state(
        "qg-pass",
        Arc::clone(&persistence),
        named_executors([Box::new(StructuredOutputExecutor {
            label: "prior".to_string(),
            confidence: 90,
        }) as Box<dyn common::ActionExecutor>]),
    );

    let result = engine.run(&def, &mut state).expect("run should succeed");
    assert!(
        result.all_succeeded,
        "quality gate should pass with confidence=90 >= threshold=80"
    );

    let steps = persistence
        .get_steps(&result.workflow_run_id)
        .expect("get_steps failed");
    let gate_step = steps.iter().find(|s| s.step_name == "quality_check");
    assert!(gate_step.is_some(), "quality_check step should be recorded");
    assert_eq!(
        gate_step.unwrap().status,
        WorkflowStepStatus::Completed,
        "gate step should be Completed"
    );
}

// ---------------------------------------------------------------------------
// Quality gate — confidence below threshold with on_fail=Continue → proceeds
// ---------------------------------------------------------------------------

#[test]
fn quality_gate_continues_when_on_fail_continue_and_below_threshold() {
    let engine = FlowEngineBuilder::new()
        .action(Box::new(StructuredOutputExecutor {
            label: "prior".to_string(),
            confidence: 50,
        }))
        .build()
        .expect("engine build failed");

    let def = make_def(
        "qg-continue",
        vec![
            common::call_node("prior"),
            quality_gate_node("quality_check", "prior", 80, OnFailAction::Continue),
        ],
    );

    let persistence = make_persistence();
    let mut state = make_state(
        "qg-continue",
        Arc::clone(&persistence),
        named_executors([Box::new(StructuredOutputExecutor {
            label: "prior".to_string(),
            confidence: 50,
        }) as Box<dyn common::ActionExecutor>]),
    );

    let result = engine
        .run(&def, &mut state)
        .expect("run should succeed with on_fail=continue");
    assert!(
        result.all_succeeded,
        "on_fail=continue should allow workflow to succeed even below threshold"
    );
}

// ---------------------------------------------------------------------------
// Quality gate — confidence below threshold with on_fail=Fail → workflow fails
// ---------------------------------------------------------------------------

#[test]
fn quality_gate_fails_when_confidence_below_threshold_and_on_fail_fail() {
    let engine = FlowEngineBuilder::new()
        .action(Box::new(StructuredOutputExecutor {
            label: "prior".to_string(),
            confidence: 60,
        }))
        .build()
        .expect("engine build failed");

    let def = make_def(
        "qg-fail",
        vec![
            common::call_node("prior"),
            quality_gate_node("quality_check", "prior", 80, OnFailAction::Fail),
        ],
    );

    let persistence = make_persistence();
    let run_id;
    {
        let mut state = make_state(
            "qg-fail",
            Arc::clone(&persistence),
            named_executors([Box::new(StructuredOutputExecutor {
                label: "prior".to_string(),
                confidence: 60,
            }) as Box<dyn common::ActionExecutor>]),
        );
        run_id = state.workflow_run_id.clone();
        let _ = engine.run(&def, &mut state);
    }

    let steps = persistence.get_steps(&run_id).expect("get_steps failed");
    let gate_step = steps.iter().find(|s| s.step_name == "quality_check");
    assert!(gate_step.is_some(), "quality_check step should be recorded");
    assert_eq!(
        gate_step.unwrap().status,
        WorkflowStepStatus::Failed,
        "gate step should be Failed when confidence < threshold with on_fail=fail"
    );
}

// ---------------------------------------------------------------------------
// Quality gate — source step not found → workflow fails
// ---------------------------------------------------------------------------

#[test]
fn quality_gate_fails_when_source_step_missing() {
    let engine = FlowEngineBuilder::new()
        .build()
        .expect("engine build failed");

    let def = make_def(
        "qg-missing-source",
        vec![quality_gate_node(
            "quality_check",
            "nonexistent_step",
            80,
            OnFailAction::Fail,
        )],
    );

    let persistence = make_persistence();
    let run_id;
    {
        let mut state = make_state(
            "qg-missing-source",
            Arc::clone(&persistence),
            HashMap::new(),
        );
        run_id = state.workflow_run_id.clone();
        let _ = engine.run(&def, &mut state);
    }

    let steps = persistence.get_steps(&run_id).expect("get_steps failed");
    let gate_step = steps.iter().find(|s| s.step_name == "quality_check");
    assert!(gate_step.is_some(), "quality_check step should be recorded");
    assert_eq!(
        gate_step.unwrap().status,
        WorkflowStepStatus::Failed,
        "gate step should fail when source step is missing"
    );
}

// ---------------------------------------------------------------------------
// Quality gate — step has no structured_output → defaults to confidence=0
// ---------------------------------------------------------------------------

#[test]
fn quality_gate_fails_when_source_step_has_no_structured_output() {
    let engine = FlowEngineBuilder::new()
        .action(Box::new(common::MockExecutor::new("prior")))
        .build()
        .expect("engine build failed");

    let def = make_def(
        "qg-no-output",
        vec![
            common::call_node("prior"),
            quality_gate_node("quality_check", "prior", 1, OnFailAction::Fail),
        ],
    );

    let persistence = make_persistence();
    let run_id;
    {
        let mut state = make_state(
            "qg-no-output",
            Arc::clone(&persistence),
            named_executors([
                Box::new(common::MockExecutor::new("prior")) as Box<dyn common::ActionExecutor>
            ]),
        );
        run_id = state.workflow_run_id.clone();
        let _ = engine.run(&def, &mut state);
    }

    let steps = persistence.get_steps(&run_id).expect("get_steps failed");
    let gate_step = steps.iter().find(|s| s.step_name == "quality_check");
    assert!(gate_step.is_some(), "quality_check step should be recorded");
    assert_eq!(
        gate_step.unwrap().status,
        WorkflowStepStatus::Failed,
        "gate should fail when source step has no structured_output (confidence defaults to 0)"
    );
}

// ---------------------------------------------------------------------------
// Resolver-driven gates (#132)
// ---------------------------------------------------------------------------

type Scripted = Result<GatePoll, ()>;

/// `pr_checks` resolver replaying a scripted list of poll results; once the list is
/// exhausted it keeps returning `Pending`.
struct ScriptedResolver {
    script: Mutex<Vec<Scripted>>,
    polls: Arc<AtomicUsize>,
    interval: Option<Duration>,
}

impl ScriptedResolver {
    fn new(script: Vec<Scripted>) -> (Self, Arc<AtomicUsize>) {
        let polls = Arc::new(AtomicUsize::new(0));
        (
            Self {
                script: Mutex::new(script.into_iter().rev().collect()),
                polls: Arc::clone(&polls),
                interval: None,
            },
            polls,
        )
    }
}

impl GateResolver for ScriptedResolver {
    fn gate_kind(&self) -> runkon_flow::dsl::GateKind {
        runkon_flow::dsl::GateKind::parse("pr_checks")
    }
    fn poll(
        &self,
        _run_id: &str,
        _params: &GateParams,
        _ctx: &dyn RunContext,
    ) -> Result<GatePoll, EngineError> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        match self.script.lock().unwrap().pop() {
            Some(Ok(p)) => Ok(p),
            Some(Err(())) => Err(EngineError::Workflow("gh failed".to_string())),
            None => Ok(GatePoll::Pending),
        }
    }
    fn poll_interval(&self) -> Option<Duration> {
        self.interval
    }
}

fn pr_checks_gate() -> WorkflowNode {
    WorkflowNode::Gate(GateNode {
        name: "checks".to_string(),
        gate_type: runkon_flow::dsl::GateKind::parse("pr_checks"),
        prompt: None,
        min_approvals: 1,
        approval_mode: ApprovalMode::default(),
        timeout_secs: Some(30),
        on_timeout: OnTimeout::Fail,
        on_reject: Default::default(),
        as_identity: None,
        quality_gate: None,
        options: None,
    })
}

type PrChecksRun = (
    Result<runkon_flow::types::WorkflowResult, EngineError>,
    Arc<runkon_flow::persistence_memory::InMemoryWorkflowPersistence>,
    String,
);

/// Approves the run's waiting gate as `actor` from another thread, once the step
/// is `Waiting` and the resolver has been polled at least once, then after `delay`.
/// The gate loop reads a recorded manual decision before it polls the resolver, so
/// approving before the first poll could release the gate with no poll at all.
fn spawn_approver_when_waiting(
    persistence: &Arc<runkon_flow::persistence_memory::InMemoryWorkflowPersistence>,
    run_id: &str,
    actor: &'static str,
    delay: Duration,
    polls: Arc<AtomicUsize>,
) -> std::thread::JoinHandle<()> {
    let p = Arc::clone(persistence);
    let rid = run_id.to_string();
    std::thread::spawn(move || {
        for _ in 0..5000 {
            let steps = p.get_steps(&rid).unwrap_or_default();
            let waiting = steps
                .iter()
                .find(|s| s.status == WorkflowStepStatus::Waiting);
            if let Some(g) = waiting.filter(|_| polls.load(Ordering::SeqCst) >= 1) {
                std::thread::sleep(delay);
                // The resolver may have decided first: then the step is no longer
                // waiting and the answer is NotWaiting, which the tests check through
                // the row's gate_approved_by.
                let _answer = p
                    .approve_gate(&rid, &g.id, actor, None, None, chrono::Utc::now())
                    .unwrap();
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        panic!("gate never reached Waiting with the resolver polled");
    })
}

/// Run a one-gate `pr_checks` workflow; `approver` optionally approves it by hand,
/// as `(actor, delay, polls)`: after the resolver's `polls` counter reaches 1, then
/// after `delay`.
fn run_pr_checks_with(
    resolver: ScriptedResolver,
    approver: Option<(&'static str, Duration, Arc<AtomicUsize>)>,
) -> PrChecksRun {
    let engine = FlowEngineBuilder::new()
        .gate_resolver(resolver)
        .build()
        .expect("engine build failed");
    let def = make_def("pr-checks", vec![pr_checks_gate()]);
    let persistence = make_persistence();
    let mut state = make_state("pr-checks", Arc::clone(&persistence), HashMap::new());
    state.exec_config = WorkflowExecConfig {
        poll_interval: Duration::from_millis(1),
        ..WorkflowExecConfig::default()
    };
    let run_id = state.workflow_run_id.clone();
    let handle = approver.map(|(actor, delay, polls)| {
        spawn_approver_when_waiting(&persistence, &run_id, actor, delay, polls)
    });
    let result = engine.run(&def, &mut state);
    if let Some(h) = handle {
        h.join().unwrap();
    }
    (result, persistence, run_id)
}

fn run_pr_checks(resolver: ScriptedResolver) -> PrChecksRun {
    run_pr_checks_with(resolver, None)
}

#[test]
fn resolver_approval_releases_gate_without_manual_approval() {
    let (resolver, polls) = ScriptedResolver::new(vec![
        Ok(GatePoll::Pending),
        Ok(GatePoll::Pending),
        Ok(GatePoll::Pending),
        Ok(GatePoll::Approved(Some("checks green".to_string()))),
    ]);
    let (result, persistence, run_id) = run_pr_checks(resolver);
    assert!(result.expect("run should succeed").all_succeeded);
    assert_eq!(polls.load(Ordering::SeqCst), 4);
    let steps = persistence.get_steps(&run_id).unwrap();
    let gate = steps.iter().find(|s| s.step_name == "checks").unwrap();
    assert_eq!(gate.status, WorkflowStepStatus::Completed);
    assert_eq!(
        gate.gate_approved_by.as_deref(),
        Some("gate_resolver:pr_checks")
    );
    assert_eq!(gate.gate_feedback.as_deref(), Some("checks green"));
}

#[test]
fn resolver_rejection_fails_gate() {
    let (resolver, _polls) =
        ScriptedResolver::new(vec![Ok(GatePoll::Rejected("checks failed".to_string()))]);
    let (result, persistence, run_id) = run_pr_checks(resolver);
    let failed = match result {
        Ok(r) => !r.all_succeeded,
        Err(_) => true,
    };
    assert!(failed, "rejected gate must fail the run");
    let steps = persistence.get_steps(&run_id).unwrap();
    let gate = steps.iter().find(|s| s.step_name == "checks").unwrap();
    assert_eq!(gate.status, WorkflowStepStatus::Failed);
    assert_eq!(
        gate.gate_approved_by.as_deref(),
        Some("gate_resolver:pr_checks")
    );
    assert_eq!(gate.gate_feedback.as_deref(), Some("checks failed"));
}

#[test]
fn resolver_error_keeps_waiting() {
    let (resolver, polls) = ScriptedResolver::new(vec![Err(()), Ok(GatePoll::Approved(None))]);
    let (result, _persistence, _run_id) = run_pr_checks(resolver);
    assert!(result.expect("run should succeed").all_succeeded);
    assert_eq!(polls.load(Ordering::SeqCst), 2);
}

#[test]
fn manual_approval_releases_gate_while_resolver_pending() {
    let (resolver, polls) = ScriptedResolver::new(vec![]);
    let (result, persistence, run_id) = run_pr_checks_with(
        resolver,
        Some(("alice", Duration::ZERO, Arc::clone(&polls))),
    );
    assert!(result.expect("run should succeed").all_succeeded);
    assert!(polls.load(Ordering::SeqCst) >= 1);
    let steps = persistence.get_steps(&run_id).unwrap();
    let gate = steps.iter().find(|s| s.step_name == "checks").unwrap();
    assert_eq!(gate.gate_approved_by.as_deref(), Some("alice"));
}

#[test]
fn resolver_poll_interval_throttles_polls() {
    let (mut resolver, polls) = ScriptedResolver::new(vec![]);
    resolver.interval = Some(Duration::from_secs(3600));
    let (result, _persistence, _run_id) = run_pr_checks_with(
        resolver,
        Some(("bob", Duration::from_millis(50), Arc::clone(&polls))),
    );
    assert!(result.expect("run should succeed").all_succeeded);
    assert_eq!(polls.load(Ordering::SeqCst), 1);
}

// Resume, `run_workflow` and `run_child` each build or reuse an `ExecutionState` outside
// `FlowEngine::run`; all of them must hand the engine's resolvers to the gate executor.

fn assert_gate_released_by_resolver(
    persistence: &runkon_flow::persistence_memory::InMemoryWorkflowPersistence,
    run_id: &str,
) {
    let steps = persistence.get_steps(run_id).unwrap();
    let gate = steps.iter().find(|s| s.step_name == "checks").unwrap();
    assert_eq!(gate.status, WorkflowStepStatus::Completed);
    assert_eq!(
        gate.gate_approved_by.as_deref(),
        Some("gate_resolver:pr_checks")
    );
}

fn approving_engine() -> (runkon_flow::FlowEngine, Arc<AtomicUsize>) {
    let (resolver, polls) =
        ScriptedResolver::new(vec![Ok(GatePoll::Pending), Ok(GatePoll::Approved(None))]);
    let engine = FlowEngineBuilder::new()
        .gate_resolver(resolver)
        .build()
        .expect("engine build failed");
    (engine, polls)
}

fn fast_poll_config() -> WorkflowExecConfig {
    WorkflowExecConfig {
        poll_interval: Duration::from_millis(1),
        ..WorkflowExecConfig::default()
    }
}

fn new_run(persistence: &runkon_flow::persistence_memory::InMemoryWorkflowPersistence) -> String {
    use runkon_flow::traits::persistence::NewRun;
    persistence
        .create_run(
            NewRun {
                workflow_name: "pr-checks".to_string(),
                parent_run_id: String::new(),
                dry_run: false,
                trigger: "test".to_string(),
                definition_snapshot: None,
                parent_workflow_run_id: None,
            },
            chrono::Utc::now(),
        )
        .expect("create_run failed")
        .id
}

#[test]
fn resumed_run_polls_resolver() {
    let (engine, polls) = approving_engine();
    let def = make_def("pr-checks", vec![pr_checks_gate()]);
    let persistence = make_persistence();
    let mut state = make_state("pr-checks", Arc::clone(&persistence), HashMap::new());
    state.exec_config = fast_poll_config();
    let run_id = state.workflow_run_id.clone();
    let result = engine
        .resume(&def, &mut state)
        .expect("resume should succeed");
    assert!(result.all_succeeded);
    assert_eq!(polls.load(Ordering::SeqCst), 2);
    assert_gate_released_by_resolver(&persistence, &run_id);
}

#[test]
fn run_workflow_polls_resolver() {
    use runkon_flow::traits::run_context::NoopRunContext;
    use runkon_flow::traits::script_env_provider::NoOpScriptEnvProvider;
    use runkon_flow::{ItemProviderRegistry, RunInput};
    let (engine, polls) = approving_engine();
    let def = make_def("pr-checks", vec![pr_checks_gate()]);
    let persistence = make_persistence();
    let run_id = new_run(&persistence);
    let mut input = RunInput::new(
        Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>,
        run_id.clone(),
        "pr-checks".to_string(),
        Arc::new(
            runkon_flow::traits::action_executor::ActionRegistry::from_executors(
                HashMap::new(),
                None,
            ),
        ),
        Arc::new(ItemProviderRegistry::new()),
        Arc::new(NoOpScriptEnvProvider),
        Arc::new(NoopRunContext::default()),
        runkon_flow::cancellation::CancellationToken::new(),
    );
    input.exec_config = fast_poll_config();
    let result = engine
        .run_workflow(&def, input)
        .expect("run should succeed");
    assert!(result.all_succeeded);
    assert_eq!(polls.load(Ordering::SeqCst), 2);
    assert_gate_released_by_resolver(&persistence, &run_id);
}

#[test]
fn run_child_polls_resolver() {
    use runkon_flow::engine::ChildWorkflowContext;
    use runkon_flow::traits::run_context::NoopRunContext;
    use runkon_flow::traits::script_env_provider::NoOpScriptEnvProvider;
    use runkon_flow::{ChildRunInput, ItemProviderRegistry};
    let (engine, polls) = approving_engine();
    let def = make_def("pr-checks", vec![pr_checks_gate()]);
    let persistence = make_persistence();
    let run_id = new_run(&persistence);
    let input = ChildRunInput::new(
        run_id.clone(),
        Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>,
        Arc::new(
            runkon_flow::traits::action_executor::ActionRegistry::from_executors(
                HashMap::new(),
                None,
            ),
        ),
        Arc::new(ItemProviderRegistry::new()),
        Arc::new(NoOpScriptEnvProvider),
        1,
        runkon_flow::cancellation::CancellationToken::new(),
    );
    let parent_ctx = ChildWorkflowContext::new(
        Arc::new(NoopRunContext::default()),
        vec![],
        "parent-run".to_string(),
        None,
        fast_poll_config(),
        HashMap::new(),
        Arc::from(vec![]),
    );
    let result = engine
        .run_child(&def, input, &parent_ctx)
        .expect("child run should succeed");
    assert!(result.all_succeeded);
    assert_eq!(polls.load(Ordering::SeqCst), 2);
    assert_gate_released_by_resolver(&persistence, &run_id);
}

// ---------------------------------------------------------------------------
// Script env: a declared input with a default that the host failed to apply
// ---------------------------------------------------------------------------

fn env_script_def() -> runkon_flow::dsl::WorkflowDef {
    use runkon_flow::dsl::{InputDecl, InputType, ScriptNode};
    let mut def = make_def(
        "env-check",
        vec![WorkflowNode::Script(ScriptNode {
            name: "check-ready".to_string(),
            run: "true".to_string(),
            env: HashMap::from([("AUTO_REREVIEW".to_string(), "{{auto_rereview}}".to_string())]),
            timeout: None,
            retries: 0,
            on_fail: None,
            as_identity: None,
            resource: None,
        })],
    );
    def.inputs = vec![InputDecl {
        name: "auto_rereview".to_string(),
        required: false,
        default: Some("true".to_string()),
        description: None,
        input_type: InputType::String,
    }];
    def
}

#[test]
fn script_env_unapplied_default_fails_run_start() {
    let engine = FlowEngineBuilder::new()
        .build()
        .expect("engine build failed");
    let def = env_script_def();
    let persistence = make_persistence();
    let mut state = make_state("env-check", Arc::clone(&persistence), HashMap::new());

    let err = engine.run(&def, &mut state).expect_err("run must fail");
    let EngineError::Workflow(msg) = err else {
        panic!("expected EngineError::Workflow, got {err:?}");
    };
    assert!(
        msg.contains(
            "unresolved variable {{auto_rereview}} in env AUTO_REREVIEW of step check-ready"
        ),
        "{msg}"
    );

    state.exec_config.dry_run = true;
    assert!(
        engine.run(&def, &mut state).is_err(),
        "dry run must fail too"
    );
}

#[test]
fn script_env_supplied_input_runs() {
    let engine = FlowEngineBuilder::new()
        .build()
        .expect("engine build failed");
    let def = env_script_def();
    let persistence = make_persistence();
    let mut state = make_state("env-check", Arc::clone(&persistence), HashMap::new());
    state
        .inputs
        .insert("auto_rereview".to_string(), "true".to_string());
    let result = engine.run(&def, &mut state).expect("run should succeed");
    assert!(result.all_succeeded);
}

// ---------------------------------------------------------------------------
// on_reject = continue (runkon#239)
// ---------------------------------------------------------------------------

/// `human_review` resolver that decides once, then stays `Pending`.
struct DecidingReviewResolver(Mutex<Option<GatePoll>>);

impl DecidingReviewResolver {
    fn new(decision: GatePoll) -> Self {
        Self(Mutex::new(Some(decision)))
    }
}

impl GateResolver for DecidingReviewResolver {
    fn gate_kind(&self) -> runkon_flow::dsl::GateKind {
        runkon_flow::dsl::GateKind::parse("human_review")
    }
    fn poll(
        &self,
        _run_id: &str,
        _params: &GateParams,
        _ctx: &dyn RunContext,
    ) -> Result<GatePoll, EngineError> {
        Ok(self.0.lock().unwrap().take().unwrap_or(GatePoll::Pending))
    }
}

const ON_REJECT_CONTINUE_WF: &str = r#"
workflow review-loop {
  meta {
    description = "on_reject = continue"
    trigger     = "manual"
  }
  gate human_review {
    prompt     = "Accept the PR?"
    timeout    = "1h"
    on_reject  = continue
  }
  if human_review.rejected {
    call fix
  }
  call after
}
"#;

fn on_reject_engine(
    decision: GatePoll,
    executors: &[&str],
) -> (
    runkon_flow::FlowEngine,
    HashMap<String, Box<dyn ActionExecutor>>,
) {
    let mut builder = FlowEngineBuilder::new().gate_resolver(DecidingReviewResolver::new(decision));
    for name in executors {
        builder = builder.action(Box::new(MockExecutor::new(name)));
    }
    let engine = builder.build().expect("engine build failed");
    let named = named_executors(
        executors
            .iter()
            .map(|n| Box::new(MockExecutor::new(n)) as Box<dyn ActionExecutor>),
    );
    (engine, named)
}

fn step<'a>(
    steps: &'a [runkon_flow::types::WorkflowRunStep],
    name: &str,
) -> Option<&'a runkon_flow::types::WorkflowRunStep> {
    steps.iter().find(|s| s.step_name == name)
}

#[test]
fn on_reject_continue_rejection_completes_gate_and_continues() {
    let def = runkon_flow::dsl::parse_workflow_str(ON_REJECT_CONTINUE_WF, "test.wf")
        .expect("DSL should parse");
    let (engine, named) = on_reject_engine(
        GatePoll::Rejected("tighten the error message".to_string()),
        &["fix", "after"],
    );
    engine.validate(&def).expect("workflow should be valid");
    let persistence = make_persistence();
    let mut state = make_state("review-loop", Arc::clone(&persistence), named);
    state.exec_config = fast_poll_config();
    let result = engine.run(&def, &mut state).expect("run should succeed");

    assert!(
        result.all_succeeded,
        "a continued rejection must not fail the run"
    );
    let steps = persistence.get_steps(&result.workflow_run_id).unwrap();
    let gate = step(&steps, "human_review").expect("gate row");
    assert_eq!(gate.status, WorkflowStepStatus::Completed);
    assert_eq!(gate.markers_out.as_deref(), Some(r#"["rejected"]"#));
    assert_eq!(
        gate.gate_approved_at, None,
        "a rejection is not an approval"
    );
    assert_eq!(
        gate.gate_approved_by.as_deref(),
        Some("gate_resolver:human_review")
    );
    assert_eq!(
        gate.gate_feedback.as_deref(),
        Some("tighten the error message")
    );
    assert_eq!(
        step(&steps, "fix").map(|s| &s.status),
        Some(&WorkflowStepStatus::Completed),
        "`if human_review.rejected` must hold"
    );
    assert_eq!(
        step(&steps, "after").map(|s| &s.status),
        Some(&WorkflowStepStatus::Completed)
    );
    assert_eq!(
        state.last_gate_feedback.as_deref(),
        Some("tighten the error message"),
        "the feedback must be readable like an approval's"
    );
    assert_eq!(
        state
            .gate_feedback_by_gate
            .get("human_review")
            .cloned()
            .flatten()
            .as_deref(),
        Some("tighten the error message")
    );
}

#[test]
fn on_reject_continue_approval_skips_the_rejected_branch() {
    let def = runkon_flow::dsl::parse_workflow_str(ON_REJECT_CONTINUE_WF, "test.wf")
        .expect("DSL should parse");
    let (engine, named) = on_reject_engine(GatePoll::Approved(None), &["fix", "after"]);
    let persistence = make_persistence();
    let mut state = make_state("review-loop", Arc::clone(&persistence), named);
    state.exec_config = fast_poll_config();
    let result = engine.run(&def, &mut state).expect("run should succeed");

    assert!(result.all_succeeded);
    let steps = persistence.get_steps(&result.workflow_run_id).unwrap();
    assert!(
        step(&steps, "fix").is_none(),
        "approved gate must not set `rejected`"
    );
    assert_eq!(
        step(&steps, "after").map(|s| &s.status),
        Some(&WorkflowStepStatus::Completed)
    );
}

#[test]
fn on_reject_fail_rejection_still_fails_the_run() {
    let src = ON_REJECT_CONTINUE_WF
        .replace("on_reject  = continue", "")
        .replace("  if human_review.rejected {\n    call fix\n  }\n", "");
    let def = runkon_flow::dsl::parse_workflow_str(&src, "test.wf").expect("DSL should parse");
    let (engine, named) = on_reject_engine(GatePoll::Rejected("no".to_string()), &["fix", "after"]);
    let persistence = make_persistence();
    let mut state = make_state("review-loop", Arc::clone(&persistence), named);
    state.exec_config = fast_poll_config();
    let run_id = state.workflow_run_id.clone();
    let failed = match engine.run(&def, &mut state) {
        Ok(r) => !r.all_succeeded,
        Err(_) => true,
    };
    assert!(
        failed,
        "a rejection without on_reject = continue must fail the run"
    );
    let steps = persistence.get_steps(&run_id).unwrap();
    assert_eq!(
        step(&steps, "human_review").map(|s| &s.status),
        Some(&WorkflowStepStatus::Failed)
    );
    assert!(step(&steps, "after").is_none());
}

#[test]
fn on_reject_continue_rejection_survives_resume() {
    // `flaky` fails on the first run, inside the rejected branch. On resume the gate must
    // not wait again, and its restored marker must take the branch again so `flaky` reruns.
    let src = ON_REJECT_CONTINUE_WF.replace("    call fix\n", "    call fix\n    call flaky\n");
    let def = runkon_flow::dsl::parse_workflow_str(&src, "test.wf").expect("DSL should parse");

    let persistence = make_persistence();
    let mut first = FlowEngineBuilder::new()
        .gate_resolver(DecidingReviewResolver::new(GatePoll::Rejected(
            "redo it".to_string(),
        )))
        .action(Box::new(MockExecutor::new("fix")))
        .action(Box::new(MockExecutor::new("after")));
    first = first.action(Box::new(NamedFailing("flaky")));
    let first = first.build().expect("engine build failed");
    let mut state = make_state(
        "review-loop",
        Arc::clone(&persistence),
        named_executors([
            Box::new(MockExecutor::new("fix")) as Box<dyn ActionExecutor>,
            Box::new(NamedFailing("flaky")) as Box<dyn ActionExecutor>,
            Box::new(MockExecutor::new("after")) as Box<dyn ActionExecutor>,
        ]),
    );
    state.exec_config = fast_poll_config();
    let run_id = state.workflow_run_id.clone();
    let first_ok = matches!(first.run(&def, &mut state), Ok(r) if r.all_succeeded);
    assert!(!first_ok, "the first run must fail at `flaky`");

    // The resumed engine's resolver would approve: if the gate waited again, the
    // rejected branch would be skipped and `flaky` would never complete.
    let (second, named) = on_reject_engine(GatePoll::Approved(None), &["fix", "flaky", "after"]);
    // As a host does before resuming a run whose engine has stopped.
    persistence.clear_lease_owner(&run_id, 60);
    let mut resumed = make_state("review-loop", Arc::clone(&persistence), named);
    resumed.workflow_run_id = run_id.clone();
    resumed.exec_config = fast_poll_config();
    let result = second
        .resume(&def, &mut resumed)
        .expect("resume should succeed");
    assert!(result.all_succeeded);

    let steps = persistence.get_steps(&run_id).unwrap();
    let gates: Vec<_> = steps
        .iter()
        .filter(|s| s.step_name == "human_review")
        .collect();
    assert_eq!(gates.len(), 1, "resume must not insert a second gate row");
    assert!(
        steps
            .iter()
            .any(|s| s.step_name == "flaky" && s.status == WorkflowStepStatus::Completed),
        "the restored `rejected` marker must take the branch again"
    );
}

/// An executor with a chosen name that always fails.
struct NamedFailing(&'static str);

impl ActionExecutor for NamedFailing {
    fn name(&self) -> &str {
        self.0
    }
    fn execute(
        &self,
        _ctx: &dyn RunContext,
        _info: &runkon_flow::traits::action_executor::StepInfo,
        _params: &runkon_flow::traits::action_executor::ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        Err(EngineError::Workflow("flaky failure".to_string()))
    }
}
