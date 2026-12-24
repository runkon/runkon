//! End-to-end runs against the canonical SQLite schema with CHECK constraints
//! enforced (#169): every role the executors write must pass the role CHECK.

mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use runkon_flow::dsl::{
    AgentRef, ApprovalMode, GateNode, OnTimeout, ParallelNode, ScriptNode, WorkflowNode,
};
use runkon_flow::status::WorkflowStepStatus;
use runkon_flow::traits::action_executor::ActionRegistry;
use runkon_flow::traits::gate_resolver::{GateParams, GatePoll, GateResolver};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::NewRun;
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::types::WorkflowExecConfig;
use runkon_flow::{FlowEngineBuilder, SqliteWorkflowPersistence};

use common::{call_node, make_def, named_executors, MockExecutor};

struct ApprovingResolver;

impl GateResolver for ApprovingResolver {
    fn gate_kind(&self) -> runkon_flow::dsl::GateKind {
        runkon_flow::dsl::GateKind::parse("human_approval")
    }
    fn poll(
        &self,
        _run_id: &str,
        _params: &GateParams,
        _ctx: &dyn RunContext,
    ) -> Result<GatePoll, runkon_flow::engine_error::EngineError> {
        Ok(GatePoll::Approved(None))
    }
}

fn approval_gate() -> WorkflowNode {
    WorkflowNode::Gate(GateNode {
        name: "approval".to_string(),
        gate_type: runkon_flow::dsl::GateKind::parse("human_approval"),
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

fn script_node() -> WorkflowNode {
    WorkflowNode::Script(ScriptNode {
        name: "say".to_string(),
        run: "echo ok".to_string(),
        env: HashMap::new(),
        timeout: None,
        retries: 0,
        on_fail: None,
        as_identity: None,
        resource: None,
    })
}

fn parallel_node(calls: &[&str]) -> WorkflowNode {
    WorkflowNode::Parallel(ParallelNode {
        fail_fast: true,
        min_success: None,
        calls: calls
            .iter()
            .map(|c| AgentRef::Name((*c).to_string()))
            .collect(),
        output: None,
        call_outputs: HashMap::new(),
        with: vec![],
        call_with: HashMap::new(),
        call_if: HashMap::new(),
        call_retries: HashMap::new(),
        call_require_output: Default::default(),
        resource: None,
    })
}

/// Canonical schema on an in-memory connection with foreign keys on and CHECK
/// constraints enforced, opened as a host does: `open_checked`, then `migrate`.
fn sqlite_persistence() -> Arc<SqliteWorkflowPersistence> {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
    let ignoring: i64 = conn
        .query_row("PRAGMA ignore_check_constraints", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ignoring, 0, "CHECK constraints must be enforced");
    let conn = Arc::new(Mutex::new(conn));
    let p = SqliteWorkflowPersistence::open_checked(Arc::clone(&conn)).unwrap();
    p.migrate().unwrap();
    runkon_test_support::sql::record_shared(&conn);
    Arc::new(p)
}

/// A run record in `persistence` and an engine state for it, with mock executors for
/// alpha, beta and gamma, and a fast gate poll.
fn sqlite_run_state(
    persistence: &Arc<SqliteWorkflowPersistence>,
    wf_name: &str,
    dry_run: bool,
) -> runkon_flow::engine::ExecutionState {
    let run = persistence
        .create_run(
            NewRun {
                workflow_name: wf_name.to_string(),
                parent_run_id: String::new(),
                dry_run,
                trigger: "test".to_string(),
                definition_snapshot: None,
                parent_workflow_run_id: None,
            },
            chrono::Utc::now(),
        )
        .unwrap();
    let mut state = runkon_flow::test_helpers::make_test_execution_state(
        Arc::clone(persistence) as Arc<dyn WorkflowPersistence>,
        run.id,
    );
    state.action_registry = Arc::new(ActionRegistry::from_executors(
        named_executors(
            ["alpha", "beta", "gamma"]
                .map(|n| Box::new(MockExecutor::new(n)) as Box<dyn common::ActionExecutor>),
        ),
        None,
    ));
    state.workflow_name = wf_name.to_string();
    state.exec_config = WorkflowExecConfig {
        dry_run,
        poll_interval: std::time::Duration::from_millis(1),
        ..WorkflowExecConfig::default()
    };
    state
}

fn run_workflow(
    wf_name: &str,
    body: Vec<WorkflowNode>,
    dry_run: bool,
) -> (
    runkon_flow::types::WorkflowResult,
    Vec<runkon_flow::types::WorkflowRunStep>,
) {
    let persistence = sqlite_persistence();
    let mut state = sqlite_run_state(&persistence, wf_name, dry_run);

    let engine = FlowEngineBuilder::new()
        .gate_resolver(ApprovingResolver)
        .build()
        .expect("engine build failed");
    let def = make_def(wf_name, body);
    let result = engine.run(&def, &mut state).expect("run should succeed");
    let steps = persistence.get_steps(&result.workflow_run_id).unwrap();
    (result, steps)
}

#[test]
fn call_script_parallel_gate_run_against_canonical_sqlite() {
    let (result, steps) = run_workflow(
        "canonical-roles",
        vec![
            call_node("alpha"),
            script_node(),
            parallel_node(&["beta", "gamma"]),
            approval_gate(),
        ],
        false,
    );
    assert!(result.all_succeeded);
    assert!(
        steps
            .iter()
            .all(|s| s.status == WorkflowStepStatus::Completed),
        "all steps should complete: {steps:?}"
    );
    let mut roles: Vec<&str> = steps.iter().map(|s| s.role.as_str()).collect();
    roles.sort_unstable();
    assert_eq!(roles, ["actor", "actor", "actor", "gate", "script"]);
}

#[test]
fn dry_run_gate_records_reviewer_role_against_canonical_sqlite() {
    let (result, steps) = run_workflow("canonical-dry-gate", vec![approval_gate()], true);
    assert!(result.all_succeeded);
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].role, "reviewer");
}

// ---------------------------------------------------------------------------
// on_reject = continue on SQLite (#247)
// ---------------------------------------------------------------------------

/// A gate with `on_reject = continue`, a branch on its rejection, then a step after.
const REJECT_CONTINUES_WF: &str = r#"
workflow reject-continues {
  meta {
    description = "on_reject = continue on SQLite"
    trigger     = "manual"
  }
  gate human_review {
    prompt     = "Accept?"
    timeout    = "1h"
    on_timeout = fail
    on_reject  = continue
  }
  if human_review.rejected {
    call alpha
  }
  call beta
}
"#;

/// Resolves `human_review` gates: rejects with the given feedback, or stays pending.
struct FixedReviewResolver(Option<String>);

impl GateResolver for FixedReviewResolver {
    fn gate_kind(&self) -> runkon_flow::dsl::GateKind {
        runkon_flow::dsl::GateKind::parse("human_review")
    }
    fn poll(
        &self,
        _run_id: &str,
        _params: &GateParams,
        _ctx: &dyn RunContext,
    ) -> Result<GatePoll, runkon_flow::engine_error::EngineError> {
        Ok(match &self.0 {
            Some(feedback) => GatePoll::Rejected(feedback.clone()),
            None => GatePoll::Pending,
        })
    }
}

fn assert_rejected_and_continued(
    persistence: &SqliteWorkflowPersistence,
    run_id: &str,
    feedback: &str,
) {
    let steps = persistence.get_steps(run_id).unwrap();
    let gate = steps
        .iter()
        .find(|s| s.step_name == "human_review")
        .expect("gate row");
    assert_eq!(
        gate.status,
        WorkflowStepStatus::Completed,
        "a continued rejection completes the gate row"
    );
    assert_eq!(gate.markers_out.as_deref(), Some(r#"["rejected"]"#));
    assert_eq!(gate.gate_feedback.as_deref(), Some(feedback));
    assert!(
        gate.gate_approved_at.is_none(),
        "a rejection is not an approval"
    );
    for name in ["alpha", "beta"] {
        let s = steps
            .iter()
            .find(|s| s.step_name == name)
            .unwrap_or_else(|| panic!("{name} should have run"));
        assert_eq!(s.status, WorkflowStepStatus::Completed, "{name}");
    }
    let run = persistence.get_run(run_id).unwrap().unwrap();
    assert_eq!(
        run.status,
        runkon_flow::status::WorkflowRunStatus::Completed
    );
}

#[test]
fn resolver_rejection_with_on_reject_continue_completes_the_gate_on_sqlite() {
    let def = runkon_flow::dsl::parse_workflow_str(REJECT_CONTINUES_WF, "test.wf").unwrap();
    let persistence = sqlite_persistence();
    let mut state = sqlite_run_state(&persistence, "reject-continues", false);
    let run_id = state.workflow_run_id.clone();
    let engine = FlowEngineBuilder::new()
        .gate_resolver(FixedReviewResolver(Some("another round".to_string())))
        .build()
        .expect("engine build failed");
    let result = engine.run(&def, &mut state).expect("run should succeed");
    assert!(result.all_succeeded);
    assert_rejected_and_continued(&persistence, &run_id, "another round");
}

#[test]
fn manual_rejection_with_on_reject_continue_completes_the_gate_on_sqlite() {
    // What a host does: the gate waits, and a person rejects it through reject_gate.

    let def = runkon_flow::dsl::parse_workflow_str(REJECT_CONTINUES_WF, "test.wf").unwrap();
    let persistence = sqlite_persistence();
    let mut state = sqlite_run_state(&persistence, "reject-continues", false);
    let run_id = state.workflow_run_id.clone();
    let handle = std::thread::spawn(move || {
        let engine = FlowEngineBuilder::new()
            .gate_resolver(FixedReviewResolver(None))
            .build()
            .expect("engine build failed");
        engine.run(&def, &mut state)
    });

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let gate_id = loop {
        let steps = persistence.get_steps(&run_id).unwrap_or_default();
        if let Some(g) = steps
            .iter()
            .find(|s| s.step_name == "human_review" && s.status == WorkflowStepStatus::Waiting)
        {
            break g.id.clone();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "gate never reached Waiting"
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
    };
    assert_eq!(
        persistence
            .reject_gate(
                &run_id,
                &gate_id,
                "alice",
                Some("fix the DRY finding"),
                chrono::Utc::now()
            )
            .unwrap(),
        runkon_flow::traits::GateAnswer::Recorded
    );

    let result = handle
        .join()
        .unwrap()
        .expect("a continued rejection must not fail the run");
    assert!(result.all_succeeded);
    assert_rejected_and_continued(&persistence, &run_id, "fix the DRY finding");
}

// ---------------------------------------------------------------------------
// Stop outcome on SQLite (#256)
// ---------------------------------------------------------------------------

#[test]
fn script_stop_ends_the_run_stopped_on_sqlite() {
    let stopper = WorkflowNode::Script(ScriptNode {
        name: "check".to_string(),
        run: "echo 'FLOW_STOP: PR not ready' >&2; exit 1".to_string(),
        env: HashMap::new(),
        timeout: None,
        retries: 0,
        on_fail: None,
        as_identity: None,
        resource: None,
    });
    let persistence = sqlite_persistence();
    let mut state = sqlite_run_state(&persistence, "canonical-stop", false);
    let engine = FlowEngineBuilder::new()
        .gate_resolver(ApprovingResolver)
        .build()
        .expect("engine build failed");
    let def = make_def("canonical-stop", vec![stopper, call_node("alpha")]);
    let result = engine.run(&def, &mut state).expect("run should return");
    assert!(!result.all_succeeded);

    let run = persistence
        .get_run(&result.workflow_run_id)
        .unwrap()
        .unwrap();
    assert_eq!(run.status, runkon_flow::status::WorkflowRunStatus::Stopped);
    assert_eq!(run.error.as_deref(), Some("PR not ready"));
    let steps = persistence.get_steps(&result.workflow_run_id).unwrap();
    assert_eq!(steps.len(), 1, "alpha must not run: {steps:?}");
    assert_eq!(steps[0].status, WorkflowStepStatus::Stopped);
}
