//! `optional = true` on `call` and `call workflow`: a target with no definition is
//! recorded `skipped` (no child run, no markers); a present one runs as a normal call (#223).

mod common;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use runkon_flow::dsl::{CallWorkflowNode, OnFail, WorkflowDef, WorkflowNode};
use runkon_flow::engine::{ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner};
use runkon_flow::engine_error::{EngineError, Result as EngineResult};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::WorkflowStepStatus;
use runkon_flow::traits::action_executor::{
    ActionExecutor, ActionOutput, ActionParams, ActionRegistry, StepInfo,
};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::{NewRun, NewStep, StepUpdate};
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::types::{WorkflowResult, WorkflowRun};
use runkon_flow::FlowEngineBuilder;

use common::{call_node, make_def, make_persistence, named_executors, MockExecutor};

/// Fallback executor that knows a fixed set of agents and records every dispatch as
/// `(name, dry_run)`.
struct HookExecutor {
    known: Vec<&'static str>,
    dispatched: Arc<Mutex<Vec<(String, bool)>>>,
}

impl ActionExecutor for HookExecutor {
    fn name(&self) -> &str {
        "hooks"
    }

    fn execute(
        &self,
        _: &dyn RunContext,
        _: &StepInfo,
        params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        self.dispatched
            .lock()
            .unwrap()
            .push((params.name.clone(), params.dry_run));
        Ok(ActionOutput {
            markers: vec!["ran".to_string()],
            ..Default::default()
        })
    }

    fn definition_exists(
        &self,
        _: &dyn RunContext,
        name: &str,
        _: &[String],
    ) -> Result<bool, EngineError> {
        Ok(self.known.contains(&name))
    }
}

/// Child runner that knows a fixed set of workflows and records every `execute_child`.
struct ListedRunner {
    known: HashSet<&'static str>,
    executed: Mutex<Vec<String>>,
    inputs: Mutex<Vec<HashMap<String, String>>>,
}

impl ListedRunner {
    fn new(known: &[&'static str]) -> Arc<Self> {
        Arc::new(Self {
            known: known.iter().copied().collect(),
            executed: Mutex::new(vec![]),
            inputs: Mutex::new(vec![]),
        })
    }
}

impl ChildWorkflowRunner for ListedRunner {
    fn execute_child(
        &self,
        workflow_name: &str,
        _: &ChildWorkflowContext,
        params: ChildWorkflowInput,
    ) -> EngineResult<WorkflowResult> {
        self.executed
            .lock()
            .unwrap()
            .push(workflow_name.to_string());
        self.inputs.lock().unwrap().push(params.inputs.clone());
        Ok(WorkflowResult {
            workflow_run_id: format!("child-{workflow_name}"),
            workflow_name: workflow_name.to_string(),
            all_succeeded: true,
            total_duration_ms: 0,
            extensions: Default::default(),
            suspended: None,
        })
    }

    fn resume_child(
        &self,
        _: &str,
        _: Option<&str>,
        _: &ChildWorkflowContext,
    ) -> EngineResult<WorkflowResult> {
        unimplemented!()
    }

    fn find_resumable_child(&self, _: &str, _: &str) -> EngineResult<Option<WorkflowRun>> {
        Ok(None)
    }

    fn child_workflow_exists(&self, name: &str, _: &ChildWorkflowContext) -> EngineResult<bool> {
        Ok(self.known.contains(name))
    }
}

/// A runner that keeps the default `child_workflow_exists`.
struct NoHookRunner;

impl ChildWorkflowRunner for NoHookRunner {
    fn execute_child(
        &self,
        _: &str,
        _: &ChildWorkflowContext,
        _: ChildWorkflowInput,
    ) -> EngineResult<WorkflowResult> {
        unreachable!("an optional call must not dispatch without an existence answer")
    }

    fn resume_child(
        &self,
        _: &str,
        _: Option<&str>,
        _: &ChildWorkflowContext,
    ) -> EngineResult<WorkflowResult> {
        unimplemented!()
    }

    fn find_resumable_child(&self, _: &str, _: &str) -> EngineResult<Option<WorkflowRun>> {
        Ok(None)
    }
}

fn optional_agent(name: &str) -> WorkflowNode {
    let WorkflowNode::Call(mut c) = call_node(name) else {
        unreachable!()
    };
    c.optional = true;
    WorkflowNode::Call(c)
}

fn call_wf(name: &str, optional: bool, on_fail: Option<OnFail>) -> WorkflowNode {
    WorkflowNode::CallWorkflow(CallWorkflowNode {
        workflow: name.to_string(),
        inputs: HashMap::from([("branch".to_string(), "main".to_string())]),
        retries: 0,
        on_fail,
        as_identity: None,
        optional,
        on_child_stop: Default::default(),
        resource: None,
    })
}

fn registry(
    known_agents: &[&'static str],
    dispatched: &Arc<Mutex<Vec<(String, bool)>>>,
    named: Vec<Box<dyn ActionExecutor>>,
) -> Arc<ActionRegistry> {
    Arc::new(ActionRegistry::from_executors(
        named_executors(named),
        Some(Box::new(HookExecutor {
            known: known_agents.to_vec(),
            dispatched: Arc::clone(dispatched),
        })),
    ))
}

struct Outcome {
    result: WorkflowResult,
    persistence: Arc<InMemoryWorkflowPersistence>,
}

impl Outcome {
    fn steps(&self, name: &str) -> Vec<(WorkflowStepStatus, Option<String>)> {
        self.persistence
            .get_steps(&self.result.workflow_run_id)
            .unwrap()
            .into_iter()
            .filter(|s| s.step_name == name)
            .map(|s| (s.status, s.result_text))
            .collect()
    }
}

fn run(
    def: &WorkflowDef,
    registry: Arc<ActionRegistry>,
    runner: Option<Arc<dyn ChildWorkflowRunner>>,
    dry_run: bool,
    depth: u32,
) -> Outcome {
    let persistence = make_persistence();
    let mut state = common::make_state("wf", Arc::clone(&persistence), HashMap::new());
    state.action_registry = registry;
    state.child_runner = runner;
    state.exec_config.dry_run = dry_run;
    state.depth = depth;
    let engine = FlowEngineBuilder::new().build().unwrap();
    let result = engine.run(def, &mut state).expect("run returns a result");
    Outcome {
        result,
        persistence,
    }
}

#[test]
fn missing_optional_workflow_is_skipped() {
    let runner = ListedRunner::new(&[]);
    let def = make_def(
        "wf",
        vec![
            call_wf("hook", true, None),
            // `hook` never emitted a marker, so this is false.
            WorkflowNode::If(runkon_flow::dsl::IfNode {
                condition: runkon_flow::dsl::Condition::StepMarker {
                    step: "hook".to_string(),
                    marker: "x".to_string(),
                },
                body: vec![call_node("never")],
            }),
        ],
    );
    let dispatched = Arc::new(Mutex::new(vec![]));
    let out = run(
        &def,
        registry(&[], &dispatched, vec![]),
        Some(runner.clone()),
        false,
        0,
    );
    assert!(out.result.all_succeeded);
    let rows = out.steps("workflow:hook");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, WorkflowStepStatus::Skipped);
    assert!(rows[0]
        .1
        .as_deref()
        .unwrap()
        .contains("optional workflow 'hook' not found"));
    assert!(runner.executed.lock().unwrap().is_empty(), "no child run");
    assert!(dispatched.lock().unwrap().is_empty());
}

#[test]
fn missing_optional_agent_is_skipped() {
    let def = make_def("wf", vec![optional_agent("hook"), call_node("after")]);
    let dispatched = Arc::new(Mutex::new(vec![]));
    let out = run(
        &def,
        registry(&["after"], &dispatched, vec![]),
        None,
        false,
        0,
    );
    assert!(out.result.all_succeeded);
    let rows = out.steps("hook");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, WorkflowStepStatus::Skipped);
    assert!(rows[0]
        .1
        .as_deref()
        .unwrap()
        .contains("optional agent 'hook' not found"));
    let names: Vec<String> = dispatched
        .lock()
        .unwrap()
        .iter()
        .map(|d| d.0.clone())
        .collect();
    assert_eq!(names, vec!["after".to_string()]);
}

#[test]
fn present_optional_targets_run_normally() {
    let runner = ListedRunner::new(&["hook"]);
    let def = make_def(
        "wf",
        vec![
            call_wf("hook", true, None),
            optional_agent("agent_hook"),
            optional_agent("named"),
        ],
    );
    let dispatched = Arc::new(Mutex::new(vec![]));
    let out = run(
        &def,
        registry(
            &["agent_hook"],
            &dispatched,
            vec![Box::new(MockExecutor::new("named"))],
        ),
        Some(runner.clone()),
        false,
        0,
    );
    assert!(out.result.all_succeeded);
    assert_eq!(*runner.executed.lock().unwrap(), vec!["hook".to_string()]);
    assert_eq!(
        runner.inputs.lock().unwrap()[0]
            .get("branch")
            .map(String::as_str),
        Some("main")
    );
    assert_eq!(
        out.steps("workflow:hook")[0].0,
        WorkflowStepStatus::Completed
    );
    assert_eq!(out.steps("agent_hook")[0].0, WorkflowStepStatus::Completed);
    // A named executor is its own definition.
    assert_eq!(out.steps("named")[0].0, WorkflowStepStatus::Completed);
    let names: Vec<String> = dispatched
        .lock()
        .unwrap()
        .iter()
        .map(|d| d.0.clone())
        .collect();
    assert_eq!(names, vec!["agent_hook".to_string()]);
}

#[test]
fn dry_run_skips_missing_and_dispatches_present_as_dry_run() {
    let runner = ListedRunner::new(&["here"]);
    let def = make_def(
        "wf",
        vec![
            call_wf("gone", true, None),
            optional_agent("gone_agent"),
            optional_agent("here_agent"),
        ],
    );
    let dispatched = Arc::new(Mutex::new(vec![]));
    let out = run(
        &def,
        registry(&["here_agent"], &dispatched, vec![]),
        Some(runner.clone()),
        true,
        0,
    );
    assert!(out.result.all_succeeded);
    assert_eq!(out.steps("workflow:gone")[0].0, WorkflowStepStatus::Skipped);
    assert_eq!(out.steps("gone_agent")[0].0, WorkflowStepStatus::Skipped);
    assert_eq!(
        *dispatched.lock().unwrap(),
        vec![("here_agent".to_string(), true)]
    );
}

/// Seed a step row for the resumed run.
fn seed(
    p: &InMemoryWorkflowPersistence,
    run_id: &str,
    step: &str,
    role: &str,
    pos: i64,
    status: WorkflowStepStatus,
) {
    let id = p
        .insert_step(
            NewStep {
                generation: 0,
                workflow_run_id: run_id.to_string(),
                step_name: step.to_string(),
                role: role.to_string(),
                can_commit: false,
                position: pos,
                iteration: 0,
                retry_count: Some(0),
                gate: None,
                script: None,
            },
            chrono::Utc::now(),
        )
        .unwrap();
    p.update_step(
        &id,
        StepUpdate {
            generation: 0,
            status,
            child_run_id: None,
            result_text: Some("seeded".to_string()),
            context_out: None,
            markers_out: None,
            retry_count: None,
            structured_output: None,
            step_error: None,
            output_file: None,
            failure_cause: None,
        },
        chrono::Utc::now(),
    )
    .unwrap();
}

fn resume(known_workflows: &[&'static str], def: &WorkflowDef) -> (Outcome, Arc<ListedRunner>) {
    let p = make_persistence();
    let run_id = p
        .create_run(
            NewRun {
                workflow_name: "wf".to_string(),
                parent_run_id: String::new(),
                parent_workflow_run_id: None,
                dry_run: false,
                trigger: "test".to_string(),
                definition_snapshot: None,
            },
            chrono::Utc::now(),
        )
        .unwrap()
        .id;
    // First run: the hook was skipped, then `flaky` failed.
    seed(
        &p,
        &run_id,
        "workflow:hook",
        "workflow",
        0,
        WorkflowStepStatus::Skipped,
    );
    seed(&p, &run_id, "flaky", "actor", 1, WorkflowStepStatus::Failed);

    let runner = ListedRunner::new(known_workflows);
    let mut state = runkon_flow::test_helpers::make_test_execution_state(
        Arc::clone(&p) as Arc<dyn WorkflowPersistence>,
        run_id.clone(),
    );
    state.action_registry = Arc::new(ActionRegistry::from_executors(
        named_executors([Box::new(MockExecutor::new("flaky")) as Box<dyn ActionExecutor>]),
        None,
    ));
    state.workflow_name = "wf".to_string();
    state.child_runner = Some(runner.clone());
    let engine = FlowEngineBuilder::new().build().unwrap();
    let result = engine.resume(def, &mut state).unwrap();
    (
        Outcome {
            result,
            persistence: p,
        },
        runner,
    )
}

#[test]
fn resume_reskips_missing_hook_and_reruns_failed_step() {
    let def = make_def("wf", vec![call_wf("hook", true, None), call_node("flaky")]);
    let (out, runner) = resume(&[], &def);
    assert!(out.result.all_succeeded);
    assert!(
        runner.executed.lock().unwrap().is_empty(),
        "still no child run"
    );
    let hook = out.steps("workflow:hook");
    assert!(
        hook.iter().all(|r| r.0 == WorkflowStepStatus::Skipped),
        "{hook:?}"
    );
    assert!(hook
        .iter()
        .any(|r| r.1.as_deref().is_some_and(|t| t.contains("not found"))));
    assert!(out
        .steps("flaky")
        .iter()
        .any(|r| r.0 == WorkflowStepStatus::Completed));
}

#[test]
fn resume_runs_a_hook_added_since_the_skip() {
    let def = make_def("wf", vec![call_wf("hook", true, None), call_node("flaky")]);
    let (out, runner) = resume(&["hook"], &def);
    assert!(out.result.all_succeeded);
    assert_eq!(*runner.executed.lock().unwrap(), vec!["hook".to_string()]);
}

#[test]
fn runner_without_the_hook_fails_the_step() {
    let def = make_def("wf", vec![call_wf("hook", true, None)]);
    let dispatched = Arc::new(Mutex::new(vec![]));
    let out = run(
        &def,
        registry(&[], &dispatched, vec![]),
        Some(Arc::new(NoHookRunner)),
        false,
        0,
    );
    assert!(!out.result.all_succeeded);
    let rows = out.steps("workflow:hook");
    assert_eq!(rows[0].0, WorkflowStepStatus::Failed);
    assert!(rows[0]
        .1
        .as_deref()
        .unwrap()
        .contains("does not implement child_workflow_exists"));
}

#[test]
fn check_error_honours_on_fail_continue() {
    let def = make_def(
        "wf",
        vec![
            call_wf("hook", true, Some(OnFail::Continue)),
            call_node("after"),
        ],
    );
    let dispatched = Arc::new(Mutex::new(vec![]));
    let out = run(
        &def,
        registry(&["after"], &dispatched, vec![]),
        Some(Arc::new(NoHookRunner)),
        false,
        0,
    );
    assert!(out.result.all_succeeded);
    assert_eq!(dispatched.lock().unwrap().len(), 1);
}

#[test]
fn missing_optional_workflow_is_skipped_at_max_depth() {
    let def = make_def("wf", vec![call_wf("hook", true, None)]);
    let dispatched = Arc::new(Mutex::new(vec![]));
    let out = run(
        &def,
        registry(&[], &dispatched, vec![]),
        Some(ListedRunner::new(&[])),
        false,
        runkon_flow::dsl::MAX_WORKFLOW_DEPTH,
    );
    assert!(out.result.all_succeeded);
    assert_eq!(out.steps("workflow:hook")[0].0, WorkflowStepStatus::Skipped);
}
