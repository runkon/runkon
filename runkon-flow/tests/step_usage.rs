//! Each agent step attempt's tokens and cost are stored in the flow store (#415): one
//! row per completed agent attempt, none for scripts, gates, failed attempts or the
//! parent's `call workflow` row, and a failed usage write never fails the run.

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use runkon_flow::constants::metadata_keys;
use runkon_flow::dsl::{parse_workflow_str, OnTimeout, WorkflowDef};
use runkon_flow::engine::ExecutionState;
use runkon_flow::engine::{ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner};
use runkon_flow::engine_error::{EngineError, Result as EngineResult};
use runkon_flow::status::WorkflowStepStatus;
use runkon_flow::test_helpers::CountingPersistence;
use runkon_flow::traits::action_executor::{ActionOutput, ActionParams, ActionRegistry, StepInfo};
use runkon_flow::traits::gate_resolver::{GateParams, GatePoll, GateResolver};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::NewRun;
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::types::{StepUsage, StepUsageRow, WorkflowExecConfig, WorkflowResult};
use runkon_flow::{FlowEngine, FlowEngineBuilder};

use common::{named_executors, timeout_gate, ActionExecutor};

/// An agent that reports `input` input tokens and the other metrics, failing its first
/// `fail_first` calls. With `model`, it reports the model the step asked for, as the
/// shared Claude/Gemini agent step does.
struct MeteredAgent {
    label: &'static str,
    input: i64,
    cost: Option<f64>,
    model: Option<&'static str>,
    fail_first: usize,
    calls: AtomicUsize,
    /// The step row id of each call, in order.
    step_ids: Arc<Mutex<Vec<String>>>,
}

impl MeteredAgent {
    fn new(label: &'static str, input: i64) -> Self {
        Self {
            label,
            input,
            cost: Some(0.5),
            model: Some("model-a"),
            fail_first: 0,
            calls: AtomicUsize::new(0),
            step_ids: Arc::default(),
        }
    }
}

impl ActionExecutor for MeteredAgent {
    fn name(&self) -> &str {
        self.label
    }

    fn execute(
        &self,
        _ctx: &dyn RunContext,
        info: &StepInfo,
        _params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        self.step_ids.lock().unwrap().push(info.step_id.clone());
        if self.calls.fetch_add(1, Ordering::SeqCst) < self.fail_first {
            return Err(EngineError::Workflow("a failed attempt".to_string()));
        }
        let mut metadata = HashMap::new();
        metadata.insert(
            metadata_keys::INPUT_TOKENS.to_string(),
            self.input.to_string(),
        );
        metadata.insert(metadata_keys::OUTPUT_TOKENS.to_string(), "7".to_string());
        metadata.insert(
            metadata_keys::CACHE_READ_INPUT_TOKENS.to_string(),
            "3".to_string(),
        );
        metadata.insert(
            metadata_keys::CACHE_CREATION_INPUT_TOKENS.to_string(),
            "2".to_string(),
        );
        metadata.insert(metadata_keys::NUM_TURNS.to_string(), "1".to_string());
        if let Some(cost) = self.cost {
            metadata.insert(metadata_keys::COST_USD.to_string(), cost.to_string());
        }
        if let Some(model) = self.model {
            metadata.insert(metadata_keys::MODEL.to_string(), model.to_string());
        }
        Ok(ActionOutput {
            metadata,
            ..Default::default()
        })
    }
}

fn parse(src: &str) -> WorkflowDef {
    parse_workflow_str(src, "test.wf").expect("DSL should parse")
}

fn engine(agents: Vec<Arc<MeteredAgent>>) -> Arc<FlowEngine> {
    let builder = agents.iter().fold(FlowEngineBuilder::new(), |b, a| {
        b.action(Box::new(Shared(Arc::clone(a))))
    });
    Arc::new(
        builder
            .gate_resolver(ApprovalResolver)
            .build()
            .expect("engine build"),
    )
}

/// Registers `human_approval` so a gate validates; it times out before it is polled.
struct ApprovalResolver;

impl GateResolver for ApprovalResolver {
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

/// An `Arc<MeteredAgent>` as an executor, so a test keeps a handle on its calls.
struct Shared(Arc<MeteredAgent>);

impl ActionExecutor for Shared {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn execute(
        &self,
        ctx: &dyn RunContext,
        info: &StepInfo,
        params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        self.0.execute(ctx, info, params)
    }
}

fn registry(agents: &[Arc<MeteredAgent>]) -> Arc<ActionRegistry> {
    Arc::new(ActionRegistry::from_executors(
        named_executors(
            agents
                .iter()
                .map(|a| Box::new(Shared(Arc::clone(a))) as Box<dyn ActionExecutor>),
        ),
        None,
    ))
}

fn new_run(p: &dyn WorkflowPersistence, name: &str, parent: Option<&str>) -> String {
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
    .id
}

fn test_state(
    p: &Arc<CountingPersistence>,
    run_id: &str,
    name: &str,
    agents: &[Arc<MeteredAgent>],
) -> ExecutionState {
    let mut state = runkon_flow::test_helpers::make_test_execution_state(
        Arc::clone(p) as Arc<dyn WorkflowPersistence>,
        run_id.to_string(),
    );
    state.action_registry = registry(agents);
    state.workflow_name = name.to_string();
    state.exec_config = WorkflowExecConfig {
        poll_interval: Duration::from_millis(1),
        ..WorkflowExecConfig::default()
    };
    state
}

/// Runs child workflows by name against the same store.
#[derive(Clone)]
struct ChildRunner {
    engine: Arc<FlowEngine>,
    persistence: Arc<CountingPersistence>,
    agents: Vec<Arc<MeteredAgent>>,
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
        let run_id = new_run(
            self.persistence.as_ref(),
            workflow_name,
            Some(&parent_ctx.workflow_run_id),
        );
        let mut state = test_state(&self.persistence, &run_id, workflow_name, &self.agents);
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
        unreachable!("these tests never resume a child")
    }

    fn find_resumable_child(
        &self,
        _parent_run_id: &str,
        _workflow_name: &str,
    ) -> EngineResult<Option<runkon_flow::types::WorkflowRun>> {
        Ok(None)
    }
}

/// Run `top` (with `children` as `call workflow` targets) on a fresh store.
fn run_on(
    persistence: &Arc<CountingPersistence>,
    top: &WorkflowDef,
    children: Vec<WorkflowDef>,
    agents: Vec<Arc<MeteredAgent>>,
) -> WorkflowResult {
    let engine = engine(agents.clone());
    let runner = ChildRunner {
        engine: Arc::clone(&engine),
        persistence: Arc::clone(persistence),
        agents: agents.clone(),
        defs: children.into_iter().map(|d| (d.name.clone(), d)).collect(),
    };
    let run_id = new_run(persistence.as_ref(), &top.name, None);
    let mut state = test_state(persistence, &run_id, &top.name, &agents);
    state.child_runner = Some(Arc::new(runner));
    engine.run(top, &mut state).expect("run returns a result")
}

fn run(
    top: &WorkflowDef,
    agents: Vec<Arc<MeteredAgent>>,
) -> (Arc<CountingPersistence>, WorkflowResult) {
    let persistence = Arc::new(CountingPersistence::new());
    let result = run_on(&persistence, top, vec![], agents);
    (persistence, result)
}

fn usage_rows(p: &CountingPersistence, run_id: &str) -> Vec<StepUsageRow> {
    p.step_usage(run_id).expect("step_usage")
}

fn step_id(p: &CountingPersistence, run_id: &str, name: &str) -> String {
    let steps = p.get_steps(run_id).expect("get_steps");
    let rows: Vec<_> = steps
        .iter()
        .filter(|s| s.step_name == name && s.status == WorkflowStepStatus::Completed)
        .collect();
    assert_eq!(rows.len(), 1, "one completed row of {name}: {steps:?}");
    rows[0].id.clone()
}

#[test]
fn an_agent_step_writes_one_row_with_its_tokens_cost_and_model() {
    let agent = Arc::new(MeteredAgent::new("planner", 100));
    let (p, result) = run(
        &parse("workflow w { call planner }"),
        vec![Arc::clone(&agent)],
    );
    assert!(result.all_succeeded);
    let run_id = &result.workflow_run_id;
    let rows = usage_rows(&p, run_id);
    assert_eq!(rows.len(), 1, "{rows:?}");
    let row = &rows[0];
    assert_eq!(row.run_id, *run_id);
    assert_eq!(row.step_id, step_id(&p, run_id, "planner"));
    assert_eq!(row.step_id, agent.step_ids.lock().unwrap()[0]);
    assert_eq!(row.attempt, 0);
    assert_eq!(
        row.usage,
        StepUsage {
            model: Some("model-a".to_string()),
            input_tokens: Some(100),
            output_tokens: Some(7),
            cache_read_tokens: Some(3),
            cache_write_tokens: Some(2),
            cost_usd: Some(0.5),
        }
    );
    let totals = p
        .run_usage(run_id, false)
        .unwrap()
        .expect("the run has usage");
    assert_eq!(totals.input_tokens, Some(100));
    assert_eq!(totals.cost_usd, Some(0.5));
}

#[test]
fn an_agent_without_a_model_writes_a_null_model() {
    let agent = Arc::new(MeteredAgent {
        model: None,
        cost: None,
        ..MeteredAgent::new("planner", 10)
    });
    let (p, result) = run(&parse("workflow w { call planner }"), vec![agent]);
    let rows = usage_rows(&p, &result.workflow_run_id);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].usage.model, None);
    assert_eq!(rows[0].usage.cost_usd, None, "tokens without a price");
    assert_eq!(rows[0].usage.input_tokens, Some(10));
}

#[test]
fn a_retried_step_writes_a_row_for_its_completed_attempt_only() {
    let agent = Arc::new(MeteredAgent {
        fail_first: 1,
        ..MeteredAgent::new("flaky", 10)
    });
    let (p, result) = run(
        &parse("workflow w { call flaky { retries = 1 } }"),
        vec![Arc::clone(&agent)],
    );
    assert!(result.all_succeeded);
    let run_id = &result.workflow_run_id;
    let rows = usage_rows(&p, run_id);
    assert_eq!(rows.len(), 1, "the failed attempt writes no row: {rows:?}");
    assert_eq!(rows[0].attempt, 1);
    assert_eq!(rows[0].step_id, step_id(&p, run_id, "flaky"));
    assert_eq!(agent.calls.load(Ordering::SeqCst), 2);
}

#[test]
fn parallel_branches_write_a_row_each() {
    let a = Arc::new(MeteredAgent::new("left", 10));
    let b = Arc::new(MeteredAgent::new("right", 20));
    let (p, result) = run(
        &parse("workflow w { parallel { call left call right } }"),
        vec![a, b],
    );
    assert!(result.all_succeeded);
    let run_id = &result.workflow_run_id;
    let rows = usage_rows(&p, run_id);
    assert_eq!(rows.len(), 2, "{rows:?}");
    let mut by_step: Vec<(String, Option<i64>)> = rows
        .iter()
        .map(|r| (r.step_id.clone(), r.usage.input_tokens))
        .collect();
    by_step.sort();
    let mut expected = vec![
        (step_id(&p, run_id, "left"), Some(10)),
        (step_id(&p, run_id, "right"), Some(20)),
    ];
    expected.sort();
    assert_eq!(by_step, expected);
    assert_eq!(
        p.run_usage(run_id, false).unwrap().unwrap().input_tokens,
        Some(30)
    );
}

#[test]
fn script_and_gate_steps_write_no_row() {
    let mut def = parse("workflow w {\n  script check {\n    run = \"echo ok\"\n  }\n}");
    def.body.push(timeout_gate(OnTimeout::Continue));
    let (p, result) = run(&def, vec![]);
    assert!(result.all_succeeded);
    let run_id = &result.workflow_run_id;
    let steps = p.get_steps(run_id).unwrap();
    assert!(steps.len() >= 2, "the script and the gate ran: {steps:?}");
    assert!(usage_rows(&p, run_id).is_empty());
    assert_eq!(p.run_usage(run_id, true).unwrap(), None);
}

#[test]
fn a_call_workflow_writes_no_row_and_the_tree_sums_parent_and_child() {
    let parent_agent = Arc::new(MeteredAgent::new("planner", 10));
    let child_agent = Arc::new(MeteredAgent {
        cost: Some(0.25),
        ..MeteredAgent::new("worker", 100)
    });
    let persistence = Arc::new(CountingPersistence::new());
    let result = run_on(
        &persistence,
        &parse("workflow top {\n  call planner\n  call workflow child\n}"),
        vec![parse("workflow child {\n  call worker\n}")],
        vec![parent_agent, child_agent],
    );
    assert!(result.all_succeeded);
    let parent = &result.workflow_run_id;
    let steps = persistence.get_steps(parent).unwrap();
    let call_row = steps
        .iter()
        .find(|s| s.step_name == "workflow:child")
        .expect("the call workflow row");
    let child = call_row.child_run_id.clone().expect("the child run id");

    let parent_rows = usage_rows(&persistence, parent);
    assert_eq!(
        parent_rows.len(),
        1,
        "only the parent's own agent: {parent_rows:?}"
    );
    assert_ne!(parent_rows[0].step_id, call_row.id);
    let child_rows = usage_rows(&persistence, &child);
    assert_eq!(child_rows.len(), 1, "{child_rows:?}");
    assert_eq!(child_rows[0].usage.input_tokens, Some(100));

    let own = persistence.run_usage(parent, false).unwrap().unwrap();
    assert_eq!(own.input_tokens, Some(10));
    let tree = persistence.run_usage(parent, true).unwrap().unwrap();
    assert_eq!(tree.input_tokens, Some(110), "parent and child, each once");
    assert_eq!(tree.cost_usd, Some(0.75));
}

#[test]
fn a_failed_usage_write_never_fails_the_run() {
    let persistence = Arc::new(CountingPersistence::new());
    persistence.set_usage_writes_failing(true);
    let result = run_on(
        &persistence,
        &parse("workflow w { call planner }"),
        vec![],
        vec![Arc::new(MeteredAgent::new("planner", 10))],
    );
    assert!(result.all_succeeded, "usage is reporting data");
    let run_id = &result.workflow_run_id;
    step_id(&persistence, run_id, "planner");
    assert!(usage_rows(&persistence, run_id).is_empty());
}
