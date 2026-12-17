//! A loop's cost ceiling: `max_cost_usd` and `on_max_cost` on `while` and
//! `do … while` (#257).

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use runkon_flow::constants::{metadata_keys, STEP_ROLE_LOOP};
use runkon_flow::dsl::{parse_workflow_str, WorkflowDef};
use runkon_flow::engine::{
    ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner, ExecutionState,
};
use runkon_flow::engine_error::{EngineError, Result as EngineResult};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::WorkflowStepStatus;
use runkon_flow::traits::action_executor::{ActionOutput, ActionParams, StepInfo};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::NewRun;
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::types::{WorkflowResult, WorkflowRun};
use runkon_flow::{FlowEngine, FlowEngineBuilder};

use common::{make_persistence, make_state, named_executors, ActionExecutor};

/// Reports `cost` (when set) and `markers` on every run, and counts its runs.
struct CostExecutor {
    name: &'static str,
    cost: Option<f64>,
    markers: Vec<String>,
    runs: Arc<AtomicUsize>,
}

impl ActionExecutor for CostExecutor {
    fn name(&self) -> &str {
        self.name
    }

    fn execute(
        &self,
        _: &dyn RunContext,
        _: &StepInfo,
        _: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        let mut metadata = HashMap::new();
        if let Some(cost) = self.cost {
            metadata.insert(metadata_keys::COST_USD.to_string(), cost.to_string());
        }
        Ok(ActionOutput {
            markers: self.markers.clone(),
            metadata,
            ..Default::default()
        })
    }
}

/// `review` keeps its loop's condition (`blocking`) true and costs `review_cost`
/// per run; `notify` and `after` cost nothing.
#[derive(Clone)]
struct Agents {
    review_cost: Option<f64>,
    review: Arc<AtomicUsize>,
    notify: Arc<AtomicUsize>,
    after: Arc<AtomicUsize>,
}

impl Agents {
    fn new(review_cost: Option<f64>) -> Self {
        Self {
            review_cost,
            review: Arc::default(),
            notify: Arc::default(),
            after: Arc::default(),
        }
    }

    fn executors(&self) -> Vec<Box<dyn ActionExecutor>> {
        let free = |name: &'static str, runs: &Arc<AtomicUsize>| {
            Box::new(CostExecutor {
                name,
                cost: None,
                markers: vec![],
                runs: Arc::clone(runs),
            }) as Box<dyn ActionExecutor>
        };
        vec![
            Box::new(CostExecutor {
                name: "review",
                cost: self.review_cost,
                markers: vec!["blocking".to_string()],
                runs: Arc::clone(&self.review),
            }),
            free("notify", &self.notify),
            free("after", &self.after),
        ]
    }

    fn engine(&self) -> FlowEngine {
        self.executors()
            .into_iter()
            .fold(FlowEngineBuilder::new(), |b, e| b.action(e))
            .build()
            .expect("engine build")
    }

    fn state(&self, name: &str, persistence: &Arc<InMemoryWorkflowPersistence>) -> ExecutionState {
        make_state(
            name,
            Arc::clone(persistence),
            named_executors(self.executors()),
        )
    }

    fn runs(&self) -> (usize, usize, usize) {
        (
            self.review.load(Ordering::SeqCst),
            self.notify.load(Ordering::SeqCst),
            self.after.load(Ordering::SeqCst),
        )
    }
}

/// The outcome of a run: whether it succeeded, and the error it recorded.
struct Outcome {
    ok: bool,
    error: String,
    run_id: String,
}

fn run_with(
    agents: &Agents,
    src: &str,
    inputs: &[(&str, &str)],
) -> (Outcome, Arc<InMemoryWorkflowPersistence>) {
    let def = parse_workflow_str(src, "test.wf").expect("DSL should parse");
    let persistence = make_persistence();
    let mut state = agents.state(&def.name, &persistence);
    for (k, v) in inputs {
        state.inputs.insert(k.to_string(), v.to_string());
    }
    let run_id = state.workflow_run_id.clone();
    let outcome = finish(agents.engine().run(&def, &mut state), &persistence, run_id);
    (outcome, persistence)
}

fn finish(
    result: EngineResult<WorkflowResult>,
    persistence: &InMemoryWorkflowPersistence,
    run_id: String,
) -> Outcome {
    let (ok, mut error) = match result {
        Ok(r) => (r.all_succeeded, String::new()),
        Err(e) => (false, e.to_string()),
    };
    if let Some(run) = persistence.get_run(&run_id).unwrap() {
        error.push_str(&run.error.unwrap_or_default());
    }
    Outcome { ok, error, run_id }
}

fn run(agents: &Agents, src: &str) -> Outcome {
    run_with(agents, src, &[]).0
}

#[test]
fn do_while_over_its_ceiling_fails_with_ceiling_and_spend() {
    let agents = Agents::new(Some(3.0));
    let out = run(
        &agents,
        r#"workflow wf {
  do {
    max_iterations = 10
    max_cost_usd = 5
    on_max_cost = fail
    call review
  } while review.blocking
  call after
}"#,
    );
    assert!(!out.ok);
    assert!(
        out.error
            .contains("do review.blocking reached max_cost_usd ($5.00): spent $6.00"),
        "{}",
        out.error
    );
    assert_eq!(
        agents.runs(),
        (2, 0, 0),
        "two iterations, then nothing after the loop"
    );
}

#[test]
fn while_over_its_ceiling_fails_and_counts_only_spend_inside_the_loop() {
    let agents = Agents::new(Some(3.0));
    // The `review` before the loop costs $3 too, but it isn't the loop's spend.
    let out = run(
        &agents,
        r#"workflow wf {
  call review
  while review.blocking {
    max_iterations = 10
    max_cost_usd = 5
    call review
  }
  call after
}"#,
    );
    assert!(!out.ok);
    assert!(
        out.error
            .contains("while review.blocking reached max_cost_usd ($5.00): spent $6.00"),
        "{}",
        out.error
    );
    assert_eq!(agents.runs(), (3, 0, 0));
}

#[test]
fn on_max_cost_continue_leaves_the_loop_and_sets_over_budget() {
    let agents = Agents::new(Some(3.0));
    let (out, persistence) = run_with(
        &agents,
        r#"workflow wf {
  do {
    max_iterations = 10
    max_cost_usd = 5
    on_max_cost = continue
    call review
  } while review.blocking
  if review.over_budget {
    call notify
  }
  call after
}"#,
        &[],
    );
    assert!(out.ok, "{}", out.error);
    assert_eq!(agents.runs(), (2, 1, 1));
    let steps = persistence.get_steps(&out.run_id).unwrap();
    let row = steps
        .iter()
        .find(|s| s.step_name == "review.blocking:over_budget")
        .expect("the loop records its over-budget stop");
    assert_eq!(row.role, STEP_ROLE_LOOP);
    assert_eq!(row.status, WorkflowStepStatus::Completed);
    assert_eq!(row.iteration, 2);
    assert_eq!(row.markers_out.as_deref(), Some(r#"["over_budget"]"#));
    assert_eq!(
        row.result_text.as_deref(),
        Some("do review.blocking reached max_cost_usd ($5.00): spent $6.00")
    );
}

#[test]
fn while_with_on_max_cost_continue_sets_over_budget() {
    let agents = Agents::new(Some(3.0));
    let out = run(
        &agents,
        r#"workflow wf {
  call review
  while review.blocking {
    max_iterations = 10
    max_cost_usd = 5
    on_max_cost = continue
    call review
  }
  if review.over_budget {
    call notify
  }
}"#,
    );
    assert!(out.ok, "{}", out.error);
    assert_eq!(agents.runs(), (3, 1, 0));
}

#[test]
fn on_max_cost_follows_on_max_iter_when_absent() {
    let agents = Agents::new(Some(3.0));
    let out = run(
        &agents,
        r#"workflow wf {
  do {
    max_iterations = 10
    on_max_iter = continue
    max_cost_usd = "5.5"
    call review
  } while review.blocking
  if review.over_budget {
    call notify
  }
}"#,
    );
    assert!(out.ok, "{}", out.error);
    assert_eq!(agents.runs(), (2, 1, 0));
}

#[test]
fn loop_that_reports_no_cost_runs_to_max_iterations() {
    let agents = Agents::new(None);
    let out = run(
        &agents,
        r#"workflow wf {
  do {
    max_iterations = 3
    on_max_iter = continue
    max_cost_usd = 1
    call review
  } while review.blocking
  if review.over_budget {
    call notify
  }
}"#,
    );
    assert!(out.ok, "{}", out.error);
    assert_eq!(agents.runs(), (3, 0, 0));
}

#[test]
fn loop_without_the_key_ignores_cost() {
    let agents = Agents::new(Some(100.0));
    let out = run(
        &agents,
        r#"workflow wf {
  do {
    max_iterations = 3
    on_max_iter = continue
    call review
  } while review.blocking
  if review.over_budget {
    call notify
  }
}"#,
    );
    assert!(out.ok, "{}", out.error);
    assert_eq!(agents.runs(), (3, 0, 0));
}

const TEMPLATE_WF: &str = r#"workflow wf {
  inputs {
    budget default = ""
  }
  do {
    max_iterations = 4
    on_max_iter = continue
    max_cost_usd = "{{budget}}"
    call review
  } while review.blocking
  if review.over_budget {
    call notify
  }
}"#;

#[test]
fn template_ceiling_comes_from_the_run_inputs() {
    let agents = Agents::new(Some(3.0));
    let (out, _) = run_with(&agents, TEMPLATE_WF, &[("budget", "5")]);
    assert!(out.ok, "{}", out.error);
    assert_eq!(agents.runs(), (2, 1, 0));
}

#[test]
fn blank_template_ceiling_means_no_ceiling() {
    let agents = Agents::new(Some(3.0));
    let (out, _) = run_with(&agents, TEMPLATE_WF, &[("budget", "")]);
    assert!(out.ok, "{}", out.error);
    assert_eq!(agents.runs(), (4, 0, 0));
}

#[test]
fn non_numeric_template_ceiling_fails_the_run() {
    let agents = Agents::new(Some(3.0));
    let (out, _) = run_with(&agents, TEMPLATE_WF, &[("budget", "lots")]);
    assert!(!out.ok);
    assert!(
        out.error.contains("Invalid max_cost_usd: 'lots'"),
        "{}",
        out.error
    );
    assert_eq!(agents.runs(), (0, 0, 0));
}

// ---------------------------------------------------------------------------
// Child-run cost counts toward the parent loop
// ---------------------------------------------------------------------------

struct ChildRunner {
    engine: FlowEngine,
    agents: Agents,
    persistence: Arc<InMemoryWorkflowPersistence>,
    child_def: WorkflowDef,
    child_runs: Mutex<usize>,
}

impl ChildWorkflowRunner for ChildRunner {
    fn execute_child(
        &self,
        workflow_name: &str,
        parent_ctx: &ChildWorkflowContext,
        _params: ChildWorkflowInput,
    ) -> EngineResult<WorkflowResult> {
        *self.child_runs.lock().unwrap() += 1;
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
        state.action_registry = Arc::new(
            runkon_flow::traits::action_executor::ActionRegistry::from_executors(
                named_executors(self.agents.executors()),
                None,
            ),
        );
        state.workflow_name = workflow_name.to_string();
        self.engine.run(&self.child_def, &mut state)
    }

    fn resume_child(
        &self,
        _workflow_run_id: &str,
        _model: Option<&str>,
        _parent_ctx: &ChildWorkflowContext,
    ) -> EngineResult<WorkflowResult> {
        unimplemented!("not resumed in these tests")
    }

    fn find_resumable_child(
        &self,
        _parent_run_id: &str,
        _workflow_name: &str,
    ) -> EngineResult<Option<WorkflowRun>> {
        Ok(None)
    }
}

#[test]
fn child_run_cost_counts_toward_the_parent_loop() {
    let agents = Agents::new(Some(3.0));
    let persistence = make_persistence();
    let child_def = parse_workflow_str("workflow child {\n  call review\n}", "child.wf")
        .expect("child DSL should parse");
    let parent_def = parse_workflow_str(
        r#"workflow parent {
  do {
    max_iterations = 10
    max_cost_usd = 5
    call workflow child
  } while child.blocking
  call after
}"#,
        "parent.wf",
    )
    .expect("parent DSL should parse");

    let runner = Arc::new(ChildRunner {
        engine: agents.engine(),
        agents: agents.clone(),
        persistence: Arc::clone(&persistence),
        child_def,
        child_runs: Mutex::new(0),
    });
    let mut state = agents.state("parent", &persistence);
    state.child_runner = Some(Arc::clone(&runner) as Arc<dyn ChildWorkflowRunner>);
    let run_id = state.workflow_run_id.clone();
    let out = finish(
        agents.engine().run(&parent_def, &mut state),
        &persistence,
        run_id,
    );

    assert!(!out.ok);
    assert!(
        out.error
            .contains("do child.blocking reached max_cost_usd ($5.00): spent $6.00"),
        "{}",
        out.error
    );
    assert_eq!(*runner.child_runs.lock().unwrap(), 2);
    assert_eq!(agents.runs(), (2, 0, 0));
}
