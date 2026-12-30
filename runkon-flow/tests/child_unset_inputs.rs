//! #508: a `call workflow` or `foreach` input whose whole value is one `{{name}}` without
//! a value is left out of the child's inputs and listed in `unset_inputs`, so the child's
//! declaration decides (default, `false` for a boolean, no value, or a required-input
//! error). A placeholder with text around it becomes empty.

mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use runkon_flow::dsl::{
    CallWorkflowNode, InputDecl, InputType, OnChildFail, WorkflowDef, WorkflowNode,
};
use runkon_flow::engine::{
    ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner, UnsetInput,
};
use runkon_flow::engine_error::{EngineError, Result as EngineResult};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::WorkflowStepStatus;
use runkon_flow::traits::item_provider::{FanOutItem, ItemProvider, ProviderInfo};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::types::{WorkflowResult, WorkflowRun};
use runkon_flow::{FlowEngineBuilder, ItemProviderRegistry};

use common::{foreach_node, make_def, make_persistence, make_state};

const CHILD: &str = "review-pr";
const REQUIRED_ERROR: &str = "child workflow 'review-pr': required input 'scope' has no value: {{review_scope}} is not set in the parent";

/// What the runner saw for one child: the inputs the engine passed, the inputs it left out,
/// and the inputs after the child's declarations were applied (or their error).
#[derive(Debug, Clone)]
struct Seen {
    passed: HashMap<String, String>,
    unset: Vec<UnsetInput>,
    filled: Result<HashMap<String, String>, String>,
}

/// A host's child runner: it knows the child's definition and applies its declarations
/// with `ChildWorkflowInput::fill_declared_inputs`, as a host must.
struct DeclaringRunner {
    child: WorkflowDef,
    seen: Mutex<Vec<Seen>>,
}

impl DeclaringRunner {
    fn new(decls: Vec<InputDecl>) -> Arc<Self> {
        let mut child = make_def(CHILD, vec![]);
        child.inputs = decls;
        Arc::new(Self {
            child,
            seen: Mutex::new(vec![]),
        })
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    fn only(&self) -> Seen {
        let seen = self.seen();
        assert_eq!(seen.len(), 1, "{seen:?}");
        seen[0].clone()
    }
}

impl ChildWorkflowRunner for DeclaringRunner {
    fn execute_child(
        &self,
        workflow_name: &str,
        _: &ChildWorkflowContext,
        mut params: ChildWorkflowInput,
    ) -> EngineResult<WorkflowResult> {
        let passed = params.inputs.clone();
        let unset = params.unset_inputs.clone();
        let filled = params.fill_declared_inputs(&self.child);
        let filled_view = match &filled {
            Ok(()) => Ok(params.inputs.clone()),
            Err(EngineError::Workflow(msg)) => Err(msg.clone()),
            Err(e) => Err(e.to_string()),
        };
        self.seen.lock().unwrap().push(Seen {
            passed,
            unset,
            filled: filled_view,
        });
        filled?;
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
}

/// One item `t1` whose context is `context` (read as `item.<key>`).
struct OneItem {
    context: HashMap<String, String>,
}

impl ItemProvider for OneItem {
    fn name(&self) -> &str {
        "items"
    }

    fn items(
        &self,
        _: &dyn RunContext,
        _: &ProviderInfo,
        _: Option<&dyn std::any::Any>,
        _: &HashMap<String, String>,
    ) -> Result<Vec<FanOutItem>, EngineError> {
        Ok(vec![FanOutItem {
            item_type: "ticket".into(),
            item_id: "t1".into(),
            item_ref: "T-1".into(),
            context: self.context.clone(),
        }])
    }
}

fn decl(name: &str, input_type: InputType, required: bool, default: Option<&str>) -> InputDecl {
    InputDecl {
        name: name.into(),
        input_type,
        required,
        default: default.map(str::to_string),
        description: None,
    }
}

fn scope_default_auto() -> Vec<InputDecl> {
    vec![decl("scope", InputType::String, false, Some("auto"))]
}
fn scope_optional() -> Vec<InputDecl> {
    vec![decl("scope", InputType::String, false, None)]
}
fn scope_boolean() -> Vec<InputDecl> {
    vec![decl("scope", InputType::Boolean, false, None)]
}
fn scope_required() -> Vec<InputDecl> {
    vec![decl("scope", InputType::String, true, None)]
}

fn pairs(p: &[(&str, &str)]) -> HashMap<String, String> {
    p.iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn unset(input: &str, variable: &str) -> UnsetInput {
    UnsetInput {
        input: input.into(),
        variable: variable.into(),
    }
}

/// Run a parent whose only step is `call workflow review-pr` with `inputs`, the parent's
/// variables set to `vars`. Returns the persistence, for the step rows.
fn run_call(
    runner: &Arc<DeclaringRunner>,
    inputs: &[(&str, &str)],
    vars: &[(&str, &str)],
) -> (Arc<InMemoryWorkflowPersistence>, String) {
    let def = make_def(
        "parent",
        vec![WorkflowNode::CallWorkflow(CallWorkflowNode {
            workflow: CHILD.to_string(),
            inputs: pairs(inputs),
            retries: 0,
            on_fail: None,
            as_identity: None,
            optional: false,
            on_child_stop: Default::default(),
            resource: None,
        })],
    );
    let persistence = make_persistence();
    let mut state = make_state("parent", Arc::clone(&persistence), HashMap::new());
    state.inputs.extend(pairs(vars));
    state.child_runner = Some(Arc::clone(runner) as Arc<dyn ChildWorkflowRunner>);
    let run_id = state.workflow_run_id.clone();
    let engine = FlowEngineBuilder::new().build().unwrap();
    let _ = engine.run(&def, &mut state);
    (persistence, run_id)
}

/// Run a parent whose only step is a `foreach` over one item (context `item_context`)
/// calling `review-pr` with `inputs`, the parent's variables set to `vars`.
fn run_foreach(
    runner: &Arc<DeclaringRunner>,
    inputs: &[(&str, &str)],
    vars: &[(&str, &str)],
    item_context: &[(&str, &str)],
) {
    let mut node = foreach_node("fan-out", "items", CHILD, 1, OnChildFail::Continue);
    node.inputs = pairs(inputs);
    let def = make_def("parent", vec![WorkflowNode::ForEach(node)]);
    let persistence = make_persistence();
    let mut state = make_state("parent", Arc::clone(&persistence), HashMap::new());
    state.inputs.extend(pairs(vars));
    state.child_runner = Some(Arc::clone(runner) as Arc<dyn ChildWorkflowRunner>);
    state.exec_config.fail_fast = false;
    let mut registry = ItemProviderRegistry::new();
    registry.register(OneItem {
        context: pairs(item_context),
    });
    state.registry = Arc::new(registry);
    let engine = FlowEngineBuilder::new().build().unwrap();
    let _ = engine.run(&def, &mut state);
}

// ---------------------------------------------------------------------------
// call workflow: the rows of the table
// ---------------------------------------------------------------------------

#[test]
fn call_workflow_unset_input_gets_the_child_default() {
    let runner = DeclaringRunner::new(scope_default_auto());
    run_call(&runner, &[("scope", "{{review_scope}}")], &[]);
    let seen = runner.only();
    assert!(!seen.passed.contains_key("scope"), "{seen:?}");
    assert_eq!(seen.filled.unwrap()["scope"], "auto");
}

#[test]
fn call_workflow_unset_optional_input_has_no_value() {
    let runner = DeclaringRunner::new(scope_optional());
    run_call(&runner, &[("scope", "{{review_scope}}")], &[]);
    let seen = runner.only();
    assert!(!seen.filled.unwrap().contains_key("scope"));
}

#[test]
fn call_workflow_unset_boolean_input_is_false() {
    let runner = DeclaringRunner::new(scope_boolean());
    run_call(&runner, &[("scope", "{{review_scope}}")], &[]);
    assert_eq!(runner.only().filled.unwrap()["scope"], "false");
}

#[test]
fn call_workflow_unset_required_input_fails_the_step() {
    let runner = DeclaringRunner::new(scope_required());
    let (persistence, run_id) = run_call(&runner, &[("scope", "{{review_scope}}")], &[]);
    assert_eq!(runner.only().filled, Err(REQUIRED_ERROR.to_string()));
    let steps = persistence.get_steps(&run_id).unwrap();
    let step = steps
        .iter()
        .find(|s| s.step_name == "workflow:review-pr")
        .expect("the call workflow step row");
    assert_eq!(step.status, WorkflowStepStatus::Failed);
    let error = step.step_error.as_deref().unwrap_or_default();
    assert!(error.contains(REQUIRED_ERROR), "{error}");
}

#[test]
fn call_workflow_placeholder_with_text_around_it_becomes_empty() {
    let runner = DeclaringRunner::new(scope_optional());
    run_call(&runner, &[("note", "for {{review_scope}}")], &[]);
    let seen = runner.only();
    assert_eq!(seen.passed["note"], "for ");
    assert!(seen.unset.is_empty(), "{seen:?}");
}

// ---------------------------------------------------------------------------
// foreach: the same rows, with a missing `item.<key>` and a missing parent variable
// ---------------------------------------------------------------------------

/// The two ways a foreach input can lack a value: an item key and a parent variable.
const FOREACH_CASES: [(&str, &str); 2] = [
    ("{{item.missing}}", "item.missing"),
    ("{{review_scope}}", "review_scope"),
];

#[test]
fn foreach_unset_input_gets_the_child_default() {
    for (value, variable) in FOREACH_CASES {
        let runner = DeclaringRunner::new(scope_default_auto());
        run_foreach(&runner, &[("scope", value)], &[], &[]);
        let seen = runner.only();
        assert!(!seen.passed.contains_key("scope"), "{seen:?}");
        assert_eq!(seen.unset, vec![unset("scope", variable)]);
        assert_eq!(seen.filled.unwrap()["scope"], "auto", "{value}");
    }
}

#[test]
fn foreach_unset_optional_input_has_no_value() {
    for (value, _) in FOREACH_CASES {
        let runner = DeclaringRunner::new(scope_optional());
        run_foreach(&runner, &[("scope", value)], &[], &[]);
        assert!(
            !runner.only().filled.unwrap().contains_key("scope"),
            "{value}"
        );
    }
}

#[test]
fn foreach_unset_boolean_input_is_false() {
    for (value, _) in FOREACH_CASES {
        let runner = DeclaringRunner::new(scope_boolean());
        run_foreach(&runner, &[("scope", value)], &[], &[]);
        assert_eq!(runner.only().filled.unwrap()["scope"], "false", "{value}");
    }
}

#[test]
fn foreach_unset_required_input_fails_the_item() {
    for (value, variable) in FOREACH_CASES {
        let runner = DeclaringRunner::new(scope_required());
        run_foreach(&runner, &[("scope", value)], &[], &[]);
        assert_eq!(
            runner.only().filled,
            Err(format!(
                "child workflow 'review-pr': required input 'scope' has no value: {{{{{variable}}}}} is not set in the parent"
            ))
        );
    }
}

#[test]
fn foreach_placeholder_with_text_around_it_becomes_empty() {
    for (value, _) in FOREACH_CASES {
        let runner = DeclaringRunner::new(scope_optional());
        let note = format!("for {value}");
        run_foreach(&runner, &[("note", note.as_str())], &[], &[]);
        let seen = runner.only();
        assert_eq!(seen.passed["note"], "for ", "{value}");
        assert!(seen.unset.is_empty(), "{seen:?}");
    }
}

// ---------------------------------------------------------------------------
// Values, unset_inputs and non-placeholder text
// ---------------------------------------------------------------------------

#[test]
fn a_variable_set_to_empty_text_reaches_the_child_as_empty_text() {
    let runner = DeclaringRunner::new(scope_default_auto());
    run_call(
        &runner,
        &[("scope", "{{review_scope}}")],
        &[("review_scope", "")],
    );
    let seen = runner.only();
    assert_eq!(seen.passed["scope"], "");
    assert!(seen.unset.is_empty(), "{seen:?}");
    // A value, so the child's default doesn't replace it.
    assert_eq!(seen.filled.unwrap()["scope"], "");

    let runner = DeclaringRunner::new(scope_default_auto());
    run_foreach(
        &runner,
        &[("scope", "{{item.blank}}")],
        &[],
        &[("blank", "")],
    );
    let seen = runner.only();
    assert_eq!(seen.passed["scope"], "");
    assert!(seen.unset.is_empty(), "{seen:?}");
}

#[test]
fn a_value_containing_a_placeholder_reaches_the_child_unchanged() {
    for x in [None, Some("set")] {
        let mut vars = vec![("report", "quoted {{x}} here")];
        if let Some(v) = x {
            vars.push(("x", v));
        }
        let runner = DeclaringRunner::new(scope_optional());
        run_call(&runner, &[("report", "{{report}}")], &vars);
        assert_eq!(runner.only().passed["report"], "quoted {{x}} here", "{x:?}");

        let runner = DeclaringRunner::new(scope_optional());
        run_foreach(
            &runner,
            &[("report", "{{item.report}}")],
            &vars[1..],
            &[("report", "{{x}}")],
        );
        assert_eq!(runner.only().passed["report"], "{{x}}", "{x:?}");
    }
}

#[test]
fn unset_inputs_lists_each_left_out_input_with_its_variable() {
    let runner = DeclaringRunner::new(scope_optional());
    run_call(
        &runner,
        &[
            ("scope", "{{review_scope}}"),
            ("base", "{{ base_branch }}"),
            ("set", "{{known}}"),
            ("note", "for {{review_scope}}"),
        ],
        &[("known", "yes")],
    );
    let seen = runner.only();
    assert_eq!(
        seen.unset,
        vec![unset("base", "base_branch"), unset("scope", "review_scope")]
    );
    assert_eq!(seen.passed, pairs(&[("set", "yes"), ("note", "for ")]));

    let runner = DeclaringRunner::new(scope_optional());
    run_foreach(
        &runner,
        &[("a", "{{item.missing}}"), ("b", "{{review_scope}}")],
        &[],
        &[],
    );
    assert_eq!(
        runner.only().unset,
        vec![unset("a", "item.missing"), unset("b", "review_scope")]
    );
}

#[test]
fn text_that_is_not_a_placeholder_is_kept() {
    let runner = DeclaringRunner::new(scope_optional());
    run_call(&runner, &[("dots", "{{...}}"), ("lone", "{{")], &[]);
    let seen = runner.only();
    assert_eq!(seen.passed, pairs(&[("dots", "{{...}}"), ("lone", "{{")]));
    assert!(seen.unset.is_empty(), "{seen:?}");
}
