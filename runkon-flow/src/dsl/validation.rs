use std::collections::HashSet;
use std::fmt;

use super::types::{Condition, InputType, OnChildFail, ScriptNode, WorkflowDef, WorkflowNode};
use crate::traits::item_provider::ItemProviderRegistry;

// ---------------------------------------------------------------------------
// Semantic validation
// ---------------------------------------------------------------------------

/// A single semantic validation error found during static analysis of a workflow.
#[derive(Debug, Clone)]
pub struct ValidationError {
    pub message: String,
    pub hint: Option<String>,
    /// The name of the step the error is about (a call's step key, or the name of a
    /// `call workflow`, gate, `foreach` or script step). `None` when the error is about
    /// the workflow as a whole, or about a block with no name of its own (a loop, a
    /// condition, a `stop`).
    pub step: Option<String>,
}

impl ValidationError {
    /// An error with this message, no hint and no step.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            hint: None,
            step: None,
        }
    }

    /// Set the hint shown after the message.
    pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    /// Set the name of the step the error is about.
    pub fn at_step(mut self, step: impl Into<String>) -> Self {
        self.step = Some(step.into());
        self
    }
}

impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.hint {
            Some(h) => write!(f, "{} (hint: {h})", self.message),
            None => write!(f, "{}", self.message),
        }
    }
}

/// Why a workflow loader failed, so validation can tell "no such workflow" (fine for an
/// `optional = true` call) from a workflow that exists but can't be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowLoadError {
    /// No definition of the workflow was found in any search root.
    NotFound(String),
    /// A definition exists (or the name is unusable) but loading it failed: a parse
    /// error, a symlink escaping its root, an invalid name or an I/O error.
    Invalid(String),
}

impl fmt::Display for WorkflowLoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(m) | Self::Invalid(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for WorkflowLoadError {}

impl From<String> for WorkflowLoadError {
    fn from(message: String) -> Self {
        Self::Invalid(message)
    }
}

impl From<crate::engine_error::EngineError> for WorkflowLoadError {
    fn from(e: crate::engine_error::EngineError) -> Self {
        match e {
            crate::engine_error::EngineError::WorkflowNotFound(_) => Self::NotFound(e.to_string()),
            other => Self::Invalid(other.to_string()),
        }
    }
}

impl From<WorkflowLoadError> for String {
    fn from(e: WorkflowLoadError) -> Self {
        e.to_string()
    }
}

/// The result of running `validate_workflow_semantics`.
#[derive(Debug, Default)]
pub struct ValidationReport {
    pub errors: Vec<ValidationError>,
    pub warnings: Vec<String>,
    /// Informational notes that don't fail validation, such as `optional = true` targets
    /// that were not found and will be skipped.
    pub info: Vec<String>,
}

/// What a `call` names: an agent (an `ActionExecutor`) or a workflow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CallTarget {
    Agent,
    Workflow,
}

/// Report a call whose target was not found. This is the one place the `optional = true`
/// rule lives, so [`validate_workflow_semantics`] and `FlowEngine::validate_report_with`
/// can't disagree on it: an optional call is skipped at run time, so it gets an info note
/// (a misspelt hook stays visible); any other call gets `required_error`.
pub(crate) fn report_missing_target(
    report: &mut ValidationReport,
    target: CallTarget,
    name: &str,
    optional: bool,
    required_error: impl FnOnce() -> ValidationError,
) {
    if optional {
        let kind = match target {
            CallTarget::Agent => "agent",
            CallTarget::Workflow => "workflow",
        };
        report.info.push(format!(
            "optional {kind} '{name}' not found; the call will be skipped"
        ));
    } else {
        report.errors.push(required_error());
    }
}

impl ValidationReport {
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }
}

/// Context supplied by the host to parameterise semantic validation.
pub struct ValidationContext<'a> {
    /// Registry of registered item providers — used to validate `foreach` nodes.
    pub registry: &'a ItemProviderRegistry,
    /// Valid target labels for workflows. Empty slice means target validation is skipped.
    pub valid_targets: &'a [&'a str],
    /// Reports whether an agent definition exists, for `optional = true` calls.
    /// `Ok(false)` is reported as info; `Err` is a validation error. `None` skips the
    /// check, and nothing is reported.
    #[allow(clippy::type_complexity)]
    pub agent_exists: Option<&'a dyn Fn(&str) -> Result<bool, String>>,
}

pub fn validate_workflow_semantics<F>(
    def: &WorkflowDef,
    loader: &F,
    ctx: &ValidationContext<'_>,
) -> ValidationReport
where
    F: Fn(&str) -> std::result::Result<WorkflowDef, WorkflowLoadError>,
{
    let mut report = ValidationReport::default();
    let mut produced: HashSet<String> = HashSet::new();

    let bool_inputs: HashSet<String> = def
        .inputs
        .iter()
        .filter(|i| i.input_type == InputType::Boolean)
        .map(|i| i.name.clone())
        .collect();

    validate_nodes(
        &def.body,
        &mut produced,
        &mut report,
        loader,
        &bool_inputs,
        ctx,
    );

    let mut always_produced = produced.clone();
    validate_nodes(
        &def.always,
        &mut always_produced,
        &mut report,
        loader,
        &bool_inputs,
        ctx,
    );

    validate_stop_nodes(&def.body, false, &mut report.errors);
    validate_stop_nodes(&def.always, true, &mut report.errors);

    let declared_inputs: HashSet<&str> = def.inputs.iter().map(|i| i.name.as_str()).collect();
    validate_loop_cost_ceilings(&def.body, &declared_inputs, &mut report.errors);
    validate_loop_cost_ceilings(&def.always, &declared_inputs, &mut report.errors);

    if !ctx.valid_targets.is_empty() {
        for target in &def.targets {
            if !ctx.valid_targets.contains(&target.as_str()) {
                report.errors.push(
                    ValidationError::new(format!(
                        "Unknown target '{}' in workflow '{}'. Valid targets: {}",
                        target,
                        def.name,
                        ctx.valid_targets.join(", ")
                    ))
                    .with_hint(format!(
                        "Change '{}' to one of: {}",
                        target,
                        ctx.valid_targets.join(", ")
                    )),
                );
            }
        }
    }

    report
}

fn validate_nodes<F>(
    nodes: &[WorkflowNode],
    produced: &mut HashSet<String>,
    report: &mut ValidationReport,
    loader: &F,
    bool_inputs: &HashSet<String>,
    ctx: &ValidationContext<'_>,
) where
    F: Fn(&str) -> std::result::Result<WorkflowDef, WorkflowLoadError>,
{
    for node in nodes {
        match node {
            WorkflowNode::Call(n) => {
                // Only optional agents are checked here: a host reports missing required
                // agents itself (its "Missing agent definitions" check).
                if n.optional {
                    if let Some(agent_exists) = ctx.agent_exists {
                        let name = n.agent.label();
                        match agent_exists(name) {
                            Ok(true) => {}
                            Ok(false) => report_missing_target(
                                report,
                                CallTarget::Agent,
                                name,
                                n.optional,
                                || {
                                    ValidationError::new(format!("Agent '{name}' not found"))
                                        .at_step(n.agent.step_key())
                                },
                            ),
                            Err(e) => report.errors.push(
                                ValidationError::new(format!(
                                    "Could not check optional agent '{}': {e}",
                                    n.agent.label()
                                ))
                                .at_step(n.agent.step_key()),
                            ),
                        }
                    }
                }
                produced.insert(n.agent.step_key());
            }
            WorkflowNode::CallWorkflow(n) => {
                match loader(&n.workflow) {
                    Ok(sub_def) => {
                        for input_decl in &sub_def.inputs {
                            if input_decl.required && !n.inputs.contains_key(&input_decl.name) {
                                report.errors.push(ValidationError::new(format!(
                                    "Sub-workflow '{}' requires input '{}' but it was not provided at the call site",
                                    n.workflow, input_decl.name
                                ))
                                    .at_step(&n.workflow));
                            }
                        }

                        for sub_node in &sub_def.body {
                            for key in node_step_keys(sub_node) {
                                produced.insert(key);
                            }
                        }
                    }
                    Err(e) => {
                        let load_error = || {
                            ValidationError::new(format!(
                                "Sub-workflow '{}' could not be loaded: {}",
                                n.workflow, e
                            ))
                            .at_step(&n.workflow)
                        };
                        if matches!(e, WorkflowLoadError::NotFound(_)) {
                            report_missing_target(
                                report,
                                CallTarget::Workflow,
                                &n.workflow,
                                n.optional,
                                load_error,
                            );
                        } else {
                            report.errors.push(load_error());
                        }
                    }
                }
                produced.insert(n.workflow.clone());
            }
            WorkflowNode::Parallel(n) => {
                for (step_name, _marker) in n.call_if.values() {
                    check_condition_reachable(step_name, produced, &mut report.errors);
                }
                for call in &n.calls {
                    produced.insert(call.step_key());
                }
            }
            WorkflowNode::If(n) => {
                validate_conditional_branch(
                    &n.condition,
                    &n.body,
                    produced,
                    report,
                    loader,
                    bool_inputs,
                    ctx,
                );
            }
            WorkflowNode::Unless(n) => {
                validate_conditional_branch(
                    &n.condition,
                    &n.body,
                    produced,
                    report,
                    loader,
                    bool_inputs,
                    ctx,
                );
            }
            WorkflowNode::While(n) => {
                check_condition_reachable(&n.step, produced, &mut report.errors);
                let mut body_produced = produced.clone();
                validate_nodes(
                    &n.body,
                    &mut body_produced,
                    report,
                    loader,
                    bool_inputs,
                    ctx,
                );
                produced.extend(body_produced);
            }
            WorkflowNode::DoWhile(n) => {
                validate_nodes(&n.body, produced, report, loader, bool_inputs, ctx);
                check_condition_reachable(&n.step, produced, &mut report.errors);
            }
            WorkflowNode::Do(n) => {
                validate_nodes(&n.body, produced, report, loader, bool_inputs, ctx);
            }
            WorkflowNode::Gate(n) => {
                // A gate that can continue after a rejection sets the `rejected` marker, so
                // later conditions may test it.
                if n.on_reject == super::types::OnReject::Continue {
                    // The parser refuses this too; a definition built in code skips it.
                    if !n.gate_type.accepts_on_reject_continue() {
                        report.errors.push(ValidationError::new(format!(
                            "Gate '{}' has `on_reject = continue`, which is valid only on {} gates, not {}",
                            n.name,
                            super::types::GateKind::on_reject_continue_kinds(),
                            n.gate_type
                        ))
                            .with_hint("Remove `on_reject`, or use a human_approval or human_review gate")
                            .at_step(&n.name));
                    }
                    produced.insert(n.name.clone());
                }
                if n.gate_type == super::types::GateKind::Quality && n.quality_gate.is_none() {
                    report.errors.push(ValidationError::new(format!(
                        "Quality gate '{}' is missing required `source` and `threshold` fields",
                        n.name
                    ))
                        .with_hint("Add `source = \"step_name\"` and `threshold = 70` to configure the quality gate")
                        .at_step(&n.name));
                }
                if let Some(source) = n.quality_gate.as_ref().map(|qg| &qg.source) {
                    if !produced.contains(source.as_str()) {
                        report.errors.push(ValidationError::new(format!(
                            "Quality gate '{}' references source step '{}' which has not been produced at this point in the workflow",
                            n.name, source
                        ))
                            .with_hint(format!(
                            "Ensure a call or script step named '{}' appears before this gate",
                            source
                        ))
                            .at_step(&n.name));
                    }
                }
            }
            WorkflowNode::Script(n) => {
                produced.insert(n.name.clone());
            }
            WorkflowNode::Always(n) => {
                validate_nodes(&n.body, produced, report, loader, bool_inputs, ctx);
            }
            WorkflowNode::ForEach(n) => {
                validate_foreach_node(n, &mut report.errors, &mut report.warnings, loader, ctx);
                produced.insert(format!("foreach:{}", n.name));
            }
            // Checked by `validate_stop_nodes`, which knows whether it is inside `always`.
            WorkflowNode::Stop(_) => {}
        }
    }
}

fn validate_foreach_node<F>(
    n: &super::types::ForEachNode,
    errors: &mut Vec<ValidationError>,
    warnings: &mut Vec<String>,
    loader: &F,
    ctx: &ValidationContext<'_>,
) where
    F: Fn(&str) -> std::result::Result<WorkflowDef, WorkflowLoadError>,
{
    match loader(&n.workflow) {
        Ok(child_def) => {
            for input_decl in &child_def.inputs {
                if input_decl.required && !n.inputs.contains_key(&input_decl.name) {
                    errors.push(
                        ValidationError::new(format!(
                            "foreach '{}': child workflow '{}' requires input '{}' \
                         but it is not in the inputs map",
                            n.name, n.workflow, input_decl.name
                        ))
                        .with_hint(format!(
                            "Add `{} = \"{{{{item.*}}}}\"` or a literal value to the inputs block",
                            input_decl.name
                        ))
                        .at_step(&n.name),
                    );
                }
            }
        }
        Err(e) => {
            errors.push(
                ValidationError::new(format!(
                    "foreach '{}': child workflow '{}' could not be loaded: {}",
                    n.name, n.workflow, e
                ))
                .at_step(&n.name),
            );
        }
    }

    let provider = match ctx.registry.get(&n.over) {
        Some(p) => p,
        None => {
            errors.push(
                ValidationError::new(format!(
                "foreach '{}': unknown provider '{}' — no ItemProvider registered for this name",
                n.name, n.over
            ))
                .at_step(&n.name),
            );
            return;
        }
    };

    // Scope validation
    if let Err(e) = provider.parse_scope(n.scope.as_ref()) {
        errors.push(ValidationError::new(format!("foreach '{}': {e}", n.name)).at_step(&n.name));
    }

    // Scope warnings (e.g. worktrees with no scope falls back to context)
    for w in provider.scope_warnings(n.scope.as_ref()) {
        warnings.push(format!("foreach '{}': {w}", n.name));
    }

    // Ordered check
    if n.ordered && !provider.supports_ordered() {
        let ordered_names: Vec<String> = ctx
            .registry
            .iter()
            .filter(|p| p.supports_ordered())
            .map(|p| p.name().to_string())
            .collect();
        let hint = if ordered_names.is_empty() {
            "Remove `ordered = true`".to_string()
        } else {
            format!(
                "Remove `ordered = true` or change `over` to one of: {}",
                ordered_names.join(", ")
            )
        };
        errors.push(
            ValidationError::new(format!(
                "foreach '{}': ordered = true is not supported by provider '{}'",
                n.name, n.over
            ))
            .with_hint(hint)
            .at_step(&n.name),
        );
    }

    if n.on_child_fail == OnChildFail::SkipDependents && !n.ordered {
        errors.push(
            ValidationError::new(format!(
            "foreach '{}': on_child_fail = skip_dependents has no effect without ordered = true",
            n.name
        ))
            .with_hint("Add `ordered = true` or change on_child_fail to `continue` or `halt`")
            .at_step(&n.name),
        );
    }

    // Filter requirements
    if provider.requires_filter() && n.filter.is_empty() {
        errors.push(
            ValidationError::new(format!(
                "foreach '{}': `filter` is required when over = {}",
                n.name, n.over
            ))
            .with_hint("Add `filter = { status = \"failed\" }` (or another terminal status)")
            .at_step(&n.name),
        );
    }

    if !n.filter.is_empty() {
        if let Err(e) = provider.validate_filter(&n.filter) {
            errors
                .push(ValidationError::new(format!("foreach '{}': {e}", n.name)).at_step(&n.name));
        }
    }
}

/// Check `stop` statements: the reason must not be empty, and `stop` is not allowed
/// inside `always` (the run is already ending there).
fn validate_stop_nodes(nodes: &[WorkflowNode], in_always: bool, errors: &mut Vec<ValidationError>) {
    for node in nodes {
        match node {
            WorkflowNode::Stop(n) => {
                if in_always {
                    errors.push(
                        ValidationError::new(format!(
                            "`stop \"{}\"` is not allowed inside `always`",
                            n.reason
                        ))
                        .with_hint(
                            "move the `stop` into the workflow body; `always` runs after the \
                             run has already ended",
                        ),
                    );
                }
                if n.reason.trim().is_empty() {
                    errors.push(
                        ValidationError::new("`stop` has an empty reason")
                            .with_hint("give the reason the run stops, e.g. stop \"PR not ready\""),
                    );
                }
            }
            WorkflowNode::Always(n) => validate_stop_nodes(&n.body, true, errors),
            _ => {
                if let Some(body) = node.body() {
                    validate_stop_nodes(body, in_always, errors);
                }
            }
        }
    }
}

/// Check every loop's `max_cost_usd` (#257): a template may reference only declared
/// inputs, and a literal must be a number above 0. The parser checks literals too; a
/// definition built in code skips it.
fn validate_loop_cost_ceilings(
    nodes: &[WorkflowNode],
    declared_inputs: &HashSet<&str>,
    errors: &mut Vec<ValidationError>,
) {
    for node in nodes {
        let (step, marker, ceiling, on_max_cost) = match node {
            WorkflowNode::While(n) => (&n.step, &n.marker, &n.max_cost_usd, &n.on_max_cost),
            WorkflowNode::DoWhile(n) => (&n.step, &n.marker, &n.max_cost_usd, &n.on_max_cost),
            _ => {
                if let Some(body) = node.body() {
                    validate_loop_cost_ceilings(body, declared_inputs, errors);
                }
                continue;
            }
        };
        match ceiling.as_deref() {
            None if on_max_cost.is_some() => errors.push(
                ValidationError::new(format!(
                    "Loop {step}.{marker} has `on_max_cost` but no `max_cost_usd`"
                ))
                .with_hint("Add `max_cost_usd`, or remove `on_max_cost`"),
            ),
            None => {}
            Some(raw) if super::types::is_cost_template(raw) => {
                for var in crate::prompt_builder::placeholder_names(raw) {
                    if !declared_inputs.contains(var) {
                        errors.push(
                            ValidationError::new(format!(
                                "Loop {step}.{marker}: `max_cost_usd` references '{{{{{var}}}}}', \
                             which is not a declared input"
                            ))
                            .with_hint(format!("Declare it in the workflow inputs block: `{var}`")),
                        );
                    }
                }
            }
            Some(raw) => {
                if let Err(e) = super::types::parse_cost_ceiling(raw) {
                    errors.push(ValidationError::new(format!("Loop {step}.{marker}: {e}")));
                }
            }
        }
        if let Some(body) = node.body() {
            validate_loop_cost_ceilings(body, declared_inputs, errors);
        }
    }
}

fn node_step_keys(node: &WorkflowNode) -> Vec<String> {
    match node {
        WorkflowNode::Call(n) => vec![n.agent.step_key()],
        WorkflowNode::CallWorkflow(n) => vec![n.workflow.clone()],
        WorkflowNode::Script(n) => vec![n.name.clone()],
        WorkflowNode::Parallel(n) => n.calls.iter().map(|c| c.step_key()).collect(),
        WorkflowNode::ForEach(n) => vec![format!("foreach:{}", n.name)],
        _ => vec![],
    }
}

fn check_condition_reachable(
    step: &str,
    produced: &HashSet<String>,
    errors: &mut Vec<ValidationError>,
) {
    if !produced.contains(step) {
        errors.push(ValidationError::new(format!(
            "Condition references step '{}' which has not been produced at this point in the workflow",
            step
        )));
    }
}

fn check_bool_input_declared(
    input: &str,
    bool_inputs: &HashSet<String>,
    errors: &mut Vec<ValidationError>,
) {
    if !bool_inputs.contains(input) {
        errors.push(
            ValidationError::new(format!(
                "Condition references '{}' which is not a declared boolean input",
                input
            ))
            .with_hint(format!(
                "Declare it in the workflow inputs block: `{} boolean`",
                input
            )),
        );
    }
}

fn validate_conditional_branch<F>(
    condition: &Condition,
    body: &[WorkflowNode],
    produced: &mut HashSet<String>,
    report: &mut ValidationReport,
    loader: &F,
    bool_inputs: &HashSet<String>,
    ctx: &ValidationContext<'_>,
) where
    F: Fn(&str) -> std::result::Result<WorkflowDef, WorkflowLoadError>,
{
    match condition {
        Condition::StepMarker { step, .. } => {
            check_condition_reachable(step, produced, &mut report.errors);
        }
        Condition::BoolInput { input } => {
            check_bool_input_declared(input, bool_inputs, &mut report.errors);
        }
    }
    let mut branch_produced = produced.clone();
    validate_nodes(body, &mut branch_produced, report, loader, bool_inputs, ctx);
    produced.extend(branch_produced);
}

// ---------------------------------------------------------------------------
// Script step validation
// ---------------------------------------------------------------------------

/// Check that each script step's `run` resolves through `path_resolver`, and on unix
/// that the file is executable. Templated `run` values are skipped. The resolver's `Err`
/// is reported as the whole message, after the step's name.
///
/// Deprecated: call [`check_script_steps`] with
/// [`make_layered_script_lookup`](crate::dsl::make_layered_script_lookup) instead. They
/// follow the run's rules for shell commands and report the file and layer each step runs.
#[deprecated(
    since = "0.25.0",
    note = "use check_script_steps with make_layered_script_lookup, which follow the run's rules for shell commands and report the file and layer each step runs"
)]
pub fn validate_script_steps<F>(def: &WorkflowDef, path_resolver: &F) -> Vec<ValidationError>
where
    F: Fn(&str) -> Result<std::path::PathBuf, String>,
{
    let mut errors = Vec::new();
    let nodes: Vec<&ScriptNode> = collect_script_nodes(&def.body)
        .into_iter()
        .chain(collect_script_nodes(&def.always))
        .collect();

    for node in nodes {
        let run = &node.run;

        if run.contains("{{") {
            continue;
        }

        match path_resolver(run) {
            Err(message) => {
                errors.push(
                    ValidationError::new(format!("Script step '{}': {message}", node.name))
                        .at_step(&node.name),
                );
            }
            Ok(resolved) => {
                #[cfg(unix)]
                if let Some(err) = check_script_unix_permissions(&node.name, &resolved) {
                    errors.push(err);
                }
                #[cfg(not(unix))]
                {
                    let _ = resolved;
                }
            }
        }
    }

    errors
}

/// The file a script step will run, as [`check_script_steps`] found it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScriptStepTarget {
    /// The step's name.
    pub step: String,
    /// The step's `run` as written.
    pub run: String,
    /// The canonical path of the file the step will run.
    pub file: std::path::PathBuf,
    /// The layer the file was found in.
    pub layer: crate::dsl::ScriptLayer,
}

/// What [`check_script_steps`] found: the errors, and the file each step will run.
#[derive(Debug, Clone, Default)]
pub struct ScriptStepReport {
    /// A script name with no match, with two matches in one folder, or naming a file that
    /// can't be used or isn't executable (unix).
    pub errors: Vec<ValidationError>,
    /// One entry per script step that runs a file that was found, in step order. A shell
    /// command has none.
    pub targets: Vec<ScriptStepTarget>,
}

impl ScriptStepReport {
    /// Whether no step has an error.
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }
}

/// Look up each script step's `run` with `lookup` (built by
/// [`make_layered_script_lookup`](crate::dsl::make_layered_script_lookup) for the run's
/// layers), and report the file and layer each step will run, a script name with no match
/// or with two matches in one folder, and on unix a file that isn't executable. A `run`
/// the lookup leaves to the shell (`Ok(None)`) is neither an error nor a target.
/// Templated `run` values are skipped, as they are only known at run time.
pub fn check_script_steps<F>(def: &WorkflowDef, lookup: &F) -> ScriptStepReport
where
    F: Fn(&str) -> Result<Option<crate::dsl::ResolvedScript>, crate::dsl::ScriptLookupError>,
{
    let mut report = ScriptStepReport::default();
    let nodes: Vec<&ScriptNode> = collect_script_nodes(&def.body)
        .into_iter()
        .chain(collect_script_nodes(&def.always))
        .collect();

    for node in nodes {
        let run = &node.run;
        if run.contains("{{") {
            continue;
        }
        match lookup(run) {
            Err(e) => report.errors.push(
                ValidationError::new(format!("Script step '{}': {e}", node.name))
                    .at_step(&node.name),
            ),
            Ok(None) => {}
            Ok(Some(resolved)) => {
                #[cfg(unix)]
                if let Some(err) = check_script_unix_permissions(&node.name, &resolved.path) {
                    report.errors.push(err);
                }
                report.targets.push(ScriptStepTarget {
                    step: node.name.clone(),
                    run: run.clone(),
                    file: resolved.path,
                    layer: resolved.layer,
                });
            }
        }
    }

    report
}

#[cfg(unix)]
fn check_script_unix_permissions(
    step_name: &str,
    resolved: &std::path::Path,
) -> Option<ValidationError> {
    use std::os::unix::fs::PermissionsExt;
    match std::fs::metadata(resolved) {
        Err(e) => Some(
            ValidationError::new(format!(
                "Script step '{}': could not read metadata for '{}': {}",
                step_name,
                resolved.display(),
                e,
            ))
            .at_step(step_name),
        ),
        Ok(meta) => {
            let mode = meta.permissions().mode();
            if mode & 0o111 == 0 {
                Some(
                    ValidationError::new(format!(
                        "Script step '{}': '{}' is not executable (mode {:04o})",
                        step_name,
                        resolved.display(),
                        mode & 0o777,
                    ))
                    .with_hint(format!("Run: chmod +x {}", resolved.display()))
                    .at_step(step_name),
                )
            } else {
                None
            }
        }
    }
}

pub(crate) fn collect_script_nodes(nodes: &[WorkflowNode]) -> Vec<&ScriptNode> {
    let mut out = Vec::new();
    for node in nodes {
        match node {
            WorkflowNode::Script(s) => out.push(s),
            WorkflowNode::If(n) => out.extend(collect_script_nodes(&n.body)),
            WorkflowNode::Unless(n) => out.extend(collect_script_nodes(&n.body)),
            WorkflowNode::While(n) => out.extend(collect_script_nodes(&n.body)),
            WorkflowNode::DoWhile(n) => out.extend(collect_script_nodes(&n.body)),
            WorkflowNode::Do(n) => out.extend(collect_script_nodes(&n.body)),
            WorkflowNode::Always(n) => out.extend(collect_script_nodes(&n.body)),
            WorkflowNode::Call(_)
            | WorkflowNode::CallWorkflow(_)
            | WorkflowNode::Gate(_)
            | WorkflowNode::Parallel(_)
            | WorkflowNode::ForEach(_)
            | WorkflowNode::Stop(_) => {}
        }
    }
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn engine_error_converts_to_workflow_load_error() {
        use super::WorkflowLoadError;
        use crate::engine_error::EngineError;
        let nf = WorkflowLoadError::from(EngineError::WorkflowNotFound("x".into()));
        assert!(matches!(nf, WorkflowLoadError::NotFound(_)), "{nf:?}");
        let inv = WorkflowLoadError::from(EngineError::Workflow("boom".into()));
        assert!(matches!(inv, WorkflowLoadError::Invalid(_)), "{inv:?}");
    }

    use std::any::Any;
    use std::collections::HashMap;

    #[allow(deprecated)]
    use super::validate_script_steps;
    use super::{validate_workflow_semantics, ValidationContext};
    use crate::dsl::parse_workflow_str;
    use crate::engine_error::EngineError;
    use crate::traits::item_provider::{
        FanOutItem, ItemProvider, ItemProviderRegistry, ProviderInfo,
    };
    use crate::traits::run_context::RunContext;

    fn no_loader(name: &str) -> Result<crate::dsl::WorkflowDef, super::WorkflowLoadError> {
        Err(super::WorkflowLoadError::NotFound(format!(
            "sub-workflow '{}' not found",
            name
        )))
    }

    fn always_resolve_ok(run: &str) -> Result<std::path::PathBuf, String> {
        Ok(std::path::PathBuf::from(run))
    }

    fn always_resolve_err(run: &str) -> Result<std::path::PathBuf, String> {
        Err(format!("not found: {run}"))
    }

    const CONDUCTOR_TARGETS: &[&str] = &["worktree", "ticket", "repo", "pr", "workflow_run"];

    fn empty_ctx(registry: &ItemProviderRegistry) -> ValidationContext<'_> {
        ValidationContext {
            registry,
            valid_targets: CONDUCTOR_TARGETS,
            agent_exists: None,
        }
    }

    // ---- validate_workflow_semantics ----

    #[test]
    fn valid_simple_workflow_has_no_errors() {
        let src = r#"
workflow simple {
    call my_agent
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(
            report.is_ok(),
            "expected no errors, got: {:?}",
            report.errors
        );
    }

    #[test]
    fn stop_in_the_body_is_valid() {
        let src = r#"
workflow wf {
    call check
    if check.blocked { stop "blocked" }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let report = validate_workflow_semantics(&def, &no_loader, &empty_ctx(&registry));
        assert!(report.is_ok(), "{:?}", report.errors);
    }

    #[test]
    fn stop_inside_always_is_an_error() {
        let src = r#"
workflow wf {
    call check
    always {
        if check.blocked { stop "too late" }
    }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let report = validate_workflow_semantics(&def, &no_loader, &empty_ctx(&registry));
        assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
        assert!(
            report.errors[0]
                .message
                .contains("not allowed inside `always`"),
            "{}",
            report.errors[0].message
        );
    }

    #[test]
    fn stop_with_an_empty_reason_is_an_error() {
        let def = parse_workflow_str(r#"workflow wf { stop "  " }"#, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let report = validate_workflow_semantics(&def, &no_loader, &empty_ctx(&registry));
        assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
        assert!(report.errors[0].message.contains("empty reason"));
    }

    #[test]
    fn if_condition_referencing_unknown_step_is_an_error() {
        let src = r#"
workflow wf {
    if unknown_step.done {
        call another_agent
    }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(
            !report.is_ok(),
            "expected validation error for unknown step reference"
        );
        assert!(
            report
                .errors
                .iter()
                .any(|e| e.message.contains("unknown_step")),
            "error should mention the step name; errors: {:?}",
            report.errors
        );
    }

    #[test]
    fn if_condition_after_producing_step_is_ok() {
        let src = r#"
workflow wf {
    call step1
    if step1.done {
        call step2
    }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(
            report.is_ok(),
            "step1 is produced before the if, so no error expected; got: {:?}",
            report.errors
        );
    }

    #[test]
    fn bool_input_in_if_condition_without_declaration_is_an_error() {
        let src = r#"
workflow wf {
    if undeclared_flag {
        call agent
    }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(
            !report.is_ok(),
            "undeclared bool input should be flagged as an error"
        );
        assert!(
            report
                .errors
                .iter()
                .any(|e| e.message.contains("undeclared_flag")),
            "error should mention the input name; errors: {:?}",
            report.errors
        );
    }

    #[test]
    fn bool_input_declared_in_inputs_block_is_ok() {
        let src = r#"
workflow wf {
    inputs {
        run_extra boolean
    }
    if run_extra {
        call optional_agent
    }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(
            report.is_ok(),
            "declared boolean input in if condition should be valid; got: {:?}",
            report.errors
        );
    }

    #[test]
    fn invalid_target_produces_error() {
        let src = r#"
workflow wf {
    meta {
        targets = ["invalid_target"]
    }
    call agent
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(!report.is_ok(), "invalid target should produce an error");
        assert!(
            report
                .errors
                .iter()
                .any(|e| e.message.contains("invalid_target")),
            "error should mention the bad target; errors: {:?}",
            report.errors
        );
    }

    #[test]
    fn workflow_with_no_body_is_valid() {
        let src = r#"
workflow empty {
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(
            report.is_ok(),
            "empty workflow body should be valid; got: {:?}",
            report.errors
        );
    }

    // ---- validate_script_steps ----

    #[test]
    #[allow(deprecated)]
    fn script_with_template_variable_skips_path_check() {
        let src = r#"
workflow wf {
    script my_script {
        run = "{{scripts_dir}}/check.sh"
    }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        // Even though the resolver would fail, template variables bypass path checking
        let errors = validate_script_steps(&def, &always_resolve_err);
        assert!(
            errors.is_empty(),
            "script with template variable should skip path check; got: {:?}",
            errors
        );
    }

    #[test]
    #[allow(deprecated)]
    fn script_path_not_found_produces_error() {
        let src = r#"
workflow wf {
    script lint {
        run = "/nonexistent/script.sh"
    }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let errors = validate_script_steps(&def, &always_resolve_err);
        assert!(
            !errors.is_empty(),
            "missing script path should produce a validation error"
        );
        assert!(
            errors.iter().any(|e| e.message.contains("lint")),
            "error should mention the step name; errors: {:?}",
            errors
        );
    }

    #[test]
    #[allow(deprecated)]
    fn script_path_resolved_ok_has_no_errors() {
        let src = r#"
workflow wf {
    script check {
        run = "some_script.sh"
    }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        // On non-unix we can't check permissions, so resolution success → no errors
        #[cfg(not(unix))]
        {
            let errors = validate_script_steps(&def, &always_resolve_ok);
            assert!(
                errors.is_empty(),
                "successfully resolved script should produce no errors on non-unix; got: {:?}",
                errors
            );
        }
        // On unix the file must actually exist and be executable, so just verify
        // we don't panic and the error (if any) mentions the step.
        #[cfg(unix)]
        {
            let errors = validate_script_steps(&def, &always_resolve_ok);
            // The path we resolve (/some_script.sh) likely doesn't exist — the
            // important thing is that the function ran without panicking.
            let _ = errors;
        }
    }

    #[test]
    #[allow(deprecated)]
    fn workflow_with_multiple_scripts_checks_each() {
        let src = r#"
workflow wf {
    script step_a {
        run = "/missing/a.sh"
    }
    script step_b {
        run = "/missing/b.sh"
    }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let errors = validate_script_steps(&def, &always_resolve_err);
        assert_eq!(
            errors.len(),
            2,
            "each unresolvable script should generate one error; got: {:?}",
            errors
        );
    }

    // ---- check_script_steps ----

    fn script_wf(run: &str) -> crate::dsl::WorkflowDef {
        let src = format!(
            r#"
workflow wf {{
    script verify {{
        run = "{run}"
    }}
}}
"#
        );
        parse_workflow_str(&src, "test.wf").unwrap()
    }

    fn write_script(root: &std::path::Path, rel: &str) {
        let p = root.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, "#!/bin/sh\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    #[test]
    fn check_script_steps_reports_the_file_and_layer_a_step_runs() {
        use crate::dsl::{make_layered_script_lookup, ScriptLayer};
        let repo = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        write_script(base.path(), ".conductor/scripts/verify.py");
        let fb = crate::lookup::FallbackRoots::new([base.path()]).unwrap();
        let lookup = make_layered_script_lookup(
            repo.path(),
            repo.path(),
            &fb,
            std::path::Path::new(".conductor"),
            &crate::dsl::ScriptExtensions::default(),
        );
        let report = super::check_script_steps(&script_wf(".conductor/scripts/verify"), &lookup);
        assert!(report.is_ok(), "{:?}", report.errors);
        assert_eq!(report.targets.len(), 1);
        let target = &report.targets[0];
        assert_eq!(target.step, "verify");
        assert_eq!(target.run, ".conductor/scripts/verify");
        assert_eq!(target.layer, ScriptLayer::Fallback(0));
        assert_eq!(
            target.file,
            base.path()
                .join(".conductor/scripts/verify.py")
                .canonicalize()
                .unwrap()
        );
    }

    #[test]
    fn check_script_steps_reports_two_matches_naming_both() {
        use crate::dsl::make_layered_script_lookup;
        let repo = tempfile::tempdir().unwrap();
        write_script(repo.path(), "scripts/verify.sh");
        write_script(repo.path(), "scripts/verify.py");
        let fb = crate::lookup::FallbackRoots::default();
        let lookup = make_layered_script_lookup(
            repo.path(),
            repo.path(),
            &fb,
            std::path::Path::new(".conductor"),
            &crate::dsl::ScriptExtensions::default(),
        );
        let report = super::check_script_steps(&script_wf("scripts/verify"), &lookup);
        assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
        let msg = &report.errors[0].message;
        assert!(msg.contains("Script step 'verify'"), "{msg}");
        assert!(
            msg.contains("verify.sh") && msg.contains("verify.py"),
            "{msg}"
        );
        assert!(report.targets.is_empty());
    }

    #[test]
    fn check_script_steps_keeps_the_not_found_text() {
        use crate::dsl::make_layered_script_lookup;
        let repo = tempfile::tempdir().unwrap();
        let fb = crate::lookup::FallbackRoots::default();
        let lookup = make_layered_script_lookup(
            repo.path(),
            repo.path(),
            &fb,
            std::path::Path::new(".conductor"),
            &crate::dsl::ScriptExtensions::default(),
        );
        let report = super::check_script_steps(&script_wf("scripts/verify"), &lookup);
        assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
        let msg = &report.errors[0].message;
        assert!(
            msg.starts_with("Script step 'verify': 'scripts/verify' not found. Searched: "),
            "{msg}"
        );
        assert!(msg.contains("scripts/verify"), "{msg}");
    }

    #[test]
    fn check_script_steps_finds_an_extra_ending_only_with_it() {
        use crate::dsl::{make_layered_script_lookup, ScriptExtensions, ScriptLayer};
        let repo = tempfile::tempdir().unwrap();
        write_script(repo.path(), "scripts/x.kts");
        let fb = crate::lookup::FallbackRoots::default();
        let config = std::path::Path::new(".conductor");
        let kts = ScriptExtensions::with_extras(["kts"]).unwrap();
        let lookup = make_layered_script_lookup(repo.path(), repo.path(), &fb, config, &kts);
        let report = super::check_script_steps(&script_wf("scripts/x"), &lookup);
        assert!(report.is_ok(), "{:?}", report.errors);
        assert_eq!(report.targets.len(), 1);
        assert_eq!(report.targets[0].layer, ScriptLayer::Worktree);
        assert_eq!(
            report.targets[0].file,
            repo.path().join("scripts/x.kts").canonicalize().unwrap()
        );

        let lookup = make_layered_script_lookup(
            repo.path(),
            repo.path(),
            &fb,
            config,
            &ScriptExtensions::default(),
        );
        let report = super::check_script_steps(&script_wf("scripts/x"), &lookup);
        assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
        assert!(
            report.errors[0].message.contains("'scripts/x' not found"),
            "{}",
            report.errors[0].message
        );
        assert!(report.targets.is_empty());
    }

    #[test]
    fn check_script_steps_skips_templated_runs() {
        let report =
            super::check_script_steps(&script_wf("{{scripts_dir}}/check"), &|run: &str| {
                Err(crate::dsl::ScriptLookupError::NotFound {
                    run: run.to_string(),
                    searched: vec![],
                })
            });
        assert!(report.is_ok() && report.targets.is_empty());
    }

    #[test]
    fn check_script_steps_follows_the_run_for_shell_commands() {
        use crate::dsl::make_layered_script_lookup;
        let repo = tempfile::tempdir().unwrap();
        // Present in the worktree, but with no `/` the shell searches `PATH`.
        write_script(repo.path(), "make");
        write_script(repo.path(), "x.sh");
        let fb = crate::lookup::FallbackRoots::default();
        let lookup = make_layered_script_lookup(
            repo.path(),
            repo.path(),
            &fb,
            std::path::Path::new(".conductor"),
            &crate::dsl::ScriptExtensions::default(),
        );
        for run in ["make", "x.sh", "echo hi", "python3.11", "/nonexistent/tool"] {
            let report = super::check_script_steps(&script_wf(run), &lookup);
            assert!(report.is_ok(), "{run}: {:?}", report.errors);
            assert!(report.targets.is_empty(), "{run}: {:?}", report.targets);
        }
    }

    #[cfg(unix)]
    #[test]
    #[allow(deprecated)]
    fn validate_script_steps_reports_lookup_errors_as_they_are() {
        use crate::dsl::make_script_resolver;
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        write_script(root.path(), "scripts/two.sh");
        write_script(root.path(), "scripts/two.py");
        write_script(outside.path(), "evil.sh");
        std::os::unix::fs::symlink(
            outside.path().join("evil.sh"),
            root.path().join("scripts/out.sh"),
        )
        .unwrap();
        let resolver = make_script_resolver(vec![root.path().to_path_buf()]);
        for (run, expected) in [
            ("scripts/two", "matches more than one file"),
            ("scripts/out", "escapes the base directory"),
            ("/bin/sh", "absolute paths are not allowed"),
        ] {
            let errors = validate_script_steps(&script_wf(run), &resolver);
            assert_eq!(errors.len(), 1, "{run}: {errors:?}");
            let msg = &errors[0].message;
            assert!(msg.starts_with("Script step 'verify': "), "{msg}");
            assert!(msg.contains(expected), "{msg}");
            assert!(!msg.contains("not found"), "{msg}");
        }
        let errors = validate_script_steps(&script_wf("scripts/none"), &resolver);
        assert!(
            errors[0]
                .message
                .starts_with("Script step 'verify': 'scripts/none' not found. Searched: "),
            "{errors:?}"
        );
    }

    // ---- foreach validation ----

    struct BasicProvider {
        provider_name: &'static str,
        ordered: bool,
    }

    impl ItemProvider for BasicProvider {
        fn name(&self) -> &str {
            self.provider_name
        }

        fn supports_ordered(&self) -> bool {
            self.ordered
        }

        fn items(
            &self,
            _ctx: &dyn RunContext,
            _info: &ProviderInfo,
            _scope: Option<&dyn Any>,
            _filter: &HashMap<String, String>,
        ) -> Result<Vec<FanOutItem>, EngineError> {
            Ok(vec![])
        }
    }

    #[test]
    fn foreach_unregistered_provider_mentions_provider_name() {
        let src = r#"
workflow wf {
    foreach fan {
        over = unknown_provider
        max_parallel = 2
        workflow = child_wf
    }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(!report.is_ok(), "unregistered provider should fail");
        assert!(
            report
                .errors
                .iter()
                .any(|e| e.message.contains("unknown_provider")),
            "error should mention provider name; errors: {:?}",
            report.errors
        );
    }

    #[test]
    fn foreach_ordered_with_unsupporting_provider_is_error() {
        let src = r#"
workflow wf {
    foreach fan {
        over = simple_provider
        max_parallel = 2
        workflow = child_wf
        ordered = true
    }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let mut registry = ItemProviderRegistry::new();
        registry.register(BasicProvider {
            provider_name: "simple_provider",
            ordered: false,
        });
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(
            !report.is_ok(),
            "ordered=true with unsupporting provider should fail"
        );
        assert!(
            report.errors.iter().any(|e| e.message.contains("ordered")),
            "error should mention ordered; errors: {:?}",
            report.errors
        );
    }

    // ---- loop cost ceiling (#257) ----

    fn cost_report(inputs: &str, ceiling: &str) -> crate::dsl::ValidationReport {
        let src = format!(
            "workflow wf {{\n  inputs {{\n    {inputs}\n  }}\n  do {{\n    max_iterations = 3\n    max_cost_usd = \"{ceiling}\"\n    call review\n  }} while review.blocking\n}}\n"
        );
        let def = parse_workflow_str(&src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        validate_workflow_semantics(&def, &no_loader, &ctx)
    }

    #[test]
    fn max_cost_usd_template_on_a_declared_input_is_valid() {
        let report = cost_report("budget default = \"5\"", "{{budget}}");
        assert!(report.is_ok(), "{:?}", report.errors);
    }

    #[test]
    fn max_cost_usd_template_on_an_undeclared_input_is_an_error() {
        let report = cost_report("other required", "{{ budget }}");
        assert!(
            report.errors.iter().any(|e| e
                .message
                .contains("`max_cost_usd` references '{{budget}}', which is not a declared input")),
            "{:?}",
            report.errors
        );
    }

    #[test]
    fn invalid_max_cost_usd_on_a_code_built_loop_is_an_error() {
        use crate::dsl::{OnMaxIter, WhileNode, WorkflowNode};
        let src = "workflow wf {\n  call review\n}\n";
        let mut def = parse_workflow_str(src, "test.wf").unwrap();
        let mk = |ceiling: Option<&str>, on_max_cost: Option<OnMaxIter>| {
            WorkflowNode::While(WhileNode {
                step: "review".to_string(),
                marker: "blocking".to_string(),
                max_iterations: 3,
                stuck_after: None,
                on_max_iter: OnMaxIter::Fail,
                max_cost_usd: ceiling.map(str::to_string),
                on_max_cost,
                body: vec![],
            })
        };
        def.body.push(mk(Some("-2"), None));
        def.body.push(mk(None, Some(OnMaxIter::Continue)));
        def.body.push(mk(Some("4.5"), Some(OnMaxIter::Continue)));
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        let messages: Vec<&str> = report.errors.iter().map(|e| e.message.as_str()).collect();
        assert_eq!(messages.len(), 2, "{messages:?}");
        assert!(
            messages[0].contains("Invalid max_cost_usd: '-2'"),
            "{messages:?}"
        );
        assert!(messages[1].contains("no `max_cost_usd`"), "{messages:?}");
    }

    // ---- gate rejected marker ----

    fn gate_condition_report(on_reject: &str) -> crate::dsl::ValidationReport {
        let src = format!(
            r#"
workflow wf {{
    gate human_review {{
        prompt = "ok?"
        {on_reject}
    }}
    if human_review.rejected {{
        call fix
    }}
}}
"#
        );
        let def = parse_workflow_str(&src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        validate_workflow_semantics(&def, &no_loader, &ctx)
    }

    #[test]
    fn condition_on_gate_with_on_reject_continue_is_valid() {
        let report = gate_condition_report("on_reject = continue");
        assert!(report.is_ok(), "errors: {:?}", report.errors);
    }

    #[test]
    fn condition_on_gate_that_fails_when_rejected_is_an_error() {
        // Without on_reject = continue a rejection ends the run, so no later step can
        // see the gate's marker.
        for on_reject in ["", "on_reject = fail"] {
            let report = gate_condition_report(on_reject);
            assert!(!report.is_ok(), "{on_reject:?} should not validate");
        }
    }

    #[test]
    fn on_reject_continue_on_a_non_human_gate_is_an_error() {
        // A definition built in code, not parsed: validation must still refuse it.
        for gate_type in ["pr_checks", "pr_approval", crate::dsl::QUALITY_GATE_TYPE] {
            let mut def = parse_workflow_str(
                "workflow wf {\n    gate human_review {\n        prompt = \"ok?\"\n        on_reject = continue\n    }\n}\n",
                "test.wf",
            )
            .unwrap();
            match &mut def.body[0] {
                crate::dsl::WorkflowNode::Gate(g) => {
                    g.gate_type = crate::dsl::GateKind::parse(gate_type)
                }
                other => panic!("expected Gate node, got {other:?}"),
            }
            let registry = ItemProviderRegistry::new();
            let ctx = empty_ctx(&registry);
            let report = validate_workflow_semantics(&def, &no_loader, &ctx);
            assert!(
                report.errors.iter().any(|e| e
                    .message
                    .contains("valid only on human_approval and human_review")),
                "{gate_type}: errors: {:?}",
                report.errors
            );
        }
    }

    // ---- quality gate source step validation ----

    #[test]
    fn quality_gate_source_step_exists_no_error() {
        let src = r#"
workflow wf {
    call analyzer
    gate quality_gate {
        source = analyzer
        threshold = 70
    }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(
            report.is_ok(),
            "quality gate referencing a prior step should have no errors; got: {:?}",
            report.errors
        );
    }

    #[test]
    fn quality_gate_source_step_not_in_workflow_is_error() {
        let src = r#"
workflow wf {
    gate quality_gate {
        source = nonexistent_step
        threshold = 70
    }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(
            !report.is_ok(),
            "quality gate with missing source step should fail"
        );
        assert!(
            report
                .errors
                .iter()
                .any(|e| e.message.contains("nonexistent_step")),
            "error should mention the missing step; errors: {:?}",
            report.errors
        );
    }

    // ---- deeply nested workflow produce-set tracking ----

    #[test]
    fn deeply_nested_workflow_tracks_produce_set_correctly() {
        let src = r#"
workflow wf {
    call outer_step
    if outer_step.done {
        while outer_step.done {
            max_iterations = 3
            call inner_step
        }
        if inner_step.ready {
            call leaf_step
        }
    }
}
"#;
        let def = parse_workflow_str(src, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(
            report.is_ok(),
            "deeply nested workflow with valid produce-set should have no errors; got: {:?}",
            report.errors
        );
    }

    // ---- optional calls ----

    const OPTIONAL_WF: &str = r#"
workflow wf {
    call workflow hook { optional = true }
}
"#;

    #[test]
    fn missing_optional_workflow_is_info_not_error() {
        let def = parse_workflow_str(OPTIONAL_WF, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(report.is_ok(), "{:?}", report.errors);
        assert_eq!(report.info.len(), 1, "{:?}", report.info);
        assert!(report.info[0].contains("optional workflow 'hook' not found"));
    }

    #[test]
    fn non_optional_missing_workflow_is_error() {
        let def = parse_workflow_str("workflow wf { call workflow hook }", "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert_eq!(report.errors.len(), 1);
        assert!(report.info.is_empty());
    }

    #[test]
    fn optional_workflow_that_fails_to_load_is_still_an_error() {
        let def = parse_workflow_str(OPTIONAL_WF, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let bad = |_: &str| -> Result<crate::dsl::WorkflowDef, super::WorkflowLoadError> {
            Err(super::WorkflowLoadError::Invalid("parse error".to_string()))
        };
        let report = validate_workflow_semantics(&def, &bad, &ctx);
        assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
        assert!(report.info.is_empty());
    }

    #[test]
    fn present_optional_workflow_is_fully_validated() {
        let def = parse_workflow_str(OPTIONAL_WF, "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let ctx = empty_ctx(&registry);
        let loader = |_: &str| -> Result<crate::dsl::WorkflowDef, super::WorkflowLoadError> {
            Ok(parse_workflow_str(
                "workflow hook { inputs { need required } call a }",
                "hook.wf",
            )
            .unwrap())
        };
        let report = validate_workflow_semantics(&def, &loader, &ctx);
        assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
        assert!(report.errors[0].message.contains("requires input 'need'"));
        assert!(report.info.is_empty());
    }

    #[test]
    fn optional_agent_reported_per_agent_exists() {
        let def =
            parse_workflow_str("workflow wf { call hook { optional = true } }", "test.wf").unwrap();
        let registry = ItemProviderRegistry::new();
        let mut ctx = empty_ctx(&registry);

        let missing = |_: &str| Ok(false);
        ctx.agent_exists = Some(&missing);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(report.is_ok(), "{:?}", report.errors);
        assert_eq!(report.info.len(), 1);
        assert!(report.info[0].contains("optional agent 'hook' not found"));

        let present = |_: &str| Ok(true);
        ctx.agent_exists = Some(&present);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(report.is_ok() && report.info.is_empty());

        let failing = |_: &str| Err("boom".to_string());
        ctx.agent_exists = Some(&failing);
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert_eq!(report.errors.len(), 1);
        assert!(report.errors[0].message.contains("boom"));

        ctx.agent_exists = None;
        let report = validate_workflow_semantics(&def, &no_loader, &ctx);
        assert!(report.is_ok() && report.info.is_empty());
    }
}
