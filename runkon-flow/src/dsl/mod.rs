//! Recursive descent parser for the `.wf` workflow DSL.

mod api;
mod lexer;
mod parser;
mod script_utils;
#[cfg(test)]
pub(crate) use script_utils::looks_like_script_path;
pub(crate) use script_utils::resolve_run;
pub(crate) use script_utils::DEFAULT_SCRIPT_EXTENSIONS;
mod types;
pub(crate) mod validation;

// Re-export everything that is currently public
pub use api::{
    detect_workflow_cycles, load_workflow_by_name, load_workflow_defs, load_workflow_defs_layered,
    load_workflow_layered, validate_workflow_name, MAX_WORKFLOW_DEPTH,
};
pub use parser::parse_duration_str;
pub(crate) use parser::parse_workflow_file;
pub use parser::parse_workflow_str;
#[allow(deprecated)]
pub use script_utils::{default_skills_dir, make_layered_script_resolver, make_script_resolver};
pub use script_utils::{
    find_script, make_layered_script_lookup, resolve_script_path, resolve_script_path_checked,
    script_search_layers, script_search_roots, ResolvedScript, ScriptExtensionError,
    ScriptExtensions, ScriptLayer, ScriptLookupError, SCRIPT_ENDINGS,
};
pub(crate) use types::effective_require_output;
#[allow(unused_imports)]
pub use types::QualityGateConfig;
pub use types::{
    collect_agent_names, collect_optional_agent_names, collect_workflow_refs, fill_declared_inputs,
    AgentRef, AlwaysNode, ApprovalMode, CallNode, CallWorkflowNode, Condition, DoNode, DoWhileNode,
    ForEachNode, GateKind, GateNode, GateOptions, IfNode, InputDecl, InputType, OnChildFail,
    OnChildStop, OnCycle, OnFail, OnFailAction, OnMaxIter, OnReject, OnTimeout, ParallelNode,
    Schedule, ScheduleSpec, ScriptNode, StopNode, UnlessNode, WhileNode, WorkflowDef, WorkflowNode,
    WorkflowTrigger, WorkflowWarning, GATE_REJECTED_MARKER, LOOP_OVER_BUDGET_MARKER,
    QUALITY_GATE_TYPE,
};
pub(crate) use types::{is_cost_template, parse_cost_ceiling};
#[allow(deprecated)]
pub use validation::validate_script_steps;
pub use validation::{
    check_script_steps, validate_workflow_semantics, ScriptStepReport, ScriptStepTarget,
    ValidationContext, ValidationError, ValidationReport, WorkflowLoadError,
};
