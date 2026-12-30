use std::collections::HashMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// AST types
// ---------------------------------------------------------------------------

/// A complete workflow definition parsed from a `.wf` file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowDef {
    pub name: String,
    #[serde(default)]
    pub title: Option<String>,
    pub description: String,
    pub trigger: WorkflowTrigger,
    /// The schedule of a `trigger = scheduled` workflow; `Some` exactly when `trigger` is
    /// `Scheduled` (the parser guarantees it). The engine never runs a schedule: the host
    /// reads this and starts runs on its own timer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<Schedule>,
    #[serde(default)]
    pub targets: Vec<String>,
    #[serde(default)]
    pub group: Option<String>,
    pub inputs: Vec<InputDecl>,
    pub body: Vec<WorkflowNode>,
    pub always: Vec<WorkflowNode>,
    pub source_path: String,
}

impl WorkflowDef {
    /// Returns the human-readable display name for this workflow.
    /// Falls back to `name` if no `title` is set.
    pub fn display_name(&self) -> &str {
        self.title.as_deref().unwrap_or(&self.name)
    }

    /// Total number of nodes across body and always blocks.
    pub fn total_nodes(&self) -> usize {
        count_nodes(&self.body) + count_nodes(&self.always)
    }

    /// Number of top-level steps (body + always, non-recursive).
    /// Better for user-facing progress display than `total_nodes()`.
    pub fn top_level_steps(&self) -> usize {
        self.body.len() + self.always.len()
    }

    /// Find the `max_iterations` of the do-while or while loop that owns
    /// the step with the given name. Returns `None` if the step is not
    /// inside a loop or the step name is not found.
    pub fn max_iterations_for_step(&self, step_name: &str) -> Option<u32> {
        fn search(nodes: &[WorkflowNode], name: &str) -> Option<u32> {
            for node in nodes {
                match node {
                    WorkflowNode::DoWhile(n) => {
                        if n.step == name {
                            return Some(n.max_iterations);
                        }
                        if let Some(v) = search(&n.body, name) {
                            return Some(v);
                        }
                    }
                    WorkflowNode::While(n) => {
                        if n.step == name {
                            return Some(n.max_iterations);
                        }
                        if let Some(v) = search(&n.body, name) {
                            return Some(v);
                        }
                    }
                    _ => {
                        if let Some(body) = node.body() {
                            if let Some(v) = search(body, name) {
                                return Some(v);
                            }
                        }
                    }
                }
            }
            None
        }
        search(&self.body, step_name).or_else(|| search(&self.always, step_name))
    }

    /// Collect all prompt snippet references across body and always blocks, sorted and deduplicated.
    pub fn collect_all_snippet_refs(&self) -> Vec<String> {
        let mut refs = collect_snippet_refs(&self.body);
        refs.extend(collect_snippet_refs(&self.always));
        refs.sort();
        refs.dedup();
        refs
    }

    /// Collect all output schema references across body and always blocks, sorted and deduplicated.
    pub fn collect_all_schema_refs(&self) -> Vec<String> {
        let mut refs = collect_schema_refs(&self.body);
        refs.extend(collect_schema_refs(&self.always));
        refs.sort();
        refs.dedup();
        refs
    }

    /// Collect all agent references across body and always blocks, sorted and deduplicated.
    pub fn collect_all_agent_refs(&self) -> Vec<AgentRef> {
        let mut refs = collect_agent_names(&self.body);
        refs.extend(collect_agent_names(&self.always));
        refs.sort();
        refs.dedup();
        refs
    }

    /// Collect all as_identity values referenced across body and always blocks, sorted and deduplicated.
    pub fn collect_all_as_identities(&self) -> Vec<String> {
        let mut names = collect_as_identities(&self.body);
        names.extend(collect_as_identities(&self.always));
        names.sort();
        names.dedup();
        names
    }

    /// Collect all plugin_dirs from call nodes across body and always blocks, sorted and deduplicated.
    pub fn collect_all_plugin_dirs(&self) -> Vec<String> {
        let mut dirs = collect_plugin_dirs(&self.body);
        dirs.extend(collect_plugin_dirs(&self.always));
        dirs.sort();
        dirs.dedup();
        dirs
    }
}

/// A structured parse warning produced when a `.wf` file fails to load.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowWarning {
    /// The filename (e.g. `bad.wf`) that failed to parse.
    pub file: String,
    /// Human-readable description of the parse error.
    pub message: String,
}

/// Trigger type for when a workflow should run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowTrigger {
    Manual,
    Pr,
    /// Started by the host on a timer. The schedule is on [`WorkflowDef::schedule`]; the
    /// engine never runs it.
    Scheduled,
}

/// When a `trigger = scheduled` workflow should run. The engine never acts on this; the
/// host reads it and starts runs on its own timer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schedule {
    pub spec: ScheduleSpec,
    /// Time zone name as written in the `.wf` file (e.g. `America/New_York`). `None` means
    /// the host's local time. runkon does not resolve zones: the host must, and should
    /// reject a name it does not know.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
}

/// The timing rule of a [`Schedule`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleSpec {
    /// A fixed interval (`every = "15m"`), in whole seconds, always greater than zero.
    Every { seconds: u64 },
    /// A five-field cron expression (minute hour day-of-month month day-of-week), numeric
    /// only, with whitespace between fields collapsed to single spaces.
    Cron { expr: String },
}

impl Schedule {
    /// The interval of an `every` schedule; `None` for cron.
    pub fn interval(&self) -> Option<std::time::Duration> {
        match &self.spec {
            ScheduleSpec::Every { seconds } => Some(std::time::Duration::from_secs(*seconds)),
            ScheduleSpec::Cron { .. } => None,
        }
    }

    /// The cron expression of a cron schedule; `None` for `every`.
    pub fn cron(&self) -> Option<&str> {
        match &self.spec {
            ScheduleSpec::Cron { expr } => Some(expr),
            ScheduleSpec::Every { .. } => None,
        }
    }
}

impl std::fmt::Display for WorkflowTrigger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Manual => write!(f, "manual"),
            Self::Pr => write!(f, "pr"),
            Self::Scheduled => write!(f, "scheduled"),
        }
    }
}

impl std::str::FromStr for WorkflowTrigger {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "manual" => Ok(Self::Manual),
            "pr" => Ok(Self::Pr),
            "scheduled" => Ok(Self::Scheduled),
            _ => Err(format!("unknown trigger: {s}")),
        }
    }
}

/// The type of a workflow input.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum InputType {
    #[default]
    String,
    Boolean,
}

/// An input declaration for a workflow.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InputDecl {
    pub name: String,
    pub required: bool,
    pub default: Option<String>,
    pub description: Option<String>,
    #[serde(default)]
    pub input_type: InputType,
}

impl InputDecl {
    /// Whether a run is expected to carry a value for this input: it is required,
    /// has a `default`, or is a boolean. Optional inputs with no default may be absent.
    pub fn expects_value(&self) -> bool {
        self.required || self.value_when_absent().is_some()
    }

    /// The value a run gets for this input when the caller supplied none: its `default`,
    /// else `"false"` for a boolean, else none. A missing required input is an error
    /// instead; [`fill_declared_inputs`] applies both rules.
    pub fn value_when_absent(&self) -> Option<&str> {
        self.default
            .as_deref()
            .or((self.input_type == InputType::Boolean).then_some("false"))
    }
}

/// Apply a workflow's input declarations to the values a run was given, in declaration
/// order: a missing required input is an error (`Err` carries its name), and any other
/// missing input gets [`InputDecl::value_when_absent`], if it has one. Supplied values are
/// never replaced, and undeclared inputs are left alone.
pub fn fill_declared_inputs<'a>(
    decls: &'a [InputDecl],
    inputs: &mut HashMap<String, String>,
) -> Result<(), &'a str> {
    for decl in decls {
        if inputs.contains_key(&decl.name) {
            continue;
        }
        if decl.required {
            return Err(&decl.name);
        }
        if let Some(value) = decl.value_when_absent() {
            inputs.insert(decl.name.clone(), value.to_string());
        }
    }
    Ok(())
}

/// A node in the workflow execution graph.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkflowNode {
    Call(CallNode),
    CallWorkflow(CallWorkflowNode),
    If(IfNode),
    Unless(UnlessNode),
    While(WhileNode),
    DoWhile(DoWhileNode),
    Do(DoNode),
    Parallel(ParallelNode),
    Gate(GateNode),
    Always(AlwaysNode),
    Script(ScriptNode),
    ForEach(ForEachNode),
    Stop(StopNode),
}

impl WorkflowNode {
    /// Returns the child body slice for block-node variants, or `None` for leaf nodes.
    pub fn body(&self) -> Option<&[WorkflowNode]> {
        match self {
            WorkflowNode::If(n) => Some(&n.body),
            WorkflowNode::Unless(n) => Some(&n.body),
            WorkflowNode::While(n) => Some(&n.body),
            WorkflowNode::DoWhile(n) => Some(&n.body),
            WorkflowNode::Do(n) => Some(&n.body),
            WorkflowNode::Always(n) => Some(&n.body),
            _ => None,
        }
    }
}

/// A foreach step node — fans out a child workflow over a collection of items.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForEachNode {
    /// Step name used as the key in step_results and resume skip sets.
    pub name: String,
    /// The collection type to fan out over.
    pub over: ForeachOver,
    /// Raw scope key-value map passed to the provider's `parse_scope` method.
    pub scope: Option<HashMap<String, String>>,
    /// Generic filter map (required for workflow_run fan-outs, reserved for repos).
    #[serde(default)]
    pub filter: HashMap<String, String>,
    /// Whether to use dependency-ordered dispatch (tickets only).
    pub ordered: bool,
    /// What to do when a ticket cycle is detected (tickets + ordered only).
    pub on_cycle: OnCycle,
    /// Maximum number of child workflows to run concurrently.
    pub max_parallel: u32,
    /// Name of the child workflow to invoke for each item.
    pub workflow: String,
    /// Input map passed to each child workflow invocation.
    /// Values may contain `{{item.*}}` template references.
    #[serde(default)]
    pub inputs: HashMap<String, String>,
    /// How to handle a child workflow failure.
    pub on_child_fail: OnChildFail,
    /// The pool this step needs a place in (`resource = "<pool key>"`), which may use the
    /// workflow's inputs (`merge:{{repo}}`). `None` takes no place, and each child
    /// run takes its own. A declared pool is held for the whole block and the child runs use
    /// it. Ignored when the engine has no pool store.
    #[serde(default)]
    pub resource: Option<String>,
}

/// The collection type for a foreach step — the registered provider name.
pub type ForeachOver = String;

/// What to do when a child workflow fails.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnChildFail {
    /// Cancel in-flight runs and fail the step immediately.
    Halt,
    /// Log the failure and keep dispatching remaining items.
    Continue,
    /// Mark the failed item's transitive dependents as skipped (ordered tickets only).
    SkipDependents,
}

/// What to do when a ticket dependency cycle is detected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnCycle {
    /// Abort with an error naming the cycle.
    Fail,
    /// Log a warning, break the back-edge, and continue.
    Warn,
}

/// A script step node — runs a shell script directly (no agent/LLM).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScriptNode {
    /// Step name used as the step key in step_results and resume skip sets.
    pub name: String,
    /// Path to the script to run (supports `{{variable}}` substitution).
    /// Validation resolves it in order: worktree dir → repo dir → host fallback roots →
    /// `~/.claude/skills/`. At run time a non-templated path missing from the worktree
    /// is looked up in the fallback roots (`RunContext::fallback_roots`).
    pub run: String,
    /// Environment variable overrides (values support `{{variable}}` substitution).
    ///
    /// On Linux, a variable whose `NAME=value` string is over the kernel's limit for one
    /// environment string (32 pages) is not set; the script gets `NAME_FILE` instead, the
    /// absolute path of a private file holding the value, removed when the step ends.
    /// This applies to every variable a script step gets, workflow inputs included. See
    /// `docs/script-steps.md`, "The environment".
    #[serde(default)]
    pub env: HashMap<String, String>,
    /// Optional timeout in seconds. If the script does not complete within this
    /// duration it is killed and the step is marked `TimedOut`.
    pub timeout: Option<u64>,
    /// Number of retry attempts after the first failure (0 = no retries).
    #[serde(default)]
    pub retries: u32,
    /// Action to take if all attempts fail.
    pub on_fail: Option<OnFail>,
    /// Named GitHub App bot identity to use for this script (matches `[github.apps.<name>]`).
    /// When set, the resolved installation token is injected as `GH_TOKEN` so the script
    /// uses that bot identity for all `gh` CLI calls.
    pub as_identity: Option<String>,
    /// The pool this step needs a place in (`resource = "<pool key>"`), which may use the
    /// workflow's inputs (`merge:{{repo}}`). `None` takes no place. Ignored when the
    /// engine has no pool store.
    #[serde(default)]
    pub resource: Option<String>,
}

/// The action to take when all retries for a `call`, `script`, or `call workflow` step exhaust.
///
/// - `Agent`: invoke a fallback agent (existing behaviour).
/// - `Continue`: skip the step without marking the workflow failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum OnFail {
    Agent(AgentRef),
    Continue,
}

/// Reference to an agent — either a short name or an explicit file path.
///
/// - `Name`: bare identifier (e.g. `plan`) resolved via the search order.
/// - `Path`: quoted string (e.g. `".claude/agents/plan.md"`) resolved directly
///   relative to the repository root.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum AgentRef {
    Name(String),
    Path(String),
}

impl AgentRef {
    /// Human-readable label for display and logging (the inner string value).
    pub fn label(&self) -> &str {
        match self {
            Self::Name(s) | Self::Path(s) => s.as_str(),
        }
    }

    /// Key used to store and look up results in `step_results`.
    ///
    /// - `Name` variants return the name as-is.
    /// - `Path` variants return the file stem without extension
    ///   (e.g. `"plan"` from `".claude/agents/plan.md"`), so that `if`/`while`
    ///   conditions can reference path-based agents by their short name.
    pub fn step_key(&self) -> String {
        match self {
            Self::Name(s) => s.clone(),
            Self::Path(s) => Path::new(s)
                .file_stem()
                .and_then(|stem| stem.to_str())
                .unwrap_or(s.as_str())
                .to_string(),
        }
    }
}

impl std::fmt::Display for AgentRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.label())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallNode {
    pub agent: AgentRef,
    /// How many times a failed attempt is run again (0 = no retries), so the step has
    /// `1 + retries` attempts. When they are used up, `on_fail` applies.
    ///
    /// A stop at the agent's turn limit ([`max_turns`](Self::max_turns)) is retried once
    /// in a row at most: when the attempt after such a stop stops at the limit too, the
    /// step fails with [`StepFailureCause::TurnLimit`](crate::types::StepFailureCause::TurnLimit)
    /// whatever retries are left. An attempt that fails for another reason in between
    /// starts the count again, so with `retries = 2` stop, other failure, stop uses all
    /// three attempts. With `retries = 0` the first stop fails the step. `on_fail` applies
    /// to that failure as to any other. A run resumed from a pause that came when a retry
    /// was due continues the count; a failed run that is resumed starts it again.
    #[serde(default)]
    pub retries: u32,
    pub on_fail: Option<OnFail>,
    /// Optional output schema reference for structured output.
    pub output: Option<String>,
    /// Prompt snippet references to append to the agent prompt.
    #[serde(default)]
    pub with: Vec<String>,
    /// Named GitHub App bot identity to use for this call (matches `[github.apps.<name>]`).
    pub as_identity: Option<String>,
    /// Per-step plugin directories from the `.wf` file. Merged with repo-level
    /// `extra_plugin_dirs` at execution time to give this agent access to
    /// specialist plugins (e.g. `/usr/local/bsg/agent-architecture/planner`).
    #[serde(default)]
    pub plugin_dirs: Vec<String>,
    /// Optional per-step timeout (e.g. "5m", "30s", "1h"). If the step does not
    /// complete within this duration it is cancelled with `CancellationReason::Timeout`.
    pub timeout: Option<String>,
    /// Optional per-step host-enforced turn cap. Overrides the workflow-level default.
    /// `None` defers to `DEFAULT_MAX_TURNS` applied by the executor.
    ///
    /// A turn is one agent turn as the runtime counts it: for Claude one model message,
    /// however many stream lines it takes, and for Gemini one tool call. It is not a
    /// line of the agent's output. With `Some(n)` the agent is given n whole turns and is
    /// stopped when it starts turn n+1.
    ///
    /// A stop at the limit fails the attempt with a cause of its own,
    /// [`StepFailureCause::TurnLimit`](crate::types::StepFailureCause::TurnLimit) with the
    /// turns counted and the limit, stored on the failed step row and on the run's failure;
    /// the error text stays `turn_cap_reached: N turns`. The step retries such a stop once
    /// in a row at most (see [`retries`](Self::retries)).
    #[serde(default)]
    pub max_turns: Option<u32>,
    /// Fail the step when the agent ends without a parseable `<<<FLOW_OUTPUT>>>`
    /// block (the executor reports `OUTPUT_WARNING`). `None` defers to the default:
    /// `true` when an output schema is in effect for the step, `false` otherwise.
    #[serde(default)]
    pub require_output: Option<bool>,
    /// `optional = true`: when no definition of the agent is found in any search
    /// root, the step is recorded as `skipped` instead of failing.
    #[serde(default)]
    pub optional: bool,
    /// The pool this step needs a place in (`resource = "<pool key>"`), which may use the
    /// workflow's inputs (`merge:{{repo}}`). `None` takes a place in the host's agent
    /// pool. Ignored when the engine has no pool store.
    #[serde(default)]
    pub resource: Option<String>,
}

/// A sub-workflow invocation node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallWorkflowNode {
    pub workflow: String,
    #[serde(default)]
    pub inputs: HashMap<String, String>,
    #[serde(default)]
    pub retries: u32,
    pub on_fail: Option<OnFail>,
    /// Named GitHub App bot identity inherited by child call nodes.
    pub as_identity: Option<String>,
    /// `optional = true`: when no definition of the workflow is found in any search
    /// root, the step is recorded as `skipped` (no child run, no markers).
    #[serde(default)]
    pub optional: bool,
    /// `on_child_stop = stop | continue`: what the parent does when the child run
    /// stopped on purpose ([`crate::status::WorkflowRunStatus::Stopped`]). Defaults to
    /// `stop`.
    #[serde(default)]
    pub on_child_stop: OnChildStop,
    /// The pool this step needs a place in (`resource = "<pool key>"`), which may use the
    /// workflow's inputs (`merge:{{repo}}`). `None` takes no place. A child run uses a
    /// place this step, or an ancestor, holds. Ignored when the engine has no pool store.
    #[serde(default)]
    pub resource: Option<String>,
}

/// What a `call workflow` step does when its child run stopped on purpose.
///
/// - `Stop` (the default): the step is recorded `stopped` and the parent run stops
///   with the child's reason. The parent's `always` block runs, with
///   `workflow_status = "stopped"`.
/// - `Continue`: the step is recorded `skipped`, with the child's reason in its
///   `result_text`, and the parent goes on.
///
/// A stopped child is never retried and `on_fail` doesn't apply to it.
///
/// ```text
/// call workflow verify-and-merge { on_child_stop = continue }
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnChildStop {
    #[default]
    Stop,
    Continue,
}

/// A `stop "reason"` statement: ends the run on purpose.
///
/// The run unwinds (whatever `fail_fast` is set to), the `always` block runs with
/// `workflow_status = "stopped"`, and the run ends
/// [`crate::status::WorkflowRunStatus::Stopped`] with `reason` as its `error`.
/// `{{var}}` placeholders in the reason are substituted. A stop isn't a failure, but
/// when a step already failed earlier in the run, the run still ends failed.
///
/// Make it conditional by nesting it in `if` / `unless`:
///
/// ```text
/// if check.not_ready {
///   stop "PR {{pr_number}} isn't ready to merge"
/// }
/// ```
///
/// `stop` records no step row, and it isn't allowed inside `always`. A stopped run can
/// be resumed, and resuming it re-runs the stopping step. A resume evaluates the
/// enclosing condition again against the restored markers, so a stop whose condition
/// comes from a completed step stops again on resume. To "fix the cause, then resume",
/// stop from a script instead: a script step that exits non-zero with
/// `FLOW_STOP: <reason>` ([`crate::constants::STOP_MARKER`]) as the last non-empty line
/// of its stderr stops the run the same way and is re-run on resume.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StopNode {
    pub reason: String,
}

/// A condition in an `if`/`unless` block.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Condition {
    /// References a marker produced by a prior step: `step.marker`.
    StepMarker { step: String, marker: String },
    /// References a boolean input directly: `input_name`.
    BoolInput { input: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IfNode {
    pub condition: Condition,
    pub body: Vec<WorkflowNode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnlessNode {
    pub condition: Condition,
    pub body: Vec<WorkflowNode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WhileNode {
    pub step: String,
    pub marker: String,
    pub max_iterations: u32,
    pub stuck_after: Option<u32>,
    pub on_max_iter: OnMaxIter,
    /// `max_cost_usd`: a cost ceiling in US dollars on what the loop spends, child runs
    /// included. Kept as written, a number (`8`, `"7.50"`) or an `{{input}}` template
    /// (`"{{budget}}"`), and resolved when the loop starts; a template that resolves
    /// to an empty string means no ceiling. The spend is checked at each iteration
    /// boundary, never mid-step, so the iteration that crosses the ceiling finishes
    /// and the next one doesn't start. Steps that report no cost add nothing.
    /// `None` means no ceiling.
    #[serde(default)]
    pub max_cost_usd: Option<String>,
    /// `on_max_cost = fail | continue`: what happens when the spend reaches
    /// `max_cost_usd`. `fail` ends the run with a reason giving the ceiling and the
    /// spend; `continue` leaves the loop and adds [`LOOP_OVER_BUDGET_MARKER`] to the
    /// loop's condition step (`if review.over_budget { … }`). `None` follows
    /// `on_max_iter`.
    #[serde(default)]
    pub on_max_cost: Option<OnMaxIter>,
    pub body: Vec<WorkflowNode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoWhileNode {
    pub step: String,
    pub marker: String,
    pub max_iterations: u32,
    pub stuck_after: Option<u32>,
    pub on_max_iter: OnMaxIter,
    /// `max_cost_usd`: a cost ceiling in US dollars on what the loop spends, child runs
    /// included. Kept as written, a number (`8`, `"7.50"`) or an `{{input}}` template
    /// (`"{{budget}}"`), and resolved when the loop starts; a template that resolves
    /// to an empty string means no ceiling. The spend is checked at each iteration
    /// boundary, never mid-step, so the iteration that crosses the ceiling finishes
    /// and the next one doesn't start. Steps that report no cost add nothing.
    /// `None` means no ceiling.
    #[serde(default)]
    pub max_cost_usd: Option<String>,
    /// `on_max_cost = fail | continue`: what happens when the spend reaches
    /// `max_cost_usd`. `fail` ends the run with a reason giving the ceiling and the
    /// spend; `continue` leaves the loop and adds [`LOOP_OVER_BUDGET_MARKER`] to the
    /// loop's condition step (`if review.over_budget { … }`). `None` follows
    /// `on_max_iter`.
    #[serde(default)]
    pub on_max_cost: Option<OnMaxIter>,
    pub body: Vec<WorkflowNode>,
}

/// A plain sequential grouping block (`do { ... }`), with optional `output` and `with`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoNode {
    /// Optional output schema reference for structured output.
    pub output: Option<String>,
    /// Prompt snippet references applied to all calls inside the block.
    #[serde(default)]
    pub with: Vec<String>,
    pub body: Vec<WorkflowNode>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnMaxIter {
    Fail,
    Continue,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParallelNode {
    #[serde(default = "default_true")]
    pub fail_fast: bool,
    pub min_success: Option<u32>,
    pub calls: Vec<AgentRef>,
    /// Block-level output schema reference (applies to all calls unless overridden).
    pub output: Option<String>,
    /// Per-call output schema overrides, keyed by index (as string) in `calls`.
    /// String keys are used because JSON object keys are always strings and serde_json
    /// cannot coerce them back to integer types on deserialization.
    #[serde(default)]
    pub call_outputs: HashMap<String, String>,
    /// Block-level prompt snippet references (applied to all calls).
    #[serde(default)]
    pub with: Vec<String>,
    /// Per-call prompt snippet additions, keyed by index (as string) in `calls`.
    #[serde(default)]
    pub call_with: HashMap<String, Vec<String>>,
    /// Per-call `if` conditions keyed by index (as string) in `calls`.
    /// Value is (step_name, marker_name). Run the call only if that marker is present.
    #[serde(default)]
    pub call_if: HashMap<String, (String, String)>,
    /// Per-call retry counts keyed by index (as string) in `calls`. 0 = no retries.
    ///
    /// As with [`CallNode::retries`], a call stopped at its agent's turn limit twice in a
    /// row fails whatever retries are left, and its failed row has
    /// [`StepFailureCause::TurnLimit`](crate::types::StepFailureCause::TurnLimit). Any other
    /// failure in between starts the count again, and `0` fails on the first stop.
    #[serde(default)]
    pub call_retries: HashMap<String, u32>,
    /// Per-call `require_output` overrides keyed by index (as string) in `calls`.
    /// Calls without an entry default to whether an output schema is in effect.
    #[serde(default)]
    pub call_require_output: HashMap<String, bool>,
    /// The pool this step needs a place in (`resource = "<pool key>"`), which may use the
    /// workflow's inputs (`merge:{{repo}}`). `None` takes one place in the host's
    /// agent pool. Held for the whole block; the block's calls take no place of their own.
    /// Ignored when the engine has no pool store.
    #[serde(default)]
    pub resource: Option<String>,
}

/// Resolve whether a step must produce an output block: an explicit setting wins,
/// otherwise it is required exactly when an output schema is in effect.
pub(crate) fn effective_require_output(explicit: Option<bool>, has_schema: bool) -> bool {
    explicit.unwrap_or(has_schema)
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalMode {
    #[default]
    MinApprovals,
    ReviewDecision,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnFailAction {
    Fail,
    Continue,
}

/// Configuration specific to `quality_gate` nodes.
///
/// Grouped into a single struct so non-quality-gate construction sites need
/// only `quality_gate: None` instead of three separate optional fields.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityGateConfig {
    /// Step key whose structured output is evaluated.
    pub source: String,
    /// Minimum confidence score (0-100) required to pass.
    pub threshold: u32,
    /// Action when the gate fails (score below threshold).
    #[serde(default = "default_on_fail")]
    pub on_fail_action: OnFailAction,
}

fn default_on_fail() -> OnFailAction {
    OnFailAction::Fail
}

/// Specifies the set of options for a multi-select gate.
///
/// - `Static`: a literal key-value map of option strings defined in the workflow file.
/// - `StepRef`: a `"step.field"` reference resolved at runtime from a prior step's
///   structured output (the field must be a JSON object with string values).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum GateOptions {
    Static(HashMap<String, String>),
    /// Raw `"step.field"` dotted reference — resolved at execution time.
    StepRef(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GateNode {
    pub name: String,
    /// The gate's kind, parsed once from the `.wf` gate type. It serializes as the
    /// gate type string, so definition snapshots keep their stored shape.
    pub gate_type: GateKind,
    pub prompt: Option<String>,
    #[serde(default = "default_one")]
    pub min_approvals: u32,
    #[serde(default)]
    pub approval_mode: ApprovalMode,
    /// The gate's time limit in seconds, after which `on_timeout` applies. The parser
    /// sets `Some(86_400)` (24 hours) when the gate has no `timeout` key, and
    /// `Some(0)` on quality gates, which never wait. `None` means no limit
    /// (`timeout = none`): the gate waits until it is answered, the run is cancelled,
    /// or its lease is lost. Only `human_approval` and `human_review` gates have
    /// `None`. `Some(0)` is not "no limit".
    ///
    /// The limit counts from when the gate began to wait, also when its run is resumed, so
    /// time with no engine running counts.
    ///
    /// In a definition snapshot, `None` is `null`. The key itself is required: a
    /// snapshot without it fails to load rather than meaning "no limit".
    #[serde(deserialize_with = "deserialize_timeout_secs")]
    pub timeout_secs: Option<u64>,
    pub on_timeout: OnTimeout,
    /// What a rejection does. Only `human_approval` and `human_review` gates accept
    /// `on_reject = continue`; every other gate fails the run when rejected.
    #[serde(default)]
    pub on_reject: OnReject,
    /// Named GitHub App bot identity used for `gh` calls inside this gate.
    pub as_identity: Option<String>,
    /// Quality gate-specific configuration. Present only when `gate_type` is
    /// [`GateKind::Quality`].
    #[serde(flatten)]
    pub quality_gate: Option<QualityGateConfig>,
    /// Optional multi-select options for human_approval / human_review gates.
    pub options: Option<GateOptions>,
}

fn default_one() -> u32 {
    1
}

/// Read [`GateNode::timeout_secs`]: `null` is `None` and a number is `Some`. Using
/// `deserialize_with` (with no `#[serde(default)]`) keeps a missing key an error,
/// where serde's derive would otherwise read a missing `Option` field as `None`.
fn deserialize_timeout_secs<'de, D>(deserializer: D) -> std::result::Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<u64>::deserialize(deserializer)
}

/// The `.wf` spelling of a quality gate ([`GateKind::Quality`]).
pub const QUALITY_GATE_TYPE: &str = "quality_gate";

const HUMAN_APPROVAL_GATE_TYPE: &str = "human_approval";
const HUMAN_REVIEW_GATE_TYPE: &str = "human_review";
const PR_APPROVAL_GATE_TYPE: &str = "pr_approval";
const PR_CHECKS_GATE_TYPE: &str = "pr_checks";

/// What a gate waits for, parsed once from its `.wf` gate type.
///
/// This is the one place a gate type string is matched: the run's wait
/// ([`crate::types::WaitingOn`]), the resolver lookup, validation and the
/// `on_reject = continue` rule all read the kind. It serializes as the gate type
/// string (`"human_approval"`, `"pr_checks"`, a custom name, …).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
pub enum GateKind {
    /// `human_approval`: a person approves or rejects.
    HumanApproval,
    /// `human_review`: a person reviews and approves or rejects.
    HumanReview,
    /// `pr_approval`: a resolver waits for pull-request approvals.
    PrApproval,
    /// `pr_checks`: a resolver waits for pull-request checks.
    PrChecks,
    /// `quality_gate`: evaluated inline from a prior step's output; never waits.
    Quality,
    /// Any other gate type, decided by a host-registered resolver.
    Custom(String),
}

impl GateKind {
    /// Parse a `.wf` gate type. Unknown names become [`GateKind::Custom`].
    pub fn parse(s: &str) -> Self {
        match s {
            HUMAN_APPROVAL_GATE_TYPE => Self::HumanApproval,
            HUMAN_REVIEW_GATE_TYPE => Self::HumanReview,
            PR_APPROVAL_GATE_TYPE => Self::PrApproval,
            PR_CHECKS_GATE_TYPE => Self::PrChecks,
            QUALITY_GATE_TYPE => Self::Quality,
            other => Self::Custom(other.to_string()),
        }
    }

    /// The gate type string, the inverse of [`GateKind::parse`].
    pub fn as_str(&self) -> &str {
        match self {
            Self::HumanApproval => HUMAN_APPROVAL_GATE_TYPE,
            Self::HumanReview => HUMAN_REVIEW_GATE_TYPE,
            Self::PrApproval => PR_APPROVAL_GATE_TYPE,
            Self::PrChecks => PR_CHECKS_GATE_TYPE,
            Self::Quality => QUALITY_GATE_TYPE,
            Self::Custom(s) => s,
        }
    }

    /// True when a person answers the gate (human gates and custom resolver gates);
    /// false when a resolver decides on its own (`pr_approval`, `pr_checks`).
    pub fn waits_on_person(&self) -> bool {
        match self {
            Self::HumanApproval | Self::HumanReview | Self::Custom(_) => true,
            Self::PrApproval | Self::PrChecks | Self::Quality => false,
        }
    }

    /// True for the kinds that accept `on_reject = continue`: `human_approval` and
    /// `human_review`.
    pub fn accepts_on_reject_continue(&self) -> bool {
        self.is_human()
    }

    /// The kinds that accept `on_reject = continue`, for error messages.
    pub(crate) fn on_reject_continue_kinds() -> String {
        Self::human_kinds()
    }

    /// True for the kinds that accept `timeout = none` (no time limit):
    /// `human_approval` and `human_review`. Other gates wait for a machine, where no
    /// answer within the limit usually means something is stuck.
    pub fn accepts_timeout_none(&self) -> bool {
        self.is_human()
    }

    /// The kinds that accept `timeout = none`, for error messages.
    pub(crate) fn timeout_none_kinds() -> String {
        Self::human_kinds()
    }

    fn is_human(&self) -> bool {
        matches!(self, Self::HumanApproval | Self::HumanReview)
    }

    fn human_kinds() -> String {
        format!("{HUMAN_APPROVAL_GATE_TYPE} and {HUMAN_REVIEW_GATE_TYPE}")
    }

    /// True when a [`crate::traits::gate_resolver::GateResolver`] decides the gate;
    /// false for quality gates, which the engine evaluates inline.
    pub fn uses_resolver(&self) -> bool {
        !matches!(self, Self::Quality)
    }
}

impl From<String> for GateKind {
    fn from(s: String) -> Self {
        Self::parse(&s)
    }
}

impl From<&str> for GateKind {
    fn from(s: &str) -> Self {
        Self::parse(s)
    }
}

impl From<GateKind> for String {
    fn from(kind: GateKind) -> Self {
        kind.as_str().to_string()
    }
}

// The OpenAPI schema is the plain string the kind serializes as: any gate type, the
// custom ones included, so it lists no values.
#[cfg(feature = "utoipa")]
impl utoipa::PartialSchema for GateKind {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::schema::Schema> {
        utoipa::openapi::schema::ObjectBuilder::new()
            .schema_type(utoipa::openapi::schema::Type::String)
            .description(Some(
                "What a gate waits for: its gate type, such as `human_approval`, \
                 `human_review`, `pr_approval`, `pr_checks`, `quality_gate` or a custom \
                 type. A client must accept a value it doesn't know.",
            ))
            .into()
    }
}

#[cfg(feature = "utoipa")]
impl utoipa::ToSchema for GateKind {}

impl std::fmt::Display for GateKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnTimeout {
    Fail,
    Continue,
}

/// What a rejected gate does.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnReject {
    /// The run fails with the feedback as its reason (the default).
    #[default]
    Fail,
    /// The gate step completes with the `rejected` marker and the workflow continues.
    Continue,
}

/// The marker a gate with `on_reject = continue` sets when it is rejected, read by
/// `if <gate>.rejected`.
pub const GATE_REJECTED_MARKER: &str = "rejected";

/// The marker a `while` / `do … while` loop adds to its condition step when it leaves
/// on its cost ceiling with `on_max_cost = continue`, so `if review.over_budget { … }`
/// can branch on it (#257).
pub const LOOP_OVER_BUDGET_MARKER: &str = "over_budget";

/// Parse a resolved `max_cost_usd` value: a finite number of dollars above zero.
pub(crate) fn parse_cost_ceiling(raw: &str) -> std::result::Result<f64, String> {
    let trimmed = raw.trim();
    match trimmed.parse::<f64>() {
        Ok(v) if v.is_finite() && v > 0.0 => Ok(v),
        _ => Err(format!(
            "Invalid max_cost_usd: '{raw}' (expected a number of dollars above 0)"
        )),
    }
}

/// True when a `max_cost_usd` value is an `{{input}}` template, resolved at run time.
pub(crate) fn is_cost_template(raw: &str) -> bool {
    raw.contains("{{")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlwaysNode {
    pub body: Vec<WorkflowNode>,
}

// ---------------------------------------------------------------------------
// Tree-walking helpers
// ---------------------------------------------------------------------------

/// Count the total number of nodes in a node list (for display).
pub(crate) fn count_nodes(nodes: &[WorkflowNode]) -> usize {
    let mut count = 0;
    for node in nodes {
        count += 1;
        match node {
            WorkflowNode::Parallel(n) => count += n.calls.len(),
            _ => {
                if let Some(body) = node.body() {
                    count += count_nodes(body);
                }
            }
        }
    }
    count
}

/// Collect the agent references a run requires (for validation before execution).
///
/// The agent of an `optional = true` call is left out: a missing definition skips that
/// step instead of failing the run. Its `on_fail` agent stays required. See
/// [`collect_optional_agent_names`] for the optional set.
pub fn collect_agent_names(nodes: &[WorkflowNode]) -> Vec<AgentRef> {
    let mut refs = Vec::new();
    collect_agent_refs_impl(nodes, false, &mut refs);
    refs
}

/// Collect the agent references of `optional = true` calls in a node tree.
pub fn collect_optional_agent_names(nodes: &[WorkflowNode]) -> Vec<AgentRef> {
    let mut refs = Vec::new();
    collect_agent_refs_impl(nodes, true, &mut refs);
    refs
}

fn on_fail_agent(on_fail: &Option<OnFail>) -> Option<AgentRef> {
    match on_fail {
        Some(OnFail::Agent(a)) => Some(a.clone()),
        _ => None,
    }
}

/// `optional_set` selects which set to collect: `false` the required refs (everything but
/// the agents of optional calls), `true` only the agents of optional calls.
fn collect_agent_refs_impl(nodes: &[WorkflowNode], optional_set: bool, refs: &mut Vec<AgentRef>) {
    let include_required = !optional_set;
    for node in nodes {
        match node {
            WorkflowNode::Call(n) => {
                if n.optional == optional_set {
                    refs.push(n.agent.clone());
                }
                if include_required {
                    refs.extend(on_fail_agent(&n.on_fail));
                }
            }
            WorkflowNode::CallWorkflow(n) if include_required => {
                refs.extend(on_fail_agent(&n.on_fail));
            }
            WorkflowNode::Script(n) if include_required => {
                refs.extend(on_fail_agent(&n.on_fail));
            }
            WorkflowNode::Parallel(n) if include_required => {
                refs.extend(n.calls.iter().cloned());
            }
            WorkflowNode::CallWorkflow(_) | WorkflowNode::Script(_) | WorkflowNode::Parallel(_) => {
            }
            _ => {
                if let Some(body) = node.body() {
                    collect_agent_refs_impl(body, optional_set, refs);
                }
            }
        }
    }
}

/// Collect all prompt snippet references (`with` values) from a node tree.
pub(crate) fn collect_snippet_refs(nodes: &[WorkflowNode]) -> Vec<String> {
    let mut refs = Vec::new();
    for node in nodes {
        match node {
            WorkflowNode::Call(n) => refs.extend(n.with.iter().cloned()),
            WorkflowNode::Parallel(n) => {
                refs.extend(n.with.iter().cloned());
                for extra in n.call_with.values() {
                    refs.extend(extra.iter().cloned());
                }
            }
            WorkflowNode::Do(n) => {
                refs.extend(n.with.iter().cloned());
                refs.extend(collect_snippet_refs(&n.body));
            }
            _ => {
                if let Some(body) = node.body() {
                    refs.extend(collect_snippet_refs(body));
                }
            }
        }
    }
    refs
}

/// Collect all `call workflow` references in a node tree (for cycle detection).
pub fn collect_workflow_refs(nodes: &[WorkflowNode]) -> Vec<String> {
    let mut refs = Vec::new();
    for node in nodes {
        match node {
            WorkflowNode::Call(_)
            | WorkflowNode::Gate(_)
            | WorkflowNode::Script(_)
            | WorkflowNode::Stop(_) => {}
            WorkflowNode::CallWorkflow(n) => refs.push(n.workflow.clone()),
            WorkflowNode::If(n) => refs.extend(collect_workflow_refs(&n.body)),
            WorkflowNode::Unless(n) => refs.extend(collect_workflow_refs(&n.body)),
            WorkflowNode::While(n) => refs.extend(collect_workflow_refs(&n.body)),
            WorkflowNode::DoWhile(n) => refs.extend(collect_workflow_refs(&n.body)),
            WorkflowNode::Do(n) => refs.extend(collect_workflow_refs(&n.body)),
            WorkflowNode::Parallel(_) => {} // parallel only contains agent calls
            WorkflowNode::Always(n) => refs.extend(collect_workflow_refs(&n.body)),
            // ForEach references a child workflow — include it for cycle detection
            WorkflowNode::ForEach(n) => refs.push(n.workflow.clone()),
        }
    }
    refs
}

/// Collect all output schema references (`output =` values) from a node tree.
pub(crate) fn collect_schema_refs(nodes: &[WorkflowNode]) -> Vec<String> {
    let mut refs = Vec::new();
    for node in nodes {
        match node {
            WorkflowNode::Call(n) => {
                if let Some(ref s) = n.output {
                    refs.push(s.clone());
                }
            }
            WorkflowNode::Do(n) => {
                if let Some(ref s) = n.output {
                    refs.push(s.clone());
                }
                refs.extend(collect_schema_refs(&n.body));
            }
            WorkflowNode::Parallel(n) => {
                if let Some(ref s) = n.output {
                    refs.push(s.clone());
                }
                refs.extend(n.call_outputs.values().cloned());
            }
            _ => {
                if let Some(body) = node.body() {
                    refs.extend(collect_schema_refs(body));
                }
            }
        }
    }
    refs
}

/// Collect all as_identity values from a node tree.
pub(crate) fn collect_as_identities(nodes: &[WorkflowNode]) -> Vec<String> {
    let mut names = Vec::new();
    for node in nodes {
        match node {
            WorkflowNode::Call(n) => {
                if let Some(ref b) = n.as_identity {
                    names.push(b.clone());
                }
            }
            WorkflowNode::CallWorkflow(n) => {
                if let Some(ref b) = n.as_identity {
                    names.push(b.clone());
                }
            }
            WorkflowNode::Gate(n) => {
                if let Some(ref b) = n.as_identity {
                    names.push(b.clone());
                }
            }
            WorkflowNode::Script(n) => {
                if let Some(ref b) = n.as_identity {
                    names.push(b.clone());
                }
            }
            _ => {
                if let Some(body) = node.body() {
                    names.extend(collect_as_identities(body));
                }
            }
        }
    }
    names
}

/// Collect all per-step plugin_dirs from call nodes in a node tree.
pub(crate) fn collect_plugin_dirs(nodes: &[WorkflowNode]) -> Vec<String> {
    let mut dirs = Vec::new();
    for node in nodes {
        match node {
            WorkflowNode::Call(n) => dirs.extend(n.plugin_dirs.iter().cloned()),
            _ => {
                if let Some(body) = node.body() {
                    dirs.extend(collect_plugin_dirs(body));
                }
            }
        }
    }
    dirs
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn gate_kind_parse_and_as_str_round_trip() {
        let cases = [
            ("human_approval", GateKind::HumanApproval),
            ("human_review", GateKind::HumanReview),
            ("pr_approval", GateKind::PrApproval),
            ("pr_checks", GateKind::PrChecks),
            ("quality_gate", GateKind::Quality),
            (
                "slack_reaction",
                GateKind::Custom("slack_reaction".to_string()),
            ),
        ];
        for (name, kind) in cases {
            assert_eq!(GateKind::parse(name), kind, "{name}");
            assert_eq!(kind.as_str(), name);
            assert_eq!(kind.to_string(), name);
            assert_eq!(serde_json::to_string(&kind).unwrap(), format!("\"{name}\""));
            let back: GateKind = serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(back, kind);
        }
    }

    #[test]
    fn gate_kind_rules() {
        assert!(GateKind::HumanApproval.waits_on_person());
        assert!(GateKind::HumanReview.waits_on_person());
        assert!(GateKind::Custom("slack".into()).waits_on_person());
        assert!(!GateKind::PrApproval.waits_on_person());
        assert!(!GateKind::PrChecks.waits_on_person());

        assert!(GateKind::HumanApproval.accepts_on_reject_continue());
        assert!(GateKind::HumanReview.accepts_on_reject_continue());
        assert!(!GateKind::PrApproval.accepts_on_reject_continue());
        assert!(!GateKind::PrChecks.accepts_on_reject_continue());
        assert!(!GateKind::Custom("slack".into()).accepts_on_reject_continue());

        assert!(GateKind::HumanApproval.accepts_timeout_none());
        assert!(GateKind::HumanReview.accepts_timeout_none());
        assert!(!GateKind::PrApproval.accepts_timeout_none());
        assert!(!GateKind::PrChecks.accepts_timeout_none());
        assert!(!GateKind::Quality.accepts_timeout_none());
        assert!(!GateKind::Custom("slack".into()).accepts_timeout_none());

        assert!(!GateKind::Quality.uses_resolver());
        assert!(GateKind::PrChecks.uses_resolver());
        assert!(GateKind::Custom("slack".into()).uses_resolver());
    }

    /// A definition snapshot stored before `GateKind` (gate_type as a plain string)
    /// still deserializes, and serializes back to the same string.
    #[test]
    fn gate_node_snapshot_keeps_the_gate_type_string() {
        for name in [
            "human_review",
            "pr_checks",
            "quality_gate",
            "slack_reaction",
        ] {
            let mut stored = serde_json::json!({
                "name": "g",
                "gate_type": name,
                "prompt": null,
                "timeout_secs": 60,
                "on_timeout": "fail",
                "as_identity": null,
                "options": null,
            });
            if name == "quality_gate" {
                stored["source"] = serde_json::json!("review");
                stored["threshold"] = serde_json::json!(70);
            }
            let node: GateNode = serde_json::from_value(stored).unwrap();
            assert_eq!(node.gate_type, GateKind::parse(name));
            let back = serde_json::to_value(&node).unwrap();
            assert_eq!(back["gate_type"], serde_json::json!(name));
            let again: GateNode = serde_json::from_value(back).unwrap();
            assert_eq!(again.gate_type, node.gate_type);
            assert_eq!(node.timeout_secs, Some(60));
            assert_eq!(again.timeout_secs, Some(60));
        }
    }

    fn stored_human_gate() -> serde_json::Value {
        serde_json::json!({
            "name": "g",
            "gate_type": "human_approval",
            "prompt": null,
            "timeout_secs": null,
            "on_timeout": "fail",
            "as_identity": null,
            "options": null,
        })
    }

    /// A gate with no time limit (`timeout = none`) is written to a definition
    /// snapshot as `null` and read back as `None`.
    #[test]
    fn gate_node_with_no_time_limit_round_trips_as_null() {
        let node: GateNode = serde_json::from_value(stored_human_gate()).unwrap();
        assert_eq!(node.timeout_secs, None);
        let back = serde_json::to_value(&node).unwrap();
        assert_eq!(back["timeout_secs"], serde_json::Value::Null);
        let again: GateNode = serde_json::from_value(back).unwrap();
        assert_eq!(again.timeout_secs, None);
    }

    /// A snapshot without a `timeout_secs` key fails to load: a missing key must not
    /// silently mean "no limit".
    #[test]
    fn gate_node_snapshot_without_timeout_secs_is_an_error() {
        let mut stored = stored_human_gate();
        stored.as_object_mut().unwrap().remove("timeout_secs");
        let err = serde_json::from_value::<GateNode>(stored).unwrap_err();
        assert!(err.to_string().contains("timeout_secs"), "{err}");
    }

    #[test]
    fn input_decl_expects_value() {
        let decl = |required, default: Option<&str>, input_type| InputDecl {
            name: "x".to_string(),
            required,
            default: default.map(str::to_string),
            description: None,
            input_type,
        };
        assert!(decl(true, None, InputType::String).expects_value());
        assert!(decl(false, Some("d"), InputType::String).expects_value());
        assert!(decl(false, None, InputType::Boolean).expects_value());
        assert!(!decl(false, None, InputType::String).expects_value());
    }

    fn named_decl(
        name: &str,
        required: bool,
        default: Option<&str>,
        input_type: InputType,
    ) -> InputDecl {
        InputDecl {
            name: name.to_string(),
            required,
            default: default.map(str::to_string),
            description: None,
            input_type,
        }
    }

    #[test]
    fn input_decl_value_when_absent() {
        let d = |default, ty| named_decl("x", false, default, ty);
        assert_eq!(
            d(Some("d"), InputType::String).value_when_absent(),
            Some("d")
        );
        assert_eq!(
            d(None, InputType::Boolean).value_when_absent(),
            Some("false")
        );
        // An explicit default wins over the boolean "false".
        assert_eq!(
            d(Some("true"), InputType::Boolean).value_when_absent(),
            Some("true")
        );
        assert_eq!(d(None, InputType::String).value_when_absent(), None);
    }

    #[test]
    fn fill_declared_inputs_applies_defaults_and_keeps_supplied_values() {
        let decls = vec![
            named_decl("given", false, Some("default"), InputType::String),
            named_decl("defaulted", false, Some("d"), InputType::String),
            named_decl("flag", false, None, InputType::Boolean),
            named_decl("optional", false, None, InputType::String),
            named_decl("needed", true, None, InputType::String),
        ];
        let mut inputs = HashMap::from([
            ("given".to_string(), "supplied".to_string()),
            ("needed".to_string(), "here".to_string()),
            ("extra".to_string(), "undeclared".to_string()),
        ]);
        fill_declared_inputs(&decls, &mut inputs).unwrap();
        assert_eq!(
            inputs,
            HashMap::from([
                ("given".to_string(), "supplied".to_string()),
                ("defaulted".to_string(), "d".to_string()),
                ("flag".to_string(), "false".to_string()),
                ("needed".to_string(), "here".to_string()),
                ("extra".to_string(), "undeclared".to_string()),
            ])
        );
    }

    #[test]
    fn fill_declared_inputs_reports_the_first_missing_required_input() {
        let decls = vec![
            named_decl("first", true, None, InputType::String),
            named_decl("second", true, Some("ignored"), InputType::String),
        ];
        let mut inputs = HashMap::new();
        assert_eq!(fill_declared_inputs(&decls, &mut inputs), Err("first"));
        // A required input's default does not stand in for a missing value.
        let mut inputs = HashMap::from([("first".to_string(), "v".to_string())]);
        assert_eq!(fill_declared_inputs(&decls, &mut inputs), Err("second"));
    }

    // ── helpers ──────────────────────────────────────────────────────────────

    fn simple_wf(body: Vec<WorkflowNode>) -> WorkflowDef {
        WorkflowDef {
            name: "test_wf".to_string(),
            title: None,
            description: String::new(),
            trigger: WorkflowTrigger::Manual,
            schedule: None,
            targets: vec![],
            group: None,
            inputs: vec![],
            body,
            always: vec![],
            source_path: "test.wf".to_string(),
        }
    }

    fn call(agent: &str) -> WorkflowNode {
        WorkflowNode::Call(CallNode {
            optional: false,
            agent: AgentRef::Name(agent.to_string()),
            retries: 0,
            on_fail: None,
            output: None,
            with: vec![],
            as_identity: None,
            plugin_dirs: vec![],
            timeout: None,
            max_turns: None,
            require_output: None,
            resource: None,
        })
    }

    fn call_with_output(agent: &str, output: &str) -> WorkflowNode {
        WorkflowNode::Call(CallNode {
            optional: false,
            agent: AgentRef::Name(agent.to_string()),
            output: Some(output.to_string()),
            retries: 0,
            on_fail: None,
            with: vec![],
            as_identity: None,
            plugin_dirs: vec![],
            timeout: None,
            max_turns: None,
            require_output: None,
            resource: None,
        })
    }

    fn call_with_snippets(agent: &str, snippets: &[&str]) -> WorkflowNode {
        WorkflowNode::Call(CallNode {
            optional: false,
            agent: AgentRef::Name(agent.to_string()),
            with: snippets.iter().map(|s| s.to_string()).collect(),
            retries: 0,
            on_fail: None,
            output: None,
            as_identity: None,
            plugin_dirs: vec![],
            timeout: None,
            max_turns: None,
            require_output: None,
            resource: None,
        })
    }

    fn call_with_plugin_dirs(agent: &str, dirs: &[&str]) -> WorkflowNode {
        WorkflowNode::Call(CallNode {
            optional: false,
            agent: AgentRef::Name(agent.to_string()),
            plugin_dirs: dirs.iter().map(|s| s.to_string()).collect(),
            retries: 0,
            on_fail: None,
            output: None,
            with: vec![],
            as_identity: None,
            timeout: None,
            max_turns: None,
            require_output: None,
            resource: None,
        })
    }

    fn call_with_identity(agent: &str, identity: &str) -> WorkflowNode {
        WorkflowNode::Call(CallNode {
            optional: false,
            agent: AgentRef::Name(agent.to_string()),
            as_identity: Some(identity.to_string()),
            retries: 0,
            on_fail: None,
            output: None,
            with: vec![],
            plugin_dirs: vec![],
            timeout: None,
            max_turns: None,
            require_output: None,
            resource: None,
        })
    }

    fn do_while_node(step: &str, max_iter: u32, body: Vec<WorkflowNode>) -> WorkflowNode {
        WorkflowNode::DoWhile(DoWhileNode {
            step: step.to_string(),
            marker: "done".to_string(),
            max_iterations: max_iter,
            stuck_after: None,
            on_max_iter: OnMaxIter::Fail,
            max_cost_usd: None,
            on_max_cost: None,
            body,
        })
    }

    fn while_node(step: &str, max_iter: u32, body: Vec<WorkflowNode>) -> WorkflowNode {
        WorkflowNode::While(WhileNode {
            step: step.to_string(),
            marker: "needs_revision".to_string(),
            max_iterations: max_iter,
            stuck_after: None,
            on_max_iter: OnMaxIter::Fail,
            max_cost_usd: None,
            on_max_cost: None,
            body,
        })
    }

    fn if_node(step: &str, marker: &str, body: Vec<WorkflowNode>) -> WorkflowNode {
        WorkflowNode::If(IfNode {
            condition: Condition::StepMarker {
                step: step.to_string(),
                marker: marker.to_string(),
            },
            body,
        })
    }

    fn call_workflow(name: &str) -> WorkflowNode {
        WorkflowNode::CallWorkflow(CallWorkflowNode {
            optional: false,
            workflow: name.to_string(),
            inputs: HashMap::new(),
            retries: 0,
            on_fail: None,
            as_identity: None,
            on_child_stop: Default::default(),
            resource: None,
        })
    }

    fn script_node(name: &str, run: &str) -> WorkflowNode {
        WorkflowNode::Script(ScriptNode {
            name: name.to_string(),
            run: run.to_string(),
            env: HashMap::new(),
            timeout: None,
            retries: 0,
            on_fail: None,
            as_identity: None,
            resource: None,
        })
    }

    // ── WorkflowDef::display_name ─────────────────────────────────────────────

    #[test]
    fn display_name_returns_title_when_set() {
        let mut wf = simple_wf(vec![]);
        wf.title = Some("My Workflow".to_string());
        assert_eq!(wf.display_name(), "My Workflow");
    }

    #[test]
    fn display_name_falls_back_to_name_when_no_title() {
        let wf = simple_wf(vec![]);
        assert_eq!(wf.display_name(), "test_wf");
    }

    // ── WorkflowDef::total_nodes ──────────────────────────────────────────────

    #[test]
    fn total_nodes_flat_list() {
        let wf = simple_wf(vec![call("a"), call("b"), call("c")]);
        assert_eq!(wf.total_nodes(), 3);
    }

    #[test]
    fn total_nodes_includes_nested_nodes() {
        let nested = if_node("a", "done", vec![call("b"), call("c")]);
        let wf = simple_wf(vec![call("a"), nested]);
        assert_eq!(wf.total_nodes(), 4);
    }

    #[test]
    fn total_nodes_includes_always_block() {
        let mut wf = simple_wf(vec![call("a")]);
        wf.always = vec![call("cleanup")];
        assert_eq!(wf.total_nodes(), 2);
    }

    // ── WorkflowDef::top_level_steps ─────────────────────────────────────────

    #[test]
    fn top_level_steps_returns_only_direct_children() {
        let nested = if_node("a", "done", vec![call("b"), call("c")]);
        let wf = simple_wf(vec![call("a"), nested]);
        assert_eq!(wf.top_level_steps(), 2);
    }

    #[test]
    fn top_level_steps_includes_always_block() {
        let mut wf = simple_wf(vec![call("a"), call("b")]);
        wf.always = vec![call("cleanup")];
        assert_eq!(wf.top_level_steps(), 3);
    }

    // ── WorkflowDef::max_iterations_for_step ─────────────────────────────────

    #[test]
    fn max_iterations_for_step_found_in_do_while() {
        let wf = simple_wf(vec![do_while_node("reviewer", 5, vec![call("reviewer")])]);
        assert_eq!(wf.max_iterations_for_step("reviewer"), Some(5));
    }

    #[test]
    fn max_iterations_for_step_found_in_while() {
        let wf = simple_wf(vec![
            call("reviewer"),
            while_node("reviewer", 3, vec![call("fix")]),
        ]);
        assert_eq!(wf.max_iterations_for_step("reviewer"), Some(3));
    }

    #[test]
    fn max_iterations_for_step_not_found_returns_none() {
        let wf = simple_wf(vec![call("a"), call("b")]);
        assert_eq!(wf.max_iterations_for_step("a"), None);
    }

    #[test]
    fn max_iterations_for_step_nested_loop() {
        let inner = do_while_node("inner", 2, vec![call("inner")]);
        let outer = while_node("outer", 10, vec![call("outer"), inner]);
        let wf = simple_wf(vec![outer]);
        assert_eq!(wf.max_iterations_for_step("inner"), Some(2));
        assert_eq!(wf.max_iterations_for_step("outer"), Some(10));
    }

    // ── count_nodes ──────────────────────────────────────────────────────────

    #[test]
    fn count_nodes_flat_list() {
        let nodes = vec![call("a"), call("b")];
        assert_eq!(count_nodes(&nodes), 2);
    }

    #[test]
    fn count_nodes_parallel_counts_calls() {
        let parallel = WorkflowNode::Parallel(ParallelNode {
            fail_fast: true,
            min_success: None,
            calls: vec![
                AgentRef::Name("a".to_string()),
                AgentRef::Name("b".to_string()),
            ],
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries: HashMap::new(),
            call_require_output: Default::default(),
            resource: None,
        });
        let nodes = vec![parallel];
        assert_eq!(count_nodes(&nodes), 3); // 1 parallel node + 2 calls
    }

    #[test]
    fn count_nodes_recursive_into_if_body() {
        let nested = if_node("a", "done", vec![call("b"), call("c")]);
        assert_eq!(count_nodes(&[nested]), 3); // if + 2 body
    }

    // ── collect_agent_names ───────────────────────────────────────────────────

    #[test]
    fn collect_agent_names_flat_call_nodes() {
        let nodes = vec![call("agent_a"), call("agent_b")];
        let refs = collect_agent_names(&nodes);
        let names: Vec<&str> = refs.iter().map(|r| r.label()).collect();
        assert!(names.contains(&"agent_a"));
        assert!(names.contains(&"agent_b"));
    }

    fn optional_call(agent: &str, on_fail: Option<&str>) -> WorkflowNode {
        let WorkflowNode::Call(mut c) = call(agent) else {
            unreachable!()
        };
        c.optional = true;
        c.on_fail = on_fail.map(|a| OnFail::Agent(AgentRef::Name(a.to_string())));
        WorkflowNode::Call(c)
    }

    #[test]
    fn collect_agent_names_leaves_out_optional_agent_but_keeps_on_fail() {
        let nodes = vec![call("req"), optional_call("hook", Some("fixer"))];
        let names: Vec<String> = collect_agent_names(&nodes)
            .iter()
            .map(|r| r.label().to_string())
            .collect();
        assert!(names.contains(&"req".to_string()));
        assert!(names.contains(&"fixer".to_string()));
        assert!(!names.contains(&"hook".to_string()));
    }

    #[test]
    fn collect_optional_agent_names_finds_nested() {
        let nested = WorkflowNode::Do(DoNode {
            output: None,
            with: vec![],
            body: vec![optional_call("inner_hook", Some("fixer"))],
        });
        let nodes = vec![call("req"), optional_call("hook", None), nested];
        let names: Vec<String> = collect_optional_agent_names(&nodes)
            .iter()
            .map(|r| r.label().to_string())
            .collect();
        assert_eq!(names, vec!["hook".to_string(), "inner_hook".to_string()]);
    }

    #[test]
    fn collect_agent_names_deduplication_when_sorted() {
        let nodes = vec![call("agent_a"), call("agent_a"), call("agent_b")];
        let mut refs = collect_agent_names(&nodes);
        refs.sort();
        refs.dedup();
        assert_eq!(refs.len(), 2);
    }

    #[test]
    fn collect_agent_names_parallel_node() {
        let parallel = WorkflowNode::Parallel(ParallelNode {
            fail_fast: true,
            min_success: None,
            calls: vec![
                AgentRef::Name("par_a".to_string()),
                AgentRef::Name("par_b".to_string()),
            ],
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries: HashMap::new(),
            call_require_output: Default::default(),
            resource: None,
        });
        let refs = collect_agent_names(&[parallel]);
        let names: Vec<&str> = refs.iter().map(|r| r.label()).collect();
        assert!(names.contains(&"par_a"));
        assert!(names.contains(&"par_b"));
    }

    #[test]
    fn collect_all_agent_refs_deduplicates_and_sorts() {
        let wf = simple_wf(vec![call("z_agent"), call("a_agent"), call("z_agent")]);
        let refs = wf.collect_all_agent_refs();
        assert_eq!(refs.len(), 2);
        assert_eq!(refs[0].label(), "a_agent");
        assert_eq!(refs[1].label(), "z_agent");
    }

    // ── collect_snippet_refs ──────────────────────────────────────────────────

    #[test]
    fn collect_snippet_refs_from_call_with() {
        let nodes = vec![call_with_snippets("agent", &["ctx_a", "ctx_b"])];
        let refs = collect_snippet_refs(&nodes);
        assert!(refs.contains(&"ctx_a".to_string()));
        assert!(refs.contains(&"ctx_b".to_string()));
    }

    #[test]
    fn collect_all_snippet_refs_deduplicates() {
        let wf = simple_wf(vec![
            call_with_snippets("a", &["shared"]),
            call_with_snippets("b", &["shared", "unique"]),
        ]);
        let refs = wf.collect_all_snippet_refs();
        assert_eq!(refs.iter().filter(|s| *s == "shared").count(), 1);
        assert_eq!(refs.len(), 2);
    }

    // ── collect_workflow_refs ─────────────────────────────────────────────────

    #[test]
    fn collect_workflow_refs_from_call_workflow() {
        let nodes = vec![call_workflow("child_wf"), call_workflow("other_wf")];
        let refs = collect_workflow_refs(&nodes);
        assert!(refs.contains(&"child_wf".to_string()));
        assert!(refs.contains(&"other_wf".to_string()));
    }

    #[test]
    fn collect_workflow_refs_skips_call_nodes() {
        let nodes = vec![call("agent"), call_workflow("child_wf")];
        let refs = collect_workflow_refs(&nodes);
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0], "child_wf");
    }

    // ── collect_schema_refs ───────────────────────────────────────────────────

    #[test]
    fn collect_schema_refs_from_call_output() {
        let nodes = vec![call_with_output("agent", "my_schema")];
        let refs = collect_schema_refs(&nodes);
        assert!(refs.contains(&"my_schema".to_string()));
    }

    #[test]
    fn collect_all_schema_refs_deduplicates() {
        let wf = simple_wf(vec![
            call_with_output("a", "schema"),
            call_with_output("b", "schema"),
        ]);
        let refs = wf.collect_all_schema_refs();
        assert_eq!(refs.iter().filter(|s| *s == "schema").count(), 1);
    }

    // ── collect_as_identities ─────────────────────────────────────────────────

    #[test]
    fn collect_as_identities_from_call_nodes() {
        let nodes = vec![call_with_identity("agent", "bot-app")];
        let names = collect_as_identities(&nodes);
        assert!(names.contains(&"bot-app".to_string()));
    }

    #[test]
    fn collect_all_as_identities_deduplicates() {
        let wf = simple_wf(vec![
            call_with_identity("a", "bot"),
            call_with_identity("b", "bot"),
        ]);
        let names = wf.collect_all_as_identities();
        assert_eq!(names.iter().filter(|n| *n == "bot").count(), 1);
    }

    // ── collect_plugin_dirs ───────────────────────────────────────────────────

    #[test]
    fn collect_plugin_dirs_from_call_nodes() {
        let nodes = vec![call_with_plugin_dirs("agent", &["/opt/plugins"])];
        let dirs = collect_plugin_dirs(&nodes);
        assert!(dirs.contains(&"/opt/plugins".to_string()));
    }

    #[test]
    fn collect_all_plugin_dirs_deduplicates() {
        let wf = simple_wf(vec![
            call_with_plugin_dirs("a", &["/opt/shared"]),
            call_with_plugin_dirs("b", &["/opt/shared", "/opt/unique"]),
        ]);
        let dirs = wf.collect_all_plugin_dirs();
        assert_eq!(dirs.iter().filter(|d| *d == "/opt/shared").count(), 1);
        assert_eq!(dirs.len(), 2);
    }

    // ── AgentRef::step_key ────────────────────────────────────────────────────

    #[test]
    fn agent_ref_name_step_key_returns_name() {
        let r = AgentRef::Name("my_agent".to_string());
        assert_eq!(r.step_key(), "my_agent");
    }

    #[test]
    fn agent_ref_path_step_key_returns_file_stem() {
        let r = AgentRef::Path(".claude/agents/plan.md".to_string());
        assert_eq!(r.step_key(), "plan");
    }

    #[test]
    fn agent_ref_label_returns_inner_string() {
        assert_eq!(AgentRef::Name("foo".to_string()).label(), "foo");
        assert_eq!(
            AgentRef::Path("bar/baz.md".to_string()).label(),
            "bar/baz.md"
        );
    }

    // ── Schedule serde ────────────────────────────────────────────────────────

    #[test]
    fn schedule_round_trips_and_is_skipped_when_absent() {
        let mut wf = simple_wf(vec![]);
        let json = serde_json::to_string(&wf).unwrap();
        assert!(!json.contains("schedule"));
        let back: WorkflowDef = serde_json::from_str(&json).unwrap();
        assert!(back.schedule.is_none());

        wf.trigger = WorkflowTrigger::Scheduled;
        wf.schedule = Some(Schedule {
            spec: ScheduleSpec::Every { seconds: 900 },
            timezone: None,
        });
        let back: WorkflowDef = serde_json::from_str(&serde_json::to_string(&wf).unwrap()).unwrap();
        assert_eq!(back.schedule, wf.schedule);

        wf.schedule = Some(Schedule {
            spec: ScheduleSpec::Cron {
                expr: "0 8 * * 1-5".into(),
            },
            timezone: Some("America/New_York".into()),
        });
        let back: WorkflowDef = serde_json::from_str(&serde_json::to_string(&wf).unwrap()).unwrap();
        assert_eq!(back.schedule, wf.schedule);
    }

    #[test]
    fn schedule_accessors() {
        let every = Schedule {
            spec: ScheduleSpec::Every { seconds: 90 },
            timezone: None,
        };
        assert_eq!(every.interval(), Some(std::time::Duration::from_secs(90)));
        assert_eq!(every.cron(), None);
        let cron = Schedule {
            spec: ScheduleSpec::Cron {
                expr: "* * * * *".into(),
            },
            timezone: None,
        };
        assert_eq!(cron.interval(), None);
        assert_eq!(cron.cron(), Some("* * * * *"));
    }

    // ── WorkflowTrigger serde ─────────────────────────────────────────────────

    #[test]
    fn workflow_trigger_serde_round_trip() {
        for (variant, expected_json) in [
            (WorkflowTrigger::Manual, r#""manual""#),
            (WorkflowTrigger::Pr, r#""pr""#),
            (WorkflowTrigger::Scheduled, r#""scheduled""#),
        ] {
            let json = serde_json::to_string(&variant).unwrap();
            assert_eq!(json, expected_json, "display mismatch for {variant:?}");
            let back: WorkflowTrigger = serde_json::from_str(&json).unwrap();
            assert_eq!(back, variant);
        }
    }

    // ── Enum serde round-trips ────────────────────────────────────────────────

    #[test]
    fn on_max_iter_serde_round_trip() {
        let json = serde_json::to_string(&OnMaxIter::Continue).unwrap();
        assert_eq!(json, r#""continue""#);
        let back: OnMaxIter = serde_json::from_str(&json).unwrap();
        assert_eq!(back, OnMaxIter::Continue);
    }

    #[test]
    fn on_timeout_serde_round_trip() {
        let json = serde_json::to_string(&OnTimeout::Fail).unwrap();
        let back: OnTimeout = serde_json::from_str(&json).unwrap();
        assert_eq!(back, OnTimeout::Fail);
    }

    #[test]
    fn on_child_fail_serde_all_variants() {
        for variant in [
            OnChildFail::Halt,
            OnChildFail::Continue,
            OnChildFail::SkipDependents,
        ] {
            let json = serde_json::to_string(&variant).unwrap();
            let back: OnChildFail = serde_json::from_str(&json).unwrap();
            assert_eq!(back, variant);
        }
    }

    #[test]
    fn on_cycle_serde_all_variants() {
        for variant in [OnCycle::Fail, OnCycle::Warn] {
            let json = serde_json::to_string(&variant).unwrap();
            let back: OnCycle = serde_json::from_str(&json).unwrap();
            assert_eq!(back, variant);
        }
    }

    #[test]
    fn approval_mode_serde_all_variants() {
        for variant in [ApprovalMode::MinApprovals, ApprovalMode::ReviewDecision] {
            let json = serde_json::to_string(&variant).unwrap();
            let back: ApprovalMode = serde_json::from_str(&json).unwrap();
            assert_eq!(back, variant);
        }
    }

    #[test]
    fn on_fail_action_serde_all_variants() {
        for variant in [OnFailAction::Fail, OnFailAction::Continue] {
            let json = serde_json::to_string(&variant).unwrap();
            let back: OnFailAction = serde_json::from_str(&json).unwrap();
            assert_eq!(back, variant);
        }
    }

    #[test]
    fn on_fail_agent_variant_serde() {
        let val = OnFail::Agent(AgentRef::Name("fallback".to_string()));
        let json = serde_json::to_string(&val).unwrap();
        assert!(json.contains("agent"), "got: {json}");
        let back: OnFail = serde_json::from_str(&json).unwrap();
        assert_eq!(back, OnFail::Agent(AgentRef::Name("fallback".to_string())));
    }

    #[test]
    fn on_fail_continue_variant_serde() {
        let json = serde_json::to_string(&OnFail::Continue).unwrap();
        let back: OnFail = serde_json::from_str(&json).unwrap();
        assert_eq!(back, OnFail::Continue);
    }

    #[test]
    fn input_type_serde_all_variants() {
        assert_eq!(
            serde_json::to_string(&InputType::String).unwrap(),
            r#""string""#
        );
        assert_eq!(
            serde_json::to_string(&InputType::Boolean).unwrap(),
            r#""boolean""#
        );
    }

    // ── Script node helper ────────────────────────────────────────────────────

    #[test]
    fn script_node_collect_included_in_total() {
        let wf = simple_wf(vec![script_node("lint", "./scripts/lint.sh")]);
        assert_eq!(wf.total_nodes(), 1);
    }

    /// Definition snapshots stored before `resource` existed (#284) still load, with no
    /// resource on any step.
    #[test]
    fn snapshot_without_resource_still_deserializes() {
        let src = r#"workflow wf {
  call a { resource = "x" }
  call workflow w { resource = "y" }
  script s { run = "x.sh" resource = "z" }
  parallel { resource = "p"
    call b }
  foreach f { over = tickets max_parallel = 1 workflow = w resource = "q" }
}"#;
        let def = crate::dsl::parse_workflow_str(src, "t.wf").expect("parses");
        let mut json = serde_json::to_value(&def).expect("serializes");
        fn strip(v: &mut serde_json::Value) -> usize {
            match v {
                serde_json::Value::Object(m) => {
                    let mut n = usize::from(m.remove("resource").is_some());
                    for child in m.values_mut() {
                        n += strip(child);
                    }
                    n
                }
                serde_json::Value::Array(a) => a.iter_mut().map(strip).sum(),
                _ => 0,
            }
        }
        assert_eq!(strip(&mut json), 5, "every step stored a resource");
        let old: WorkflowDef = serde_json::from_value(json).expect("an old snapshot loads");
        for node in &old.body {
            let resource = match node {
                WorkflowNode::Call(n) => &n.resource,
                WorkflowNode::CallWorkflow(n) => &n.resource,
                WorkflowNode::Script(n) => &n.resource,
                WorkflowNode::Parallel(n) => &n.resource,
                WorkflowNode::ForEach(n) => &n.resource,
                other => panic!("unexpected node {other:?}"),
            };
            assert!(resource.is_none());
        }
    }
}
