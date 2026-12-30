use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::cancellation::CancellationToken;
use crate::constants::FLOW_OUTPUT_INSTRUCTION;
use crate::dsl::{OnFail, WorkflowDef, WorkflowNode};
use crate::engine_error::{EngineError, Result};
use crate::events::{EngineEvent, EventSink};
use crate::extensions::{
    Extensions, LlmRunMetrics, PriorStepAttempt, RunFailureCause, RunStopCause,
};
use crate::output_schema::OutputSchema;
use crate::status::{WorkflowRunStatus, WorkflowStepStatus};
use crate::traits::action_executor::ActionRegistry;
use crate::traits::gate_resolver::GateResolverRegistry;
use crate::traits::item_provider::ItemProviderRegistry;
use crate::traits::persistence::prelude::*;
use crate::traits::persistence::RunStatusWrite;
use crate::traits::run_context::RunContext;
use crate::traits::script_env_provider::ScriptEnvProvider;
use crate::types::{
    ContextEntry, StepKey, StepResult, WorkflowExecConfig, WorkflowResult, WorkflowRunStep,
};

/// The longest a wait on the engine's thread sleeps before it looks at the run's
/// cancellation token and the host's shutdown flag again.
const WAIT_SLICE: Duration = Duration::from_millis(50);

/// One recorded occurrence of a step in an iteration.
#[derive(Clone, Default)]
struct Occurrence {
    /// The latest completed row, when the occurrence completed.
    completed: Option<WorkflowRunStep>,
    /// The latest failed row that has a `child_run_id`, kept only when the occurrence
    /// did not complete.
    last_failed: Option<PriorStepAttempt>,
    /// The latest `waiting` row, kept only when the occurrence did not complete: a gate
    /// (one that carries a `gate_type`), or a `call workflow` or `foreach` step whose child
    /// run suspended. A gate resumed after a takeover, or a resumed `call workflow` or
    /// `foreach`, reuses it. It is also the `failed` row of a gate whose rejection no
    /// engine has acted on yet (see [`is_unhandled_rejection`]).
    waiting: Option<WorkflowRunStep>,
    /// The occurrence's failed rows, kept only when it did not complete. A run resumed
    /// from a pause continues the retries and the turn-limit count from them.
    failed: FailedAttempts,
}

/// What the failed rows of an occurrence say, for a run resumed from a pause.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct FailedAttempts {
    /// How many attempts failed (the failed rows).
    pub(crate) count: u32,
    /// The cause of the latest failed row, whether or not it has a `child_run_id`.
    pub(crate) last_cause: Option<crate::types::StepFailureCause>,
}

impl FailedAttempts {
    fn of(rows: &[WorkflowRunStep]) -> Self {
        Self {
            count: rows
                .iter()
                .filter(|r| r.status == WorkflowStepStatus::Failed)
                .count() as u32,
            last_cause: latest_failed(rows, |_| true).and_then(|r| r.failure_cause.clone()),
        }
    }
}

impl Occurrence {
    fn is_completed(&self) -> bool {
        self.completed.is_some()
    }
}

/// Pre-loaded context for resuming a workflow run.
///
/// Saved step rows are matched by occurrence: the n-th time a step name reaches
/// its skip check in an iteration is matched to the n-th recorded run of that
/// name in that iteration. Build it with [`ResumeContext::from_steps`].
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct ResumeContext {
    /// (name, iteration) -> one slot per recorded occurrence, in position order;
    /// carrying the completed row when that occurrence completed.
    occurrences: HashMap<String, HashMap<u32, Vec<Occurrence>>>,
    /// (name, iteration) -> how many occurrences this resumed run has claimed so far.
    cursors: HashMap<StepKey, usize>,
    /// How many steps this resumed run has actually executed (claims that found no
    /// completed row).
    executed: usize,
    /// Who had asked for the pause this resume ends, when the run was paused
    /// ([`WaitingOn::Paused`](crate::types::WaitingOn::Paused)): the engine emits
    /// `RunUnpaused` with it after `RunResumed`.
    pub(crate) unpaused_by: Option<String>,
}

impl ResumeContext {
    /// Group saved step rows (of every status) into occurrences.
    ///
    /// For one `(name, iteration)`, rows are grouped by `position` (retry attempts
    /// share their occurrence's position) and each group is one occurrence, ordered
    /// by position. An occurrence is completed when any of its rows is; the latest
    /// completed row is kept. Positions are assumed to be deterministic up to the
    /// interruption point. After a `while` fast-forward later positions shift, so
    /// only their rank is used, never the absolute value.
    pub fn from_steps(steps: Vec<WorkflowRunStep>) -> Self {
        Self::from_steps_waiting_at(steps, None)
    }

    /// [`from_steps`](Self::from_steps) for a run whose stored `waiting_on` names one of its
    /// own gates: `gate_step_id` is that gate's step row. When the gate was rejected while no
    /// engine ran, its row is kept as the occurrence's waiting row, so the resumed gate acts
    /// on the rejection instead of asking again.
    pub(crate) fn from_steps_waiting_at(
        steps: Vec<WorkflowRunStep>,
        gate_step_id: Option<&str>,
    ) -> Self {
        let mut grouped: HashMap<String, HashMap<u32, BTreeMap<i64, Vec<WorkflowRunStep>>>> =
            HashMap::new();
        for s in steps {
            grouped
                .entry(s.step_name.clone())
                .or_default()
                .entry(s.iteration as u32)
                .or_default()
                .entry(s.position)
                .or_default()
                .push(s);
        }
        let occurrences = grouped
            .into_iter()
            .map(|(name, by_iter)| {
                let by_iter = by_iter
                    .into_iter()
                    .map(|(iter, by_pos)| {
                        let slots = by_pos
                            .into_values()
                            .map(|rows| {
                                let last_failed = latest_failed_attempt(&rows);
                                let failed = FailedAttempts::of(&rows);
                                let waiting = rows
                                    .iter()
                                    .filter(|r| {
                                        r.status == WorkflowStepStatus::Waiting
                                            || is_unhandled_rejection(r, gate_step_id)
                                    })
                                    .max_by(|a, b| {
                                        (&a.started_at, &a.id).cmp(&(&b.started_at, &b.id))
                                    })
                                    .cloned();
                                let mut done: Vec<WorkflowRunStep> = rows
                                    .into_iter()
                                    .filter(|r| r.status == WorkflowStepStatus::Completed)
                                    .collect();
                                if done.len() > 1 {
                                    tracing::warn!(
                                        "resume: step '{name}:{iter}' has {} completed rows at \
                                         one position; using the latest",
                                        done.len()
                                    );
                                }
                                done.sort_by(|a, b| {
                                    (&a.started_at, &a.id).cmp(&(&b.started_at, &b.id))
                                });
                                let completed = done.pop();
                                let completed_some = completed.is_some();
                                let (last_failed, waiting) = if completed.is_some() {
                                    (None, None)
                                } else {
                                    (last_failed, waiting)
                                };
                                Occurrence {
                                    completed,
                                    last_failed,
                                    waiting,
                                    failed: if completed_some {
                                        FailedAttempts::default()
                                    } else {
                                        failed
                                    },
                                }
                            })
                            .collect();
                        (iter, slots)
                    })
                    .collect();
                (name, by_iter)
            })
            .collect();
        Self {
            occurrences,
            cursors: HashMap::new(),
            executed: 0,
            unpaused_by: None,
        }
    }

    /// (name, iteration) -> the latest completed row, built on demand from the
    /// recorded occurrences.
    ///
    /// The result is an owned copy so that nothing can write to it and expect resume
    /// to honor the change: resume matches saved rows by occurrence and never reads it.
    #[deprecated(
        since = "0.7.2",
        note = "lossy for repeated steps; build with `ResumeContext::from_steps` instead"
    )]
    pub fn step_map(&self) -> HashMap<String, HashMap<u32, WorkflowRunStep>> {
        latest_completed_view(&self.occurrences)
    }

    /// True when no recorded occurrence completed.
    pub fn is_empty(&self) -> bool {
        !self.any_occurrence(Occurrence::is_completed)
    }

    /// True when any recorded occurrence failed and left a `child_run_id` to recover from.
    pub(crate) fn has_prior_failed(&self) -> bool {
        self.any_occurrence(|o| o.last_failed.is_some())
    }

    /// True when any recorded occurrence is still waiting: a gate (its run stopped, or its
    /// engine lost the lease, at the gate), or a step whose child run suspended. A gate
    /// rejected while no engine ran counts too.
    pub(crate) fn has_waiting(&self) -> bool {
        self.any_occurrence(|o| o.waiting.is_some())
    }

    /// True when `pred` holds for any recorded occurrence of any step.
    fn any_occurrence(&self, pred: impl Fn(&Occurrence) -> bool) -> bool {
        self.occurrences
            .values()
            .flat_map(|m| m.values())
            .any(|slots| slots.iter().any(&pred))
    }

    /// The next unclaimed occurrence of `(name, iteration)`.
    fn next_slot(&self, name: &str, iteration: u32) -> Option<&Occurrence> {
        self.occurrences
            .get(name)?
            .get(&iteration)?
            .get(self.cursor(name, iteration))
    }

    fn cursor(&self, name: &str, iteration: u32) -> usize {
        self.cursors
            .get(&(name.to_string(), iteration))
            .copied()
            .unwrap_or(0)
    }

    /// The completed row for the next unclaimed occurrence, without claiming it.
    pub(crate) fn next_completed(&self, name: &str, iteration: u32) -> Option<&WorkflowRunStep> {
        self.next_slot(name, iteration)?.completed.as_ref()
    }

    /// The failed attempt of the next unclaimed occurrence (one that did not complete
    /// but left a failed row with a `child_run_id`), without claiming it.
    pub(crate) fn next_prior_failed(
        &self,
        name: &str,
        iteration: u32,
    ) -> Option<&PriorStepAttempt> {
        self.next_slot(name, iteration)?.last_failed.as_ref()
    }

    /// The failed attempts of the next unclaimed occurrence before a pause, when this
    /// resume ends one: its retries and its turn-limit count go on from there. Empty
    /// otherwise, so a resume of a failed run starts both again. Doesn't claim.
    pub(crate) fn paused_failed(&self, name: &str, iteration: u32) -> FailedAttempts {
        if self.unpaused_by.is_none() {
            return FailedAttempts::default();
        }
        self.next_slot(name, iteration)
            .map(|o| o.failed.clone())
            .unwrap_or_default()
    }

    /// The waiting row of the next unclaimed occurrence (one that did not complete), without
    /// claiming it. A resumed gate, `call workflow` or `foreach` reuses this row instead of
    /// inserting another. For a gate rejected while no engine ran, it is the rejected row.
    pub(crate) fn next_waiting(&self, name: &str, iteration: u32) -> Option<&WorkflowRunStep> {
        self.next_slot(name, iteration)?.waiting.as_ref()
    }

    /// Claim the next occurrence of `(name, iteration)`, returning its completed row
    /// if it completed. Always advances, so the n-th execution matches the n-th record.
    pub(crate) fn claim(&mut self, name: &str, iteration: u32) -> Option<WorkflowRunStep> {
        let row = self.next_completed(name, iteration).cloned();
        if row.is_none() {
            self.executed += 1;
        }
        if self
            .occurrences
            .get(name)
            .is_some_and(|m| m.contains_key(&iteration))
        {
            self.advance(name, iteration, 1);
        }
        row
    }

    /// Number of steps this resumed run has executed so far (claims that missed).
    pub(crate) fn executed(&self) -> usize {
        self.executed
    }

    /// True when any of `names` has a completed occurrence at `iteration`.
    pub(crate) fn has_completed_at(&self, names: &[String], iteration: u32) -> bool {
        names.iter().any(|n| {
            self.occurrences
                .get(n)
                .and_then(|m| m.get(&iteration))
                .is_some_and(|slots| slots.iter().any(Occurrence::is_completed))
        })
    }

    /// Skip `by` occurrences of `(name, iteration)`, for a fast-forwarded `while` loop.
    pub(crate) fn advance(&mut self, name: &str, iteration: u32, by: usize) {
        *self
            .cursors
            .entry((name.to_string(), iteration))
            .or_insert(0) += by;
    }

    /// Iterations of `name` that have at least one completed occurrence.
    pub(crate) fn completed_iterations(&self, name: &str) -> impl Iterator<Item = u32> + '_ {
        self.occurrences.get(name).into_iter().flat_map(|m| {
            m.iter()
                .filter(|(_, slots)| slots.iter().any(Occurrence::is_completed))
                .map(|(i, _)| *i)
        })
    }
}

/// The latest failed row (by [`attempt_recency`]) that `keep` accepts.
fn latest_failed(
    rows: &[WorkflowRunStep],
    keep: impl Fn(&WorkflowRunStep) -> bool,
) -> Option<&WorkflowRunStep> {
    rows.iter()
        .filter(|r| r.status == WorkflowStepStatus::Failed && keep(r))
        .max_by(|a, b| attempt_recency(a).cmp(&attempt_recency(b)))
}

/// The latest failed row with a `child_run_id`, as a [`PriorStepAttempt`].
fn latest_failed_attempt(rows: &[WorkflowRunStep]) -> Option<PriorStepAttempt> {
    latest_failed(rows, |r| r.child_run_id.is_some()).and_then(|r| {
        Some(PriorStepAttempt {
            child_run_id: r.child_run_id.clone()?,
            step_error: r.result_text.clone(),
        })
    })
}

/// Peek the failed attempts of the next unclaimed occurrence of `step_key` before the
/// pause this resume ends. Call before the skip check, because claiming advances the
/// cursor.
pub(crate) fn peek_paused_failed(
    state: &ExecutionState,
    step_key: &str,
    iteration: u32,
) -> FailedAttempts {
    state
        .resume_ctx
        .as_ref()
        .map(|c| c.paused_failed(step_key, iteration))
        .unwrap_or_default()
}

/// Peek the failed earlier attempt of the next unclaimed occurrence of `step_key`.
/// Call before the skip check, because claiming advances the cursor.
pub(crate) fn peek_prior_failed_attempt(
    state: &ExecutionState,
    step_key: &str,
    iteration: u32,
) -> Option<PriorStepAttempt> {
    state
        .resume_ctx
        .as_ref()?
        .next_prior_failed(step_key, iteration)
        .cloned()
}

/// Whether `row` is a gate's rejection that no engine has acted on. `gate_step_id` is the
/// gate row the run still says it waits at: an engine clears that wait when it acts on a
/// decision, so a rejection that already failed the run doesn't match. `gate_approved_by`
/// without `gate_approved_at` tells a rejection from a timeout or a cancel.
fn is_unhandled_rejection(row: &WorkflowRunStep, gate_step_id: Option<&str>) -> bool {
    gate_step_id == Some(row.id.as_str())
        && row.status == WorkflowStepStatus::Failed
        && row.gate_type.is_some()
        && row.gate_approved_by.is_some()
        && row.gate_approved_at.is_none()
}

/// Last completed row per `(name, iteration)`, for the deprecated `step_map` view.
fn latest_completed_view(
    occurrences: &HashMap<String, HashMap<u32, Vec<Occurrence>>>,
) -> HashMap<String, HashMap<u32, WorkflowRunStep>> {
    occurrences
        .iter()
        .map(|(name, by_iter)| {
            let rows = by_iter
                .iter()
                .filter_map(|(iter, slots)| {
                    slots
                        .iter()
                        .rev()
                        .find_map(|s| s.completed.clone())
                        .map(|r| (*iter, r))
                })
                .collect();
            (name.clone(), rows)
        })
        .collect()
}

/// Mutable runtime state for a workflow execution — no conductor-core deps.
#[derive(Clone)]
pub struct ExecutionState {
    pub persistence: Arc<dyn WorkflowPersistence>,
    pub action_registry: Arc<ActionRegistry>,
    pub script_env_provider: Arc<dyn ScriptEnvProvider>,
    pub workflow_run_id: String,
    pub workflow_name: String,
    /// Shared per-run context carrying injected variables and working directory.
    /// `Arc` (not `Box`) because `ExecutionState` derives `Clone` for `fork_child`.
    pub run_ctx: Arc<dyn RunContext>,
    /// Extra plugin directories for the executor. Not part of `RunContext`
    /// because `Vec<String>` doesn't fit the `HashMap<&'static str, String>`
    /// injected-variables contract, and only executor code reads it.
    pub extra_plugin_dirs: Vec<String>,
    pub model: Option<String>,
    pub exec_config: WorkflowExecConfig,
    pub inputs: HashMap<String, String>,
    pub parent_run_id: String,
    pub depth: u32,
    pub target_label: Option<String>,
    // Runtime
    pub step_results: HashMap<String, StepResult>,
    pub contexts: Vec<ContextEntry>,
    pub position: i64,
    pub all_succeeded: bool,
    pub total_cost: f64,
    pub total_turns: i64,
    pub total_duration_ms: i64,
    pub total_input_tokens: i64,
    pub total_output_tokens: i64,
    pub total_cache_read_input_tokens: i64,
    pub total_cache_creation_input_tokens: i64,
    pub has_llm_metrics: bool,
    pub last_gate_feedback: Option<String>,
    /// Feedback (or joined selections) of each decided gate, by gate name; the latest
    /// iteration wins. `None` means the gate was decided without feedback. Exposed to
    /// prompts as `{{<gate>.feedback}}`.
    pub gate_feedback_by_gate: HashMap<String, Option<String>>,
    pub block_output: Option<String>,
    pub block_with: Vec<String>,
    pub resume_ctx: Option<ResumeContext>,
    pub default_as_identity: Option<String>,
    /// Gate resolvers polled while a gate waits. The engine overwrites this with its own
    /// registry in `FlowEngine::run_inner`, so any value supplied by the caller is replaced;
    /// hosts building the struct by hand write `gate_resolvers: Default::default()`.
    pub gate_resolvers: Arc<GateResolverRegistry>,
    pub triggered_by_hook: bool,
    /// Schema resolver callback — (schema_name) → OutputSchema.
    /// The host closes over working_dir and repo_path at construction time.
    ///
    /// To resolve schemas in the same order as every other pipeline file, build the
    /// closure on [`crate::lookup::PipelineLayers`]: `find_first` over
    /// `[<cfg>/workflows/<wf>/schemas, <cfg>/schemas]` (or `resolve_relative` for a path
    /// reference), with the host's `FallbackRoots`. Repo schemas then shadow fallback
    /// schemas and fallback hits are contained in their root.
    #[allow(clippy::type_complexity)]
    pub schema_resolver: Option<Arc<dyn Fn(&str) -> Result<OutputSchema> + Send + Sync>>,
    /// Runner for child workflows (call workflow nodes).
    pub child_runner: Option<Arc<dyn ChildWorkflowRunner>>,
    pub last_heartbeat_at: Arc<AtomicI64>,
    pub registry: Arc<ItemProviderRegistry>,
    /// Event sinks — slice shared cheaply across sub-workflow states.
    pub event_sinks: Arc<[Arc<dyn EventSink>]>,
    /// Cancellation token for this run. Checked at each step boundary.
    pub cancellation: CancellationToken,
    /// The executor label and step_id of the currently executing action, if any.
    /// Written by execute_call before dispatch; read by FlowEngine::cancel_run()
    /// to fire-and-forget executor.cancel().
    pub current_execution_id: Arc<Mutex<Option<(String, String)>>>,
    /// Lease token held by this engine instance after a successful acquire_lease().
    /// Used by PRs 3–5 for refresh and generation checks.
    pub owner_token: Option<String>,
    pub lease_generation: Option<i64>,
    /// The run's pool places (#284). The engine fills in its pool store when the run
    /// starts; hosts building the struct by hand write `pools: Default::default()`.
    pub pools: crate::pools::RunPools,
}

/// An input the parent names whose value is one placeholder without a value.
///
/// `scope = "{{review_scope}}"`: input `scope`, variable `review_scope`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsetInput {
    pub input: String,
    pub variable: String,
}

/// Input parameters for child workflow execution.
pub struct ChildWorkflowInput {
    pub inputs: HashMap<String, String>,
    /// Inputs the parent names whose variable has no value. They are not in `inputs`, so
    /// the child's declaration decides (see [`ChildWorkflowInput::fill_declared_inputs`]).
    /// A host can refuse a child it can't run without one of them.
    pub unset_inputs: Vec<UnsetInput>,
    pub iteration: u32,
    pub as_identity: Option<String>,
    pub depth: u32,
    pub parent_step_id: Option<String>,
    /// Child token derived from the parent run's cancellation token.
    /// The child runner sets this as the child `ExecutionState.cancellation`
    /// so that cancelling the parent automatically cancels in-progress child runs.
    pub cancellation: CancellationToken,
}

impl ChildWorkflowInput {
    /// Apply `child`'s input declarations to [`inputs`](Self::inputs), as a run started
    /// without those inputs would: a `default`, `false` for a boolean, or no value. A
    /// missing required input is an error that names the child and the input and, when the
    /// parent left it out because its variable has no value, that variable:
    ///
    /// `child workflow 'review-pr': required input 'scope' has no value: {{review_scope}} is not set in the parent`
    ///
    /// The engine never loads the child's definition, so a [`ChildWorkflowRunner`] calls
    /// this once it has.
    pub fn fill_declared_inputs(&mut self, child: &WorkflowDef) -> Result<()> {
        apply_child_declarations(
            &child.name,
            &child.inputs,
            &mut self.inputs,
            &self.unset_inputs,
        )
    }
}

/// The one place a child's input declarations are applied and the required-input error is
/// worded; [`ChildWorkflowInput::fill_declared_inputs`] and [`resolve_child_inputs`] both
/// call it.
fn apply_child_declarations(
    child_name: &str,
    decls: &[crate::dsl::InputDecl],
    inputs: &mut HashMap<String, String>,
    unset: &[UnsetInput],
) -> Result<()> {
    crate::dsl::fill_declared_inputs(decls, inputs).map_err(|name| {
        let base = format!("child workflow '{child_name}': required input '{name}' has no value");
        match unset.iter().find(|u| u.input == name) {
            Some(u) => EngineError::Workflow(format!(
                "{base}: {{{{{}}}}} is not set in the parent",
                u.variable
            )),
            None => EngineError::Workflow(base),
        }
    })
}

/// Subset of `ExecutionState` exposed to `ChildWorkflowRunner` implementations.
///
/// The full `ExecutionState` carries the engine's mutable runtime — registries,
/// accumulators, schema resolver, position pointer, cancellation token —
/// none of which a harness needs to spawn a child workflow run. Passing it
/// across the trait boundary makes every `ExecutionState` field rename or
/// restructuring a breaking change for every `ChildWorkflowRunner` implementor.
///
/// `ChildWorkflowContext` is the narrow, stable surface: every field listed
/// here is something the bridge actually reads when constructing the child
/// run. Build via [`ExecutionState::child_workflow_context`].
#[non_exhaustive]
#[derive(Clone)]
pub struct ChildWorkflowContext {
    pub run_ctx: Arc<dyn RunContext>,
    pub extra_plugin_dirs: Vec<String>,
    pub workflow_run_id: String,
    pub model: Option<String>,
    pub exec_config: WorkflowExecConfig,
    pub inputs: HashMap<String, String>,
    pub event_sinks: Arc<[Arc<dyn EventSink>]>,
    /// The pools the parent run and its ancestors hold places in. A child step that needs
    /// one of them uses that place instead of taking its own, so a parent holding a
    /// capacity-1 pool never blocks its child. [`FlowEngine::run_child`] and
    /// [`FlowEngine::resume_child`] copy it into the child run.
    ///
    /// [`FlowEngine::run_child`]: crate::FlowEngine::run_child
    /// [`FlowEngine::resume_child`]: crate::FlowEngine::resume_child
    pub held_pools: Vec<crate::types::PoolKey>,
    /// Set when the parent runs its `always` block: the child waits in-process for a full
    /// pool instead of suspending.
    pub never_suspend: bool,
    /// The run tree's share of its root's
    /// [`gate_place`](crate::types::WorkflowExecConfig::gate_place), empty when it has none.
    /// [`FlowEngine::run_child`](crate::FlowEngine::run_child) and
    /// [`FlowEngine::resume_child`](crate::FlowEngine::resume_child) copy it into the child
    /// run. It works within one process only: a child run in another process neither keeps
    /// the place while it works nor gives it back at a gate.
    pub gate_hold: crate::pools::GateHold,
}

impl ChildWorkflowContext {
    pub fn new(
        run_ctx: Arc<dyn RunContext>,
        extra_plugin_dirs: Vec<String>,
        workflow_run_id: String,
        model: Option<String>,
        exec_config: WorkflowExecConfig,
        inputs: HashMap<String, String>,
        event_sinks: Arc<[Arc<dyn EventSink>]>,
    ) -> Self {
        Self {
            run_ctx,
            extra_plugin_dirs,
            workflow_run_id,
            model,
            exec_config,
            inputs,
            event_sinks,
            held_pools: Vec::new(),
            never_suspend: false,
            gate_hold: Default::default(),
        }
    }

    /// Set the pools the parent run tree holds places in (see
    /// [`held_pools`](Self::held_pools)).
    pub fn with_held_pools(mut self, held_pools: Vec<crate::types::PoolKey>) -> Self {
        self.held_pools = held_pools;
        self
    }

    /// Set whether the child waits in-process for a full pool instead of suspending (see
    /// [`never_suspend`](Self::never_suspend)).
    pub fn with_never_suspend(mut self, never_suspend: bool) -> Self {
        self.never_suspend = never_suspend;
        self
    }

    /// Set the run tree's share of its root's gate place (see
    /// [`gate_hold`](Self::gate_hold)).
    pub fn with_gate_hold(mut self, gate_hold: crate::pools::GateHold) -> Self {
        self.gate_hold = gate_hold;
        self
    }
}

/// Trait for executing child workflows — allows conductor-core to inject its adapter.
pub trait ChildWorkflowRunner: Send + Sync {
    fn execute_child(
        &self,
        workflow_name: &str,
        parent_ctx: &ChildWorkflowContext,
        params: ChildWorkflowInput,
    ) -> Result<WorkflowResult>;

    /// Resume the child run `workflow_run_id`. Implementations that use
    /// [`FlowEngine`](crate::FlowEngine) call
    /// [`FlowEngine::resume_child`](crate::FlowEngine::resume_child), which carries the
    /// pools the parent holds into the child; calling `FlowEngine::resume` instead loses
    /// that, and a child could suspend on a pool its parent holds.
    fn resume_child(
        &self,
        workflow_run_id: &str,
        model: Option<&str>,
        parent_ctx: &ChildWorkflowContext,
    ) -> Result<WorkflowResult>;

    /// The prior child run of `parent_run_id` for `workflow_name` that a resumed parent
    /// should pick up with [`resume_child`](Self::resume_child), or `None` to start a new
    /// one. Offer a failed, stopped, waiting or unfinished run: a stopped child is resumed
    /// and re-runs its stopping step, and a waiting child (one suspended on a pool) goes
    /// on from its waiting step. The engine starts a new child run instead of resuming
    /// one whose status is not [resumable](crate::status::WorkflowRunStatus::is_resumable)
    /// (a completed or cancelled run).
    fn find_resumable_child(
        &self,
        parent_run_id: &str,
        workflow_name: &str,
    ) -> Result<Option<crate::types::WorkflowRun>>;

    /// Report whether a definition of `workflow_name` exists.
    ///
    /// Called for `call workflow` steps marked `optional = true`: `Ok(false)` records the
    /// step as skipped, `Ok(true)` runs it like any other call. It must search the same
    /// roots `execute_child` resolves from, fallback roots included, so the answer can't
    /// disagree with what would actually run. Return `Err` for anything other than a
    /// clean "not found" (an unreadable root, say): an error fails the step rather than
    /// skipping it.
    ///
    /// The default returns an error, because a runner that doesn't implement this can't
    /// say whether the target exists and guessing either way would hide the mismatch.
    fn child_workflow_exists(
        &self,
        workflow_name: &str,
        parent_ctx: &ChildWorkflowContext,
    ) -> Result<bool> {
        let _ = parent_ctx;
        Err(EngineError::Workflow(format!(
            "call workflow '{workflow_name}' is optional, but this ChildWorkflowRunner \
             does not implement child_workflow_exists"
        )))
    }
}

/// Re-acquire the run's lease with `token` and report whether this engine still owns it.
///
/// `Ok(true)` when the lease was renewed (and, if `expected_generation` is given, still
/// has that generation); `Ok(false)` when another engine holds it or the generation
/// changed; `Err` when persistence failed, so ownership is unknown. Shared by the lease
/// refresh thread and [`ExecutionState::verify_lease`]. A renewed lease lasts until
/// `now + ttl_seconds`.
pub(crate) fn lease_still_held(
    persistence: &dyn WorkflowPersistence,
    run_id: &str,
    token: &str,
    ttl_seconds: i64,
    expected_generation: Option<i64>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    Ok(
        match persistence.acquire_lease(run_id, token, ttl_seconds, now)? {
            Some(gen) => expected_generation.is_none_or(|e| gen == e),
            None => false,
        },
    )
}

impl ExecutionState {
    /// Create a fresh heartbeat counter, initialized to 0 so the first tick fires immediately.
    pub fn new_heartbeat() -> Arc<AtomicI64> {
        Arc::new(AtomicI64::new(0))
    }

    /// Read the current lease generation, panicking with a consistent message
    /// if the lease was never acquired. Every executor `update_step` call site
    /// requires a generation, and `FlowEngine::run`/`resume` is the single
    /// entry point that sets it — so a `None` here is a programmer error in
    /// engine construction, not a runtime condition.
    pub fn expect_lease_generation(&self) -> i64 {
        self.lease_generation
            .expect("lease_generation must be set after FlowEngine::run/resume entry")
    }

    /// The lease this engine holds on the run, as `(owner_token, generation)`, for
    /// fenced run-status writes. An error, not a panic, when no lease was acquired.
    pub fn lease_fence(&self) -> Result<(&str, i64)> {
        match (self.owner_token.as_deref(), self.lease_generation) {
            (Some(token), Some(generation)) => Ok((token, generation)),
            _ => Err(EngineError::Workflow(format!(
                "run {}: no lease held; a run-status write needs the engine's lease",
                self.workflow_run_id
            ))),
        }
    }

    /// Confirm this engine still holds the run's lease.
    ///
    /// Re-acquires the lease with this engine's own token (see [`lease_still_held`], shared
    /// with the refresh thread). That renews it when we still own it, and reports loss
    /// when another engine took the run over (for example a host that cleared the lease
    /// owner and resumed the run while this engine was waiting on a gate).
    ///
    /// - Confirmed loss: cancels the token with `LeaseLost` and returns
    ///   `Err(Cancelled(LeaseLost))`. The new owner decides the run's terminal status.
    /// - Persistence error: the loss is only suspected, so returns the error instead.
    ///   Nobody else is known to own the run, and mapping it to `LeaseLost` would skip
    ///   the terminal-status write and leave the run `Running`.
    ///
    /// Unlike the refresh thread's abort, this does not cancel registry steps: it runs on the engine thread itself, inside the
    /// only in-flight step (the gate), and the returned `Err` unwinds that step directly.
    ///
    /// Lets a long wait (a gate) check ownership right before it acts on a decision,
    /// instead of waiting up to `lease_refresh_interval` for the refresh thread.
    /// A no-op when the state holds no owner token.
    pub fn verify_lease(&self) -> Result<()> {
        use crate::cancellation_reason::CancellationReason;

        let (Some(token), Some(expected)) = (self.owner_token.as_deref(), self.lease_generation)
        else {
            return Ok(());
        };
        let held = lease_still_held(
            self.persistence.as_ref(),
            &self.workflow_run_id,
            token,
            self.exec_config.lease_ttl_secs,
            Some(expected),
            chrono::Utc::now(),
        )
        .map_err(|e| {
            EngineError::Persistence(format!(
                "run {}: lease verification failed: {e}",
                self.workflow_run_id
            ))
        })?;
        if held {
            return Ok(());
        }
        tracing::warn!(
            "run {}: lease reclaimed by another engine, aborting",
            self.workflow_run_id
        );
        self.cancellation.cancel(CancellationReason::LeaseLost);
        Err(EngineError::Cancelled(CancellationReason::LeaseLost))
    }

    /// Why a wait on the engine's thread must end now, as an error: the run's token is
    /// cancelled, or the host set the shutdown flag
    /// ([`WorkflowExecConfig::shutdown`]). The flag alone cancels the token with
    /// `EngineShutdown`, so the rest of the engine agrees.
    ///
    /// The flag is read before the token. A host may cancel the token and then set the
    /// flag, so when the flag is seen here the real reason is already on the token. Read the
    /// other way round, a cancel between the two reads would be reported as a shutdown, and
    /// on a child's token that would hide the parent's reason, because a token's own reason
    /// comes first. The engine only reads the flag.
    pub(crate) fn error_if_cancelled_or_shut_down(&self) -> Result<()> {
        use crate::cancellation_reason::CancellationReason;

        let shut_down = self
            .exec_config
            .shutdown
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::SeqCst));
        self.cancellation.error_if_cancelled()?;
        if shut_down {
            tracing::info!(
                "run {}: engine shutdown requested, ending its wait",
                self.workflow_run_id
            );
            self.cancellation.cancel(CancellationReason::EngineShutdown);
            return Err(EngineError::Cancelled(CancellationReason::EngineShutdown));
        }
        Ok(())
    }

    /// Sleep for `duration` in slices of at most [`WAIT_SLICE`], and return the error of
    /// [`error_if_cancelled_or_shut_down`](Self::error_if_cancelled_or_shut_down) as soon as
    /// a check between slices gives one. The first check comes before the first slice.
    pub(crate) fn sleep_unless_cancelled(&self, duration: Duration) -> Result<()> {
        let started = Instant::now();
        loop {
            self.error_if_cancelled_or_shut_down()?;
            let left = duration.saturating_sub(started.elapsed());
            if left.is_zero() {
                return Ok(());
            }
            std::thread::sleep(left.min(WAIT_SLICE));
        }
    }

    /// Throttled heartbeat tick + external cancel check.
    ///
    /// Bumps `last_heartbeat` in persistence at most once every 5 seconds and
    /// polls for cross-process cancellation via `persistence.is_run_cancelled`.
    /// On external cancel, sets `self.cancellation` and returns
    /// `Err(EngineError::Cancelled)`.
    ///
    /// Callers that own the engine main loop use `?` to propagate cancellation
    /// up. Wait loops that need to drain in-flight work (parallel, foreach)
    /// can call this best-effort and rely on `self.cancellation.is_cancelled()`
    /// for their controlled exit — the cancellation token is set by this
    /// helper before the `Err` is returned.
    ///
    /// Without this being called from inside long-running wait loops (parallel
    /// blocks, foreach fan-out), the cancellation check is skipped during
    /// multi-minute waits — see #2731.
    ///
    /// NOTE (#2731/#2796): lease refresh (refresh_lease_loop in flow_engine.rs)
    /// is the load-bearing ownership mechanism. `detect_stuck_workflow_run_ids`
    /// falls back to `started_at` when `last_heartbeat` is NULL (new runs).
    pub fn check_cancellation_throttled(&self) -> Result<()> {
        use crate::cancellation_reason::CancellationReason;

        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_else(|e| {
                tracing::warn!("system clock regressed: {e}; cancellation check suppressed");
                e.duration()
            })
            .as_secs() as i64;
        let last = self.last_heartbeat_at.load(Ordering::Relaxed);
        if now_secs - last < 5 {
            return Ok(());
        }
        self.last_heartbeat_at.store(now_secs, Ordering::Relaxed);
        match self.persistence.is_run_cancelled(&self.workflow_run_id) {
            Ok(true) => {
                tracing::info!(
                    "Workflow run {} cancelled externally, stopping execution",
                    self.workflow_run_id
                );
                self.cancellation
                    .cancel(CancellationReason::UserRequested(None));
                return Err(EngineError::Cancelled(CancellationReason::UserRequested(
                    None,
                )));
            }
            Ok(false) => {}
            Err(e) => {
                tracing::warn!(
                    "Database error during cancellation check for workflow run {}: {}",
                    self.workflow_run_id,
                    e
                );
            }
        }
        Ok(())
    }

    /// Project this state into the narrow surface a `ChildWorkflowRunner`
    /// implementation needs to spawn a child run.
    pub fn child_workflow_context(&self) -> ChildWorkflowContext {
        ChildWorkflowContext {
            run_ctx: Arc::clone(&self.run_ctx),
            extra_plugin_dirs: self.extra_plugin_dirs.clone(),
            workflow_run_id: self.workflow_run_id.clone(),
            model: self.model.clone(),
            // A start place belongs to the run it was given to, never to a child. A gate
            // place is shared through `gate_hold`.
            exec_config: crate::types::WorkflowExecConfig {
                start_place: None,
                gate_place: None,
                ..self.exec_config.clone()
            },
            inputs: self.inputs.clone(),
            event_sinks: Arc::clone(&self.event_sinks),
            held_pools: self.pools.held_for_children(),
            never_suspend: self.pools.never_suspend(),
            gate_hold: self.pools.gate_hold().clone(),
        }
    }

    /// Fork a child execution state from this parent.
    ///
    /// Copies shared configuration (persistence, registries, workflow identity) and resets all
    /// runtime accumulators so the child starts with a clean slate.
    pub fn fork_child(&self, cancellation: CancellationToken) -> ExecutionState {
        let mut child = self.clone();
        child.inputs.clear();
        child.step_results.clear();
        child.contexts.clear();
        child.position = 0;
        child.all_succeeded = true;
        child.total_cost = 0.0;
        child.total_turns = 0;
        child.total_duration_ms = 0;
        child.total_input_tokens = 0;
        child.total_output_tokens = 0;
        child.total_cache_read_input_tokens = 0;
        child.total_cache_creation_input_tokens = 0;
        child.has_llm_metrics = false;
        child.last_gate_feedback = None;
        child.gate_feedback_by_gate.clear();
        child.block_output = None;
        child.block_with.clear();
        child.resume_ctx = None;
        child.triggered_by_hook = false;
        child.last_heartbeat_at = Self::new_heartbeat();
        child.cancellation = cancellation;
        child.current_execution_id = Arc::new(std::sync::Mutex::new(None));
        child.owner_token = None;
        child.lease_generation = None;
        child.pools = self.pools.fork();
        child.exec_config.start_place = None;
        child.exec_config.gate_place = None;
        child
    }

    /// Accumulate individual metrics into this execution state.
    ///
    /// Returns `true` if at least one metric was present and added.
    #[allow(clippy::too_many_arguments)]
    pub fn accumulate_metrics(
        &mut self,
        cost: Option<f64>,
        turns: Option<i64>,
        duration: Option<i64>,
        input_tokens: Option<i64>,
        output_tokens: Option<i64>,
        cache_read: Option<i64>,
        cache_create: Option<i64>,
    ) -> bool {
        let mut changed = false;
        if let Some(c) = cost {
            self.total_cost += c;
            changed = true;
        }
        if let Some(t) = turns {
            self.total_turns += t;
            changed = true;
        }
        if let Some(d) = duration {
            self.total_duration_ms += d;
            changed = true;
        }
        if let Some(t) = input_tokens {
            self.total_input_tokens += t;
            changed = true;
        }
        if let Some(t) = output_tokens {
            self.total_output_tokens += t;
            changed = true;
        }
        if let Some(t) = cache_read {
            self.total_cache_read_input_tokens += t;
            changed = true;
        }
        if let Some(t) = cache_create {
            self.total_cache_creation_input_tokens += t;
            changed = true;
        }
        changed
    }
}

/// Resolve a schema by name using the schema_resolver callback.
pub fn resolve_schema(state: &ExecutionState, name: &str) -> Result<OutputSchema> {
    match &state.schema_resolver {
        Some(resolver) => resolver(name),
        None => Err(EngineError::Workflow(format!(
            "No schema resolver configured — cannot load schema '{name}'"
        ))),
    }
}

/// Emit an engine event to all registered sinks.
///
/// Each sink is called inside `catch_unwind(AssertUnwindSafe(...))`. Panics are
/// logged via `tracing::warn!` and do not abort the run or skip remaining sinks.
pub fn emit_event(state: &ExecutionState, event: EngineEvent) {
    crate::events::emit_to_sinks(&state.workflow_run_id, event, &state.event_sinks);
}

/// Extract completed step keys from a slice of step records.
pub fn completed_keys_from_steps(steps: &[WorkflowRunStep]) -> HashSet<StepKey> {
    steps
        .iter()
        .filter(|s| s.status == WorkflowStepStatus::Completed)
        .map(|s| (s.step_name.clone(), s.iteration as u32))
        .collect()
}

/// Validate required workflow inputs are present and apply default values.
pub fn apply_workflow_input_defaults(
    workflow: &WorkflowDef,
    inputs: &mut HashMap<String, String>,
) -> Result<()> {
    crate::dsl::fill_declared_inputs(&workflow.inputs, inputs).map_err(|name| {
        EngineError::Workflow(format!(
            "Missing required input: '{name}'. Use --input {name}=<value>."
        ))
    })
}

/// How [`write_final_status`] left the run.
#[derive(Debug, PartialEq, Eq)]
enum FinalWrite {
    /// The run has the requested status.
    Written,
    /// The run was `Cancelling`, so it was finished `Cancelled` instead.
    Cancelled,
}

/// Write the run's final status, fenced by this engine's lease. A `LeaseLost` error
/// propagates. When the guard keeps `Cancelling` (a cancel landed while the run
/// finished), the run is finished `Cancelled` instead, as a cancelling run must be.
/// A run that already ended with another status (a host or reaper wrote it mid-run) is
/// an error, so the engine never reports an outcome the store doesn't hold.
fn write_final_status(
    state: &ExecutionState,
    status: WorkflowRunStatus,
    summary: Option<&str>,
    error: Option<&str>,
) -> Result<FinalWrite> {
    let (token, generation) = state.lease_fence()?;
    let run_id = state.workflow_run_id.as_str();
    let write = |status: WorkflowRunStatus| {
        state.persistence.update_run_status_fenced(
            run_id,
            token,
            generation,
            status,
            summary,
            error,
            chrono::Utc::now(),
        )
    };
    let mut requested = status.clone();
    let mut outcome = FinalWrite::Written;
    let mut written = write(requested.clone())?;
    let cancelling = RunStatusWrite::Kept {
        status: WorkflowRunStatus::Cancelling,
    };
    if written == cancelling && status != WorkflowRunStatus::Cancelled {
        tracing::warn!(
            "run {run_id}: cancelled while finishing as {status}; finishing it cancelled"
        );
        requested = WorkflowRunStatus::Cancelled;
        outcome = FinalWrite::Cancelled;
        written = write(requested.clone())?;
    }
    match written {
        RunStatusWrite::Applied => Ok(outcome),
        RunStatusWrite::Kept { status: kept } if kept == requested => {
            tracing::debug!("run {run_id}: already {kept}");
            Ok(outcome)
        }
        RunStatusWrite::Kept { status: kept } => Err(EngineError::Workflow(format!(
            "run {run_id} is {kept}; it could not be finished as {requested}"
        ))),
    }
}

/// Shared orchestration: execute body → always block → build summary → finalize.
pub fn run_workflow_engine(
    state: &mut ExecutionState,
    workflow: &WorkflowDef,
) -> Result<WorkflowResult> {
    // Emit RunStarted or RunResumed (DB write for the run record already happened before this fn).
    if let Some(ctx) = state.resume_ctx.as_ref() {
        let unpaused_by = ctx.unpaused_by.clone();
        emit_event(
            state,
            EngineEvent::RunResumed {
                workflow_name: workflow.name.clone(),
            },
        );
        if let Some(by) = unpaused_by {
            emit_event(state, EngineEvent::RunUnpaused { by });
        }
    } else {
        emit_event(
            state,
            EngineEvent::RunStarted {
                workflow_name: workflow.name.clone(),
            },
        );
    }

    // Execute main body
    let mut body_error: Option<String> = None;
    let mut stop_cause: Option<RunStopCause> = None;
    let mut body_result = execute_nodes(state, &workflow.body, true);
    // A run that must wait for a pool place while its tree has a pause request pauses
    // instead, at the same step, and leaves the pool's line.
    if let Err(EngineError::Suspended(ref suspension)) = body_result {
        if let Some(paused) = crate::pause::pause_instead(state, suspension) {
            body_result = Err(EngineError::Suspended(paused));
        }
    }
    // A run that must wait for a pool place, or whose tree was paused, suspends: no
    // `always` block, no final status. A run already cancelling finishes cancelled instead.
    if let Err(EngineError::Suspended(ref suspension)) = body_result {
        let cancelled = state.cancellation.is_cancelled()
            || state
                .persistence
                .is_run_cancelled(&state.workflow_run_id)
                .unwrap_or_else(|e| {
                    tracing::warn!(
                        "Workflow '{}': could not check for a cancel before suspending: {e}",
                        workflow.name
                    );
                    false
                });
        if cancelled {
            let reason = state
                .cancellation
                .reason()
                .unwrap_or(crate::cancellation_reason::CancellationReason::UserRequested(None));
            body_result = Err(EngineError::Cancelled(reason));
        } else {
            match suspend_run(state, workflow, suspension.clone()) {
                Ok(result) => return Ok(result),
                // Cancelled or taken over while suspending: end as any such run does.
                Err(e @ EngineError::Cancelled(_)) => body_result = Err(e),
                Err(e) => return Err(e),
            }
        }
    }
    if let Err(EngineError::Stopped(ref cause)) = body_result {
        if state.all_succeeded {
            // A deliberate stop: the run ends Stopped, not Failed.
            stop_cause = Some(cause.clone());
        } else {
            // A step failed before the stop, so the run is still broken: it ends
            // Failed, with the stop reason in its summary.
            body_error = Some(format!("workflow stopped: {}", cause.reason));
        }
        state.all_succeeded = false;
    } else if let Err(ref e) = body_result {
        let msg = e.to_string();
        tracing::error!("Body execution error: {msg}");
        state.all_succeeded = false;
        body_error = Some(msg);
        // Mirror LeaseLost onto the cancellation token so FlowEngine::run's
        // lease_lost_during_run check fires even when the error reached us via
        // a step-write failure rather than the refresh thread.
        if matches!(
            e,
            EngineError::Cancelled(crate::cancellation_reason::CancellationReason::LeaseLost)
        ) {
            state
                .cancellation
                .cancel(crate::cancellation_reason::CancellationReason::LeaseLost);
        }
    }

    // Execute always block regardless of outcome
    if !workflow.always.is_empty() {
        let workflow_status = if state.all_succeeded {
            "completed"
        } else if stop_cause.is_some() {
            "stopped"
        } else {
            "failed"
        };
        state
            .inputs
            .insert("workflow_status".to_string(), workflow_status.to_string());
        // Snapshot all_succeeded so the always block cannot change the terminal status.
        let saved_all_succeeded = state.all_succeeded;
        // An `always` step that needs a full pool waits in-process: it never suspends.
        let always_result =
            with_never_suspend(state, |state| execute_nodes(state, &workflow.always, false));
        state.all_succeeded = saved_all_succeeded;
        if let Err(ref e) = always_result {
            tracing::warn!("Always block error (non-fatal): {e}");
        }
    }

    // Build summary
    let mut summary = crate::helpers::build_workflow_summary(state);
    if let Some(ref err) = body_error {
        summary.push_str(&format!("\nError: {err}"));
    }
    if let Some(ref cause) = stop_cause {
        summary.push_str(&format!("\nStopped: {}", cause.reason));
    }

    // Finalize run status via persistence
    let wf_run_id = state.workflow_run_id.clone();
    let body_cancelled = matches!(&body_result, Err(EngineError::Cancelled(_)));
    // An engine shutdown that ended a wait in the `always` block: that block's errors are
    // non-fatal and the store knows nothing of the shutdown, so only the token tells.
    let shut_down = state.cancellation.reason()
        == Some(crate::cancellation_reason::CancellationReason::EngineShutdown);
    // A run marked cancelling while it ran (by a host, or by cancel_run racing the last
    // step) can only finish Cancelled, even when every step succeeded.
    let db_cancelled = !body_cancelled
        && !shut_down
        && match state.persistence.is_run_cancelled(&wf_run_id) {
            Ok(cancelled) => cancelled,
            Err(e) => {
                tracing::warn!(
                    "Workflow '{}': could not check for a cancel before finishing: {e}",
                    workflow.name
                );
                false
            }
        };

    let mut failure_cause: Option<RunFailureCause> = None;
    let mut cancellation_cause: Option<crate::extensions::RunCancellationCause> = None;

    emit_event(
        state,
        EngineEvent::MetricsUpdated {
            total_cost: state.total_cost,
            total_turns: state.total_turns,
            total_duration_ms: state.total_duration_ms,
        },
    );

    if body_cancelled || shut_down || db_cancelled {
        state.all_succeeded = false;
        stop_cause = None;
        // The token's reason wins; otherwise the body's own cancel reason (a step
        // timeout cancels the body without cancelling the run token).
        let cancel_reason = state
            .cancellation
            .reason()
            .or_else(|| match &body_result {
                Err(EngineError::Cancelled(r)) => Some(r.clone()),
                _ => None,
            })
            .unwrap_or(crate::cancellation_reason::CancellationReason::UserRequested(None));
        cancellation_cause = Some(crate::extensions::RunCancellationCause {
            reason: cancel_reason.clone(),
        });
        // After LeaseLost another engine owns the run and decides its terminal status;
        // writing Cancelled here would overwrite a run it has completed.
        if cancel_reason == crate::cancellation_reason::CancellationReason::LeaseLost {
            tracing::warn!(
                "Workflow '{}' lost its lease; leaving the run status to the new owner",
                workflow.name
            );
        } else {
            write_final_status(
                state,
                WorkflowRunStatus::Cancelled,
                Some(&summary),
                body_error.as_deref(),
            )?;
        }
        tracing::warn!("Workflow '{}' was cancelled", workflow.name);
        emit_event(
            state,
            EngineEvent::RunCancelled {
                reason: cancel_reason,
            },
        );
    } else {
        let (status, error) = if state.all_succeeded {
            (WorkflowRunStatus::Completed, None)
        } else if let Some(ref cause) = stop_cause {
            (WorkflowRunStatus::Stopped, Some(cause.reason.as_str()))
        } else {
            (WorkflowRunStatus::Failed, body_error.as_deref())
        };
        let written = write_final_status(state, status.clone(), Some(&summary), error)?;
        if written == FinalWrite::Cancelled {
            // Cancelled between the check above and the write.
            state.all_succeeded = false;
            stop_cause = None;
            let reason = crate::cancellation_reason::CancellationReason::UserRequested(None);
            cancellation_cause = Some(crate::extensions::RunCancellationCause {
                reason: reason.clone(),
            });
            tracing::warn!("Workflow '{}' was cancelled", workflow.name);
            emit_event(state, EngineEvent::RunCancelled { reason });
        } else if status == WorkflowRunStatus::Completed {
            tracing::info!("Workflow '{}' completed successfully", workflow.name);
            emit_event(state, EngineEvent::RunCompleted { succeeded: true });
        } else if let Some(ref cause) = stop_cause {
            tracing::info!("Workflow '{}' stopped: {}", workflow.name, cause.reason);
            emit_event(
                state,
                EngineEvent::RunStopped {
                    reason: cause.reason.clone(),
                },
            );
        } else {
            failure_cause =
                find_run_failure_cause(state.persistence.as_ref(), &wf_run_id).or_else(|| {
                    body_error.clone().map(|error| RunFailureCause {
                        step_name: None,
                        error,
                        cause: None,
                    })
                });
            tracing::warn!("Workflow '{}' finished with failures", workflow.name);
            emit_event(state, EngineEvent::RunCompleted { succeeded: false });
        }
    }

    tracing::info!(
        "Total: ${:.4}, {} turns, {:.1}s",
        state.total_cost,
        state.total_turns,
        state.total_duration_ms as f64 / 1000.0
    );

    let mut result_extensions = Extensions::default();
    if let Some(cause) = failure_cause {
        result_extensions.insert(cause);
    }
    if let Some(cause) = cancellation_cause {
        result_extensions.insert(cause);
    }
    if let Some(cause) = stop_cause {
        result_extensions.insert(cause);
    }
    if let Some(metrics) = llm_run_metrics(state) {
        result_extensions.insert(metrics);
    }

    Ok(WorkflowResult {
        workflow_run_id: wf_run_id,
        workflow_name: workflow.name.clone(),
        all_succeeded: state.all_succeeded,
        total_duration_ms: state.total_duration_ms,
        extensions: result_extensions,
        suspended: None,
    })
}

/// Run `f` with the run's pools in never-suspend mode (an `always` block), restoring the
/// previous mode after.
fn with_never_suspend<R>(
    state: &mut ExecutionState,
    f: impl FnOnce(&mut ExecutionState) -> R,
) -> R {
    let saved = state.pools.never_suspend();
    state.pools.set_never_suspend(true);
    let out = f(state);
    state.pools.set_never_suspend(saved);
    out
}

/// Leave a run that must wait for a pool place `waiting` on the resource, or a paused run
/// `waiting` on [`WaitingOn::Paused`](crate::types::WaitingOn::Paused), and build its
/// suspended result. The engine (`FlowEngine::run_inner`) releases the run's places and
/// lease after the lease-refresh thread has stopped.
///
/// The run is reported suspended only once the wait is written. A failed write is an
/// error; a write that changed no row is `Cancelled`, with `UserRequested` when the run
/// was cancelled and `LeaseLost` otherwise, so a cancel that races a pause wins.
fn suspend_run(
    state: &mut ExecutionState,
    workflow: &WorkflowDef,
    suspension: crate::types::RunSuspension,
) -> Result<WorkflowResult> {
    use crate::types::SuspensionKind;
    let wait = crate::types::WaitingOn::from(&suspension);
    let context = |e: EngineError| {
        EngineError::Persistence(format!(
            "run {}: could not set it waiting ({}) at step '{}': {e}",
            state.workflow_run_id, suspension.kind, suspension.step
        ))
    };
    let (token, generation) = state.lease_fence().map_err(context)?;
    if !state
        .persistence
        .set_run_waiting(&state.workflow_run_id, token, generation, &wait)
        .map_err(context)?
    {
        use crate::cancellation_reason::CancellationReason;
        let run = state
            .persistence
            .get_run(&state.workflow_run_id)
            .map_err(context)?;
        let reason = match run.map(|r| r.status) {
            Some(WorkflowRunStatus::Cancelling | WorkflowRunStatus::Cancelled) => {
                CancellationReason::UserRequested(None)
            }
            _ => CancellationReason::LeaseLost,
        };
        tracing::warn!(
            "Workflow '{}': run {} was not set waiting ({}): {reason:?}",
            workflow.name,
            state.workflow_run_id,
            suspension.kind
        );
        state.cancellation.cancel(reason.clone());
        return Err(EngineError::Cancelled(reason));
    }
    tracing::info!(
        "Workflow '{}' suspended: run {} is {} at step '{}'",
        workflow.name,
        suspension.run_id,
        suspension.kind,
        suspension.step
    );
    emit_event(
        state,
        EngineEvent::MetricsUpdated {
            total_cost: state.total_cost,
            total_turns: state.total_turns,
            total_duration_ms: state.total_duration_ms,
        },
    );
    let event = match &suspension.kind {
        SuspensionKind::Pool { pool } => EngineEvent::RunSuspended {
            run_id: suspension.run_id.clone(),
            pool: pool.clone(),
            step: suspension.step.clone(),
        },
        SuspensionKind::Paused { by, reason } => EngineEvent::RunPaused {
            run_id: suspension.run_id.clone(),
            by: by.clone(),
            reason: reason.clone(),
            step: suspension.step.clone(),
        },
    };
    emit_event(state, event);
    let mut extensions = Extensions::default();
    if let Some(metrics) = llm_run_metrics(state) {
        extensions.insert(metrics);
    }
    Ok(WorkflowResult {
        workflow_run_id: state.workflow_run_id.clone(),
        workflow_name: workflow.name.clone(),
        all_succeeded: false,
        total_duration_ms: state.total_duration_ms,
        extensions,
        suspended: Some(suspension),
    })
}

/// The run's LLM metrics, when it recorded any.
fn llm_run_metrics(state: &ExecutionState) -> Option<LlmRunMetrics> {
    if state.has_llm_metrics {
        let metrics = LlmRunMetrics {
            total_input_tokens: (state.total_input_tokens != 0).then_some(state.total_input_tokens),
            total_output_tokens: (state.total_output_tokens != 0)
                .then_some(state.total_output_tokens),
            total_cache_read_input_tokens: (state.total_cache_read_input_tokens != 0)
                .then_some(state.total_cache_read_input_tokens),
            total_cache_creation_input_tokens: (state.total_cache_creation_input_tokens != 0)
                .then_some(state.total_cache_creation_input_tokens),
            total_turns: (state.total_turns != 0).then_some(state.total_turns),
            total_cost_usd: (state.total_cost != 0.0).then_some(state.total_cost),
            model: state.model.clone(),
        };
        if metrics.total_input_tokens.is_some()
            || metrics.total_output_tokens.is_some()
            || metrics.total_cache_read_input_tokens.is_some()
            || metrics.total_cache_creation_input_tokens.is_some()
            || metrics.total_turns.is_some()
            || metrics.total_cost_usd.is_some()
            || metrics.model.is_some()
        {
            return Some(metrics);
        }
    }
    None
}

/// Walk a list of workflow nodes, dispatching to the appropriate handler.
pub fn execute_single_node(
    state: &mut ExecutionState,
    node: &WorkflowNode,
    iteration: u32,
) -> Result<()> {
    match node {
        WorkflowNode::Call(n) => crate::executors::call::execute_call(state, n, iteration)?,
        WorkflowNode::CallWorkflow(n) => {
            crate::executors::call_workflow::execute_call_workflow(state, n, iteration)?
        }
        WorkflowNode::If(n) => crate::executors::control_flow::execute_if(state, n)?,
        WorkflowNode::Unless(n) => crate::executors::control_flow::execute_unless(state, n)?,
        WorkflowNode::While(n) => crate::executors::control_flow::execute_while(state, n)?,
        WorkflowNode::DoWhile(n) => crate::executors::control_flow::execute_do_while(state, n)?,
        WorkflowNode::Do(n) => crate::executors::control_flow::execute_do(state, n)?,
        WorkflowNode::Parallel(n) => {
            crate::executors::parallel::execute_parallel(state, n, iteration)?
        }
        WorkflowNode::Gate(n) => crate::executors::gate::execute_gate(state, n, iteration)?,
        WorkflowNode::Script(n) => crate::executors::script::execute_script(state, n, iteration)?,
        WorkflowNode::ForEach(n) => {
            crate::executors::foreach::execute_foreach(state, n, iteration)?
        }
        WorkflowNode::Always(n) => {
            // Nested always — just execute body. Like the top-level block, it never
            // suspends: a full pool is waited for in-process.
            with_never_suspend(state, |state| execute_nodes(state, &n.body, false))?;
        }
        WorkflowNode::Stop(n) => crate::executors::control_flow::execute_stop(state, n)?,
    }
    Ok(())
}

pub fn execute_nodes(
    state: &mut ExecutionState,
    nodes: &[WorkflowNode],
    respect_fail_fast: bool,
) -> Result<()> {
    for node in nodes {
        if respect_fail_fast && !state.all_succeeded && state.exec_config.fail_fast {
            break;
        }
        // Cheap in-memory token check first (no I/O).
        if state.cancellation.is_cancelled() {
            return state.cancellation.error_if_cancelled();
        }
        state.check_cancellation_throttled()?;
        // A pause asked for the run's tree takes effect here, before the node starts.
        crate::pause::check_pause(state, &node_label(node))?;
        execute_single_node(state, node, 0)?;
    }
    Ok(())
}

/// The name a node is known by at a step boundary: its step name, or its kind for a
/// control-flow node, which has none.
pub(crate) fn node_label(node: &WorkflowNode) -> String {
    match node {
        WorkflowNode::Call(n) => n.agent.label().to_string(),
        WorkflowNode::CallWorkflow(n) => n.workflow.clone(),
        WorkflowNode::Gate(n) => n.name.clone(),
        WorkflowNode::Script(n) => n.name.clone(),
        WorkflowNode::Parallel(_) => "parallel".to_string(),
        WorkflowNode::ForEach(n) => n.name.clone(),
        WorkflowNode::If(_) => "if".to_string(),
        WorkflowNode::Unless(_) => "unless".to_string(),
        WorkflowNode::While(_) => "while".to_string(),
        WorkflowNode::DoWhile(_) => "do".to_string(),
        WorkflowNode::Do(_) => "do".to_string(),
        WorkflowNode::Always(_) => "always".to_string(),
        WorkflowNode::Stop(_) => "stop".to_string(),
    }
}

/// Record a failed step result and optionally return a fail-fast error.
pub fn record_step_failure(
    state: &mut ExecutionState,
    step_key: String,
    step_label: &str,
    last_error: String,
    max_attempts: u32,
    started: bool,
) -> Result<()> {
    state.all_succeeded = false;
    let step_result = StepResult::failed(step_label, last_error);
    state.step_results.insert(step_key, step_result);

    if state.exec_config.fail_fast {
        let msg = if started {
            format!(
                "Step '{}' failed after {} attempts",
                step_label, max_attempts
            )
        } else {
            format!("Step '{}' failed to start (never executed)", step_label)
        };
        return Err(EngineError::Workflow(msg));
    }

    Ok(())
}

/// Record a step that stopped the run on purpose and return the
/// [`EngineError::Stopped`] that unwinds the run.
///
/// The caller writes the step row (`StepUpdate::stopped`) first. A stop isn't a
/// failure: `all_succeeded` is left alone so the engine can tell a deliberate stop from
/// a run where a step had already failed.
pub fn record_step_stopped(
    state: &mut ExecutionState,
    step_key: String,
    step_label: &str,
    reason: String,
) -> Result<()> {
    tracing::info!("Step '{}' stopped the run: {}", step_label, reason);
    let step_result = StepResult::stopped(step_label, reason.clone());
    state.step_results.insert(step_key, step_result);
    Err(EngineError::Stopped(RunStopCause {
        step_name: Some(step_label.to_string()),
        reason,
    }))
}

/// Record a skipped step (on_fail = continue): insert StepResult with Skipped status.
pub fn record_step_skipped(state: &mut ExecutionState, step_key: String, step_label: &str) {
    tracing::info!("Step '{}' skipped via on_fail = continue", step_label);
    let step_result = StepResult::skipped(step_label);
    state.step_results.insert(step_key, step_result);
}

/// Parse a metric value from a metadata map, logging a warning on parse failure.
pub(crate) fn parse_metric_f64(
    map: &std::collections::HashMap<String, String>,
    key: &str,
) -> Option<f64> {
    map.get(key).and_then(|v| {
        v.parse::<f64>()
            .map_err(|e| tracing::warn!("metadata key '{key}' has non-numeric value '{v}': {e}"))
            .ok()
    })
}

/// Parse an integer metric value from a metadata map, logging a warning on parse failure.
pub(crate) fn parse_metric_i64(
    map: &std::collections::HashMap<String, String>,
    key: &str,
) -> Option<i64> {
    map.get(key).and_then(|v| {
        v.parse::<i64>()
            .map_err(|e| tracing::warn!("metadata key '{key}' has non-integer value '{v}': {e}"))
            .ok()
    })
}

/// Record a successful step: accumulate stats, insert StepResult, push context.
pub fn record_step_success(
    state: &mut ExecutionState,
    step_key: String,
    success: crate::types::StepSuccess,
) {
    use crate::constants::metadata_keys;
    let cost_usd = parse_metric_f64(&success.metadata, metadata_keys::COST_USD);
    let num_turns = parse_metric_i64(&success.metadata, metadata_keys::NUM_TURNS);
    let duration_ms = parse_metric_i64(&success.metadata, metadata_keys::DURATION_MS);
    let input_tokens = parse_metric_i64(&success.metadata, metadata_keys::INPUT_TOKENS);
    let output_tokens = parse_metric_i64(&success.metadata, metadata_keys::OUTPUT_TOKENS);
    let cache_read = parse_metric_i64(&success.metadata, metadata_keys::CACHE_READ_INPUT_TOKENS);
    let cache_creation = parse_metric_i64(
        &success.metadata,
        metadata_keys::CACHE_CREATION_INPUT_TOKENS,
    );
    if state.accumulate_metrics(
        cost_usd,
        num_turns,
        duration_ms,
        input_tokens,
        output_tokens,
        cache_read,
        cache_creation,
    ) {
        state.has_llm_metrics = true;
    }

    let step_result = StepResult::completed(&success);
    state.step_results.insert(step_key, step_result);

    state.contexts.push(success.into());
}

/// Substitute the `inputs` a parent gives a child workflow (`call workflow`, `foreach`).
///
/// An input whose whole value is one `{{name}}` placeholder (no text around it) without a
/// value in `vars` is left out of the returned map and listed in the returned
/// [`UnsetInput`]s, sorted by input name, so the child's declaration decides. Any other
/// input is substituted as an agent prompt is: an unset placeholder inside other text
/// becomes empty, a variable set to empty text is a value, text that isn't a placeholder
/// (`{{...}}`, a lone `{{`) is kept, and substituted values are never scanned again.
pub fn substitute_child_inputs(
    raw_inputs: &HashMap<String, String>,
    vars: &HashMap<String, String>,
) -> (HashMap<String, String>, Vec<UnsetInput>) {
    let mut child_inputs = HashMap::new();
    let mut unset = Vec::new();
    for (k, v) in raw_inputs {
        match crate::prompt_builder::sole_placeholder(v) {
            Some(name) if !vars.contains_key(name) => unset.push(UnsetInput {
                input: k.clone(),
                variable: name.to_string(),
            }),
            _ => {
                child_inputs.insert(
                    k.clone(),
                    crate::prompt_builder::substitute_variables(v, vars),
                );
            }
        }
    }
    unset.sort_by(|a, b| a.input.cmp(&b.input));
    (child_inputs, unset)
}

/// Resolve child workflow inputs: substitute variables as [`substitute_child_inputs`]
/// does (an input that is one unset placeholder is left out), apply `child`'s
/// declarations, and check for missing required inputs. The error is the one
/// [`ChildWorkflowInput::fill_declared_inputs`] gives, naming the child, the input and
/// the parent variable.
pub fn resolve_child_inputs(
    raw_inputs: &HashMap<String, String>,
    vars: &HashMap<String, String>,
    child: &WorkflowDef,
) -> Result<HashMap<String, String>> {
    let (mut child_inputs, unset) = substitute_child_inputs(raw_inputs, vars);
    apply_child_declarations(&child.name, &child.inputs, &mut child_inputs, &unset)?;
    Ok(child_inputs)
}

/// Run the on_fail agent after all retries for a step are exhausted.
pub fn run_on_fail_agent(
    state: &mut ExecutionState,
    step_label: &str,
    on_fail_agent: &crate::dsl::AgentRef,
    last_error: &str,
    retries: u32,
    iteration: u32,
) -> Result<()> {
    tracing::warn!(
        "All retries exhausted for '{}', running on_fail agent '{}'",
        step_label,
        on_fail_agent.label(),
    );
    state
        .inputs
        .insert("failed_step".to_string(), step_label.to_string());
    state
        .inputs
        .insert("failure_reason".to_string(), last_error.to_string());
    state
        .inputs
        .insert("retry_count".to_string(), retries.to_string());

    let on_fail_node = crate::dsl::CallNode {
        optional: false,
        agent: on_fail_agent.clone(),
        retries: 0,
        on_fail: None,
        output: None,
        with: Vec::new(),
        as_identity: None,
        plugin_dirs: Vec::new(),
        timeout: None,
        max_turns: None,
        require_output: None,
        resource: None,
    };
    let outcome = crate::executors::call::execute_call(state, &on_fail_node, iteration);

    state.inputs.remove("failed_step");
    state.inputs.remove("failure_reason");
    state.inputs.remove("retry_count");

    match outcome {
        // A suspension is not a failure of the on_fail agent: it unwinds the run.
        Err(e @ EngineError::Suspended(_)) => Err(e),
        Err(e) => {
            tracing::warn!("on_fail agent '{}' also failed: {e}", on_fail_agent.label(),);
            Ok(())
        }
        Ok(()) => Ok(()),
    }
}

/// Dispatch `on_fail` after all retries are exhausted, then record the failure.
#[allow(clippy::too_many_arguments)]
pub fn handle_on_fail(
    state: &mut ExecutionState,
    step_key: String,
    step_label: &str,
    on_fail: &Option<OnFail>,
    last_error: String,
    retries: u32,
    iteration: u32,
    max_attempts: u32,
) -> Result<()> {
    match on_fail {
        Some(OnFail::Continue) => {
            record_step_skipped(state, step_key, step_label);
            return Ok(());
        }
        Some(OnFail::Agent(ref on_fail_agent)) => {
            run_on_fail_agent(
                state,
                step_label,
                on_fail_agent,
                &last_error,
                retries,
                iteration,
            )?;
        }
        None => {}
    }
    record_step_failure(state, step_key, step_label, last_error, max_attempts, true)
}

/// Check whether the next unclaimed occurrence of a step completed in the resumed run.
/// Does not claim it.
#[deprecated(
    since = "0.7.2",
    note = "does not advance the occurrence counter; use `claim_completed_step`"
)]
pub fn should_skip(state: &ExecutionState, step_name: &str, iteration: u32) -> bool {
    state
        .resume_ctx
        .as_ref()
        .is_some_and(|ctx| ctx.next_completed(step_name, iteration).is_some())
}

/// Claim the next occurrence of `step_key` in `iteration` from the resume context.
/// Returns its completed row when the step already completed (skip it and restore
/// the row), or `None` when it must run. Advances the occurrence counter either way.
pub fn claim_completed_step(
    state: &mut ExecutionState,
    step_key: &str,
    iteration: u32,
) -> Option<WorkflowRunStep> {
    state.resume_ctx.as_mut()?.claim(step_key, iteration)
}

/// Deserialize a `markers_out` JSON string into a `Vec<String>`, logging on error.
fn parse_markers_out(markers_json: Option<&str>, step_name: &str) -> Vec<String> {
    markers_json
        .and_then(|m| {
            serde_json::from_str(m)
                .map_err(|e| {
                    tracing::warn!("Malformed markers_out JSON in step '{step_name}': {e}")
                })
                .ok()
        })
        .unwrap_or_default()
}

/// Temporarily take the `ResumeContext` out of `state` so we can borrow `state`
/// mutably while reading from the context.
fn with_resume_ctx<R>(
    state: &mut ExecutionState,
    f: impl FnOnce(&mut ExecutionState, &ResumeContext) -> R,
) -> Option<R> {
    let ctx = state.resume_ctx.take();
    let out = ctx.as_ref().map(|ctx| f(state, ctx));
    state.resume_ctx = ctx;
    out
}

/// Look up the next unclaimed completed step in the resume context, warning when it is missing.
fn find_completed_step<'a>(
    ctx: &'a ResumeContext,
    step_key: &str,
    iteration: u32,
) -> Option<&'a crate::types::WorkflowRunStep> {
    let step = ctx.next_completed(step_key, iteration);
    if step.is_none() {
        tracing::warn!(
            "resume: step '{step_key}:{iteration}' in skip set but not found in resume context \
             — downstream variable substitution may be incorrect"
        );
    }
    step
}

/// Restore the next unclaimed completed step from the resume context into `state`.
#[deprecated(
    since = "0.7.2",
    note = "does not advance the occurrence counter; use `claim_completed_step` and `restore_step_row`"
)]
pub fn restore_step(state: &mut ExecutionState, key: &str, iteration: u32) {
    with_resume_ctx(state, |state, ctx| {
        if let Some(step) = find_completed_step(ctx, key, iteration) {
            restore_step_row(state, step, key, iteration);
        }
    });
}

/// Restore the next unclaimed completed step's results from the resume context.
#[deprecated(
    since = "0.7.2",
    note = "does not advance the occurrence counter; use `claim_completed_step` and `restore_step_row`"
)]
pub fn restore_completed_step(
    state: &mut ExecutionState,
    ctx: &ResumeContext,
    step_key: &str,
    iteration: u32,
) {
    let Some(step) = find_completed_step(ctx, step_key, iteration) else {
        return;
    };
    restore_step_row(state, step, step_key, iteration);
}

/// Restore a claimed completed step row into the execution state.
pub fn restore_step_row(
    state: &mut ExecutionState,
    step: &WorkflowRunStep,
    step_key: &str,
    iteration: u32,
) {
    // A gate row decides the feedback, including `None`, so an earlier gate's value
    // never carries over a later gate decided without any.
    if step.gate_type.is_some() {
        crate::executors::gate::record_gate_feedback(
            state,
            step_key,
            crate::executors::gate::gate_feedback_from_row(step),
        );
    }

    let success = success_from_row(step, step_key, step_key, iteration);
    let step_result = StepResult::completed_without_metrics(&success);
    state.step_results.insert(step_key.to_string(), step_result);

    state.contexts.push(success.into());
}

/// Build a `StepSuccess` named `result_key` from a persisted step row.
/// `persisted_key` is the row's step name, used only for marker-parse warnings.
fn success_from_row(
    step: &crate::types::WorkflowRunStep,
    persisted_key: &str,
    result_key: &str,
    iteration: u32,
) -> crate::types::StepSuccess {
    let markers = parse_markers_out(step.markers_out.as_deref(), persisted_key);
    let context = step.context_out.clone().unwrap_or_default();
    crate::types::StepSuccess::from_workflow_run_step(
        result_key.to_string(),
        step,
        markers,
        context,
        iteration,
    )
}

/// Like [`restore_step`], but for a completed `call workflow` step: records the
/// step the way a live run does, so conditions and `prior_contexts` match an
/// uninterrupted run. `persisted_key` is the row's step name (`workflow:<name>`);
/// `result_key` is the key the live path uses (`node.workflow`).
#[deprecated(
    since = "0.7.2",
    note = "does not advance the occurrence counter; use `claim_completed_step` and `restore_call_workflow_step_row`"
)]
pub fn restore_call_workflow_step(
    state: &mut ExecutionState,
    persisted_key: &str,
    result_key: &str,
    iteration: u32,
) -> Result<()> {
    with_resume_ctx(state, |state, ctx| {
        let Some(step) = find_completed_step(ctx, persisted_key, iteration) else {
            return Ok(());
        };
        restore_call_workflow_step_row(state, step, persisted_key, result_key, iteration)
    })
    .unwrap_or(Ok(()))
}

/// Restore a claimed completed `call workflow` row; see [`restore_call_workflow_step`].
pub fn restore_call_workflow_step_row(
    state: &mut ExecutionState,
    step: &WorkflowRunStep,
    persisted_key: &str,
    result_key: &str,
    iteration: u32,
) -> Result<()> {
    // A completed call-workflow row always carries the child's run id. Without
    // it the child's markers are unrecoverable and conditions on them would be
    // silently skipped, so fail the resume instead.
    let Some(child_run_id) = step.child_run_id.as_deref() else {
        return Err(EngineError::Workflow(format!(
            "resume: completed step '{persisted_key}:{iteration}' in workflow run '{}' has no \
             child_run_id — cannot restore the child workflow's step markers and contexts",
            state.workflow_run_id
        )));
    };

    // Same order as the live path: child contexts, the step's own entry, then
    // the child step results.
    let (_, child_steps, child_contexts) =
        fetch_child_completion_data(state.persistence.as_ref(), child_run_id);
    state.contexts.extend(child_contexts);

    let success = success_from_row(step, persisted_key, result_key, iteration);
    state.step_results.insert(
        result_key.to_string(),
        StepResult::completed_without_metrics(&success),
    );
    state.contexts.push(success.into());

    state.step_results.extend(child_steps);
    Ok(())
}

/// Returned by [`fetch_child_completion_data`].
/// `0` — final-step `(markers, context)` of the child workflow.
/// `1` — bubble-up step-results map keyed by child step name (used by parent
/// for `if step.marker` checks).
/// `2` — child step contexts in chronological order (pushed into parent's
/// `state.contexts` so downstream agents see child step outputs in `prior_contexts`).
pub type ChildCompletionData = (
    (Vec<String>, String),
    HashMap<String, StepResult>,
    Vec<ContextEntry>,
);

/// Fetch the final step output, the bubble-up step-results map, AND the
/// child workflow's context entries — in a single DB query. The context
/// entries are pushed into the parent's `state.contexts` so that downstream
/// agents in the parent workflow see child-workflow step outputs via
/// `prior_contexts` in their prompt templates. Without this third return
/// value, only `state.step_results` carries child step data and parent-side
/// agents have no access to child step `context_out` / `structured_output`.
pub fn fetch_child_completion_data(
    persistence: &dyn WorkflowPersistence,
    workflow_run_id: &str,
) -> ChildCompletionData {
    let steps = match persistence.get_steps(workflow_run_id) {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(
                "Failed to fetch steps for child workflow run '{}': {e}",
                workflow_run_id,
            );
            return ((Vec::new(), String::new()), HashMap::new(), Vec::new());
        }
    };

    // Collect completed steps once, ordered by position so context bubble-up
    // preserves chronological order in the parent's `state.contexts`.
    let mut completed: Vec<_> = steps
        .into_iter()
        .filter(|s| s.status == WorkflowStepStatus::Completed)
        .collect();
    completed.sort_by_key(|s| s.position);

    let final_output = match completed.iter().max_by_key(|s| s.position) {
        Some(step) => {
            let markers = parse_markers_out(step.markers_out.as_deref(), &step.step_name);
            let context = step.context_out.clone().unwrap_or_default();
            (markers, context)
        }
        None => (Vec::new(), String::new()),
    };

    // Build the bubble-up step-results map AND the contexts list from the
    // same StepSuccess values. The map is keyed by step name (used for
    // `if step.marker` checks); the list preserves chronological order
    // (used as `prior_contexts` in agent prompts).
    let mut child_steps = HashMap::with_capacity(completed.len());
    let mut child_contexts = Vec::with_capacity(completed.len());
    for s in completed {
        let markers = parse_markers_out(s.markers_out.as_deref(), &s.step_name);
        let context = s.context_out.clone().unwrap_or_default();
        let success = crate::types::StepSuccess::from_workflow_run_step(
            s.step_name.clone(),
            &s,
            markers,
            context,
            0,
        );
        let result = StepResult::completed_without_metrics(&success);
        let entry: ContextEntry = success.into();
        child_steps.insert(s.step_name, result);
        child_contexts.push(entry);
    }

    (final_output, child_steps, child_contexts)
}

/// Maximum number of characters of the child's failure cause appended to the parent
/// step's error message.
pub(crate) const MAX_CHILD_FAILURE_CAUSE_CHARS: usize = 2000;

/// Find the step that caused a run to fail.
///
/// Only the final attempt of each step is considered (so a step that failed and then
/// succeeded on retry is not reported), and of the failed/timed-out ones the lowest
/// position wins: it is the first thing that went wrong. Returns `None` when there is no
/// failed step or the steps cannot be read.
///
/// The final attempt is the most recent row for a `(step_name, iteration, position)`,
/// ordered by `started_at`, then `retry_count`, then `id`. So a row a host kept from an
/// earlier resume attempt is superseded by the re-run's row, and the result does not
/// depend on the order `get_steps` returns rows. `started_at` is compared as text, so a
/// host's timestamps must sort chronologically as strings (RFC 3339 in one offset does).
/// A row that never started (`started_at` is `None`) ranks below any started row.
pub fn find_run_failure_cause(
    persistence: &dyn WorkflowPersistence,
    run_id: &str,
) -> Option<RunFailureCause> {
    let steps = match persistence.get_steps(run_id) {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!("Failed to fetch steps for workflow run '{run_id}': {e}");
            return None;
        }
    };

    failure_cause_from_steps(steps)
}

/// Recency of a step row: later `started_at` first, `retry_count` breaks ties within one
/// attempt, `id` makes the order total.
fn attempt_recency(s: &crate::types::WorkflowRunStep) -> (&Option<String>, i64, &str) {
    (&s.started_at, s.retry_count, s.id.as_str())
}

fn failure_cause_from_steps(steps: Vec<crate::types::WorkflowRunStep>) -> Option<RunFailureCause> {
    let mut finals: HashMap<(String, i64, i64), crate::types::WorkflowRunStep> = HashMap::new();
    for s in steps {
        let key = (s.step_name.clone(), s.iteration, s.position);
        match finals.get(&key) {
            Some(prev) if attempt_recency(prev) > attempt_recency(&s) => {}
            _ => {
                finals.insert(key, s);
            }
        }
    }

    finals
        .into_values()
        .filter(|s| {
            matches!(
                s.status,
                WorkflowStepStatus::Failed | WorkflowStepStatus::TimedOut
            )
        })
        .min_by_key(|s| s.position)
        .map(|s| {
            let error = s
                .step_error
                .clone()
                .or_else(|| s.result_text.clone())
                .unwrap_or_else(|| s.status.to_string());
            RunFailureCause {
                step_name: Some(s.step_name),
                error,
                cause: s.failure_cause,
            }
        })
}

/// Append a child's failure cause to `base`: `"{base}: {step}: {error}"`. The appended
/// part is cut to [`MAX_CHILD_FAILURE_CAUSE_CHARS`] characters, ending with `…`.
pub(crate) fn child_failure_message(base: &str, cause: Option<&RunFailureCause>) -> String {
    let Some(cause) = cause else {
        return base.to_string();
    };
    let appended = match &cause.step_name {
        Some(step) => format!("{step}: {}", cause.error),
        None => cause.error.clone(),
    };
    let appended = if appended.chars().count() > MAX_CHILD_FAILURE_CAUSE_CHARS {
        let mut cut: String = appended
            .chars()
            .take(MAX_CHILD_FAILURE_CAUSE_CHARS)
            .collect();
        cut.push('…');
        cut
    } else {
        appended
    };
    format!("{base}: {appended}")
}

/// Check whether the loop is stuck (identical marker sets for `stuck_after` consecutive
/// iterations). Returns `Err` if stuck, `Ok(())` otherwise.
pub fn check_stuck(
    state: &mut ExecutionState,
    prev_marker_sets: &mut VecDeque<HashSet<String>>,
    step: &str,
    marker: &str,
    stuck_after: u32,
    loop_kind: &str,
) -> Result<()> {
    let current_markers: HashSet<String> = state
        .step_results
        .get(step)
        .map(|r| r.markers.iter().cloned().collect())
        .unwrap_or_default();

    prev_marker_sets.push_back(current_markers.clone());
    if prev_marker_sets.len() > stuck_after as usize {
        prev_marker_sets.pop_front();
    }

    if prev_marker_sets.len() >= stuck_after as usize
        && prev_marker_sets.iter().all(|s| s == &current_markers)
    {
        tracing::warn!(
            "{loop_kind} {step}.{marker} — stuck: identical markers for {stuck_after} consecutive iterations",
        );
        state.all_succeeded = false;
        return Err(EngineError::Workflow(format!(
            "{loop_kind} {step}.{marker} stuck after {stuck_after} iterations with identical markers",
        )));
    }

    Ok(())
}

/// On resume, true when a loop that hit its iteration budget did so only through
/// replayed rows: nothing has executed since `executed_at_window_start` and the
/// previous iteration has saved body rows. The budget was spent by a prior attempt,
/// so the caller may start a fresh window of `max_iterations` at `iteration`.
pub(crate) fn resume_budget_spent_by_prior_attempt(
    state: &ExecutionState,
    body: &[crate::dsl::WorkflowNode],
    iteration: u32,
    executed_at_window_start: usize,
) -> bool {
    let Some(ctx) = state.resume_ctx.as_ref() else {
        return false;
    };
    if iteration == 0 || ctx.executed() != executed_at_window_start {
        return false;
    }
    let keys: Vec<String> = body
        .iter()
        .flat_map(crate::helpers::collect_leaf_step_keys)
        .collect();
    ctx.has_completed_at(&keys, iteration - 1)
}

/// The parts of a `while` / `do … while` node that budget accounting needs.
pub(crate) struct LoopSpec<'a> {
    pub kind: &'a str,
    pub step: &'a str,
    pub marker: &'a str,
    pub max_iterations: u32,
    pub on_max_iter: &'a crate::dsl::OnMaxIter,
    pub body: &'a [crate::dsl::WorkflowNode],
}

/// The current iteration budget window of a `while` / `do … while` loop. It starts at
/// iteration 0 and, on resume, restarts at the iteration where a prior attempt had
/// exhausted `max_iterations` (#133).
pub(crate) struct LoopBudgetWindow {
    start: u32,
    executed_at_start: usize,
}

impl LoopBudgetWindow {
    pub(crate) fn new(state: &ExecutionState) -> Self {
        Self {
            start: 0,
            executed_at_start: resume_executed_count(state),
        }
    }

    /// Iteration number relative to the window start.
    pub(crate) fn relative(&self, iteration: u32) -> u32 {
        iteration - self.start
    }

    /// If the loop's budget was spent entirely by a prior attempt, start a fresh window
    /// at `iteration` and clear the stuck-detection history. Returns the iteration
    /// relative to the (possibly new) window.
    pub(crate) fn rebase_if_spent(
        &mut self,
        state: &ExecutionState,
        node: &LoopSpec<'_>,
        iteration: u32,
        prev_marker_sets: &mut VecDeque<HashSet<String>>,
    ) -> u32 {
        if *node.on_max_iter == crate::dsl::OnMaxIter::Fail
            && self.relative(iteration) >= node.max_iterations
            && resume_budget_spent_by_prior_attempt(
                state,
                node.body,
                iteration,
                self.executed_at_start,
            )
        {
            tracing::info!(
                "resume: {} {}.{} exhausted max_iterations ({}) in a prior attempt; \
                 starting a fresh budget at iteration {}",
                node.kind,
                node.step,
                node.marker,
                node.max_iterations,
                iteration
            );
            self.start = iteration;
            self.executed_at_start = resume_executed_count(state);
            prev_marker_sets.clear();
        }
        self.relative(iteration)
    }
}

/// Executed-step count of the resume context, 0 when not resuming.
pub(crate) fn resume_executed_count(state: &ExecutionState) -> usize {
    state.resume_ctx.as_ref().map_or(0, ResumeContext::executed)
}

/// Check whether the loop has exceeded `max_iterations`.
pub fn check_max_iterations(
    state: &mut ExecutionState,
    iteration: u32,
    max_iterations: u32,
    on_max_iter: &crate::dsl::OnMaxIter,
    step: &str,
    marker: &str,
    loop_kind: &str,
) -> Result<bool> {
    if iteration >= max_iterations {
        tracing::warn!("{loop_kind} {step}.{marker} — reached max_iterations ({max_iterations})",);
        match on_max_iter {
            crate::dsl::OnMaxIter::Fail => {
                state.all_succeeded = false;
                return Err(EngineError::Workflow(format!(
                    "{loop_kind} {step}.{marker} reached max_iterations ({max_iterations})",
                )));
            }
            crate::dsl::OnMaxIter::Continue => return Ok(true),
        }
    }
    Ok(false)
}

/// Resolve a loop's `max_cost_usd` (#257) to dollars. `{{var}}` placeholders are
/// substituted from the run's variables; a value that is empty after substitution
/// means no ceiling, so an input with `default = ""` switches the ceiling off. A
/// value that isn't a number above 0 is an [`EngineError::Workflow`] naming the loop.
pub fn resolve_cost_ceiling(
    state: &mut ExecutionState,
    raw: Option<&str>,
    loop_kind: &str,
    step: &str,
    marker: &str,
) -> Result<Option<f64>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let resolved = if crate::dsl::is_cost_template(raw) {
        crate::prompt_builder::substitute_variables(raw, &build_variable_map(state))
    } else {
        raw.to_string()
    };
    if resolved.trim().is_empty() {
        return Ok(None);
    }
    match crate::dsl::parse_cost_ceiling(&resolved) {
        Ok(ceiling) => Ok(Some(ceiling)),
        Err(e) => {
            state.all_succeeded = false;
            Err(EngineError::Workflow(format!(
                "{loop_kind} {step}.{marker}: {e}"
            )))
        }
    }
}

/// Check whether a loop's spend has reached its `max_cost_usd` ceiling (#257).
/// `spent` is what the loop has cost so far, child runs included. `describe` builds
/// the reason, and is called only once the ceiling is reached. Returns `Ok(Some(reason))`
/// when the loop must leave (`continue`), an [`EngineError::Workflow`] carrying the
/// reason when it must fail, and `Ok(None)` while under the ceiling.
pub fn check_max_cost(
    state: &mut ExecutionState,
    spent: f64,
    ceiling: f64,
    on_max_cost: &crate::dsl::OnMaxIter,
    describe: impl FnOnce() -> String,
) -> Result<Option<String>> {
    if spent < ceiling {
        return Ok(None);
    }
    let reason = describe();
    tracing::warn!("{reason}");
    match on_max_cost {
        crate::dsl::OnMaxIter::Fail => {
            state.all_succeeded = false;
            Err(EngineError::Workflow(reason))
        }
        crate::dsl::OnMaxIter::Continue => Ok(Some(reason)),
    }
}

/// The sentence a loop gives when it reaches its cost ceiling.
pub(crate) fn max_cost_reason(
    spent: f64,
    ceiling: f64,
    step: &str,
    marker: &str,
    loop_kind: &str,
) -> String {
    format!("{loop_kind} {step}.{marker} reached max_cost_usd (${ceiling:.2}): spent ${spent:.2}")
}

/// Build the variable map from execution state for substitution.
pub fn build_variable_map(state: &ExecutionState) -> HashMap<String, String> {
    crate::prompt_builder::build_variable_map(state)
}

/// Generate the FLOW_OUTPUT instruction (used when no schema is set).
pub fn flow_output_instruction() -> &'static str {
    FLOW_OUTPUT_INSTRUCTION
}

#[cfg(test)]
mod schema_layers_tests {
    use super::*;
    use crate::lookup::{FallbackRoots, PipelineLayers};
    use crate::persistence_memory::InMemoryWorkflowPersistence;
    use crate::traits::persistence::NewRun;

    fn write(root: &std::path::Path, rel: &str, content: &str) {
        let p = root.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, content).unwrap();
    }

    /// A host schema resolver built on `PipelineLayers` resolves a schema that exists only
    /// in the fallback root, and a repo schema shadows the fallback one.
    #[test]
    fn schema_resolver_on_pipeline_layers_is_layered() {
        let repo = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        write(base.path(), ".conductor/schemas/only-base.yaml", "base");
        write(base.path(), ".conductor/schemas/both.yaml", "base");
        write(repo.path(), ".conductor/schemas/both.yaml", "repo");
        let fb = FallbackRoots::new([base.path()]).unwrap();
        let repo_path = repo.path().to_path_buf();

        // The "schema" is just its file content, carried in the schema name.
        type SchemaFn = dyn Fn(&str) -> Result<OutputSchema> + Send + Sync;
        let resolver: Arc<SchemaFn> = Arc::new(move |name: &str| {
            let layers = PipelineLayers::new(&repo_path, &repo_path, &fb);
            let subdirs = [std::path::PathBuf::from(".conductor/schemas")];
            let hit = layers
                .find_first(&subdirs, &format!("{name}.yaml"), "Schema")
                .map_err(EngineError::Workflow)?
                .ok_or_else(|| EngineError::Workflow(format!("schema '{name}' not found")))?;
            let text = std::fs::read_to_string(&hit.canonical).unwrap();
            Ok(OutputSchema {
                name: format!("{name}:{text}"),
                fields: vec![],
                markers: None,
            })
        });

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = persistence
            .create_run(
                NewRun {
                    workflow_name: "wf".to_string(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".to_string(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        let mut state = crate::test_helpers::make_test_execution_state(persistence, run.id);
        state.schema_resolver = Some(resolver);

        assert_eq!(
            resolve_schema(&state, "only-base").unwrap().name,
            "only-base:base"
        );
        assert_eq!(resolve_schema(&state, "both").unwrap().name, "both:repo");
        assert!(resolve_schema(&state, "missing").is_err());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistence_memory::InMemoryWorkflowPersistence;

    fn leased_run() -> (InMemoryWorkflowPersistence, String, i64) {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(
                crate::traits::persistence::NewRun {
                    workflow_name: "wf".into(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".into(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        let generation = p
            .acquire_lease(&run.id, "tok", 60, chrono::Utc::now())
            .unwrap()
            .unwrap();
        (p, run.id, generation)
    }

    #[test]
    fn lease_still_held_true_for_own_lease_with_matching_generation() {
        let (p, id, generation) = leased_run();
        let now = chrono::Utc::now();
        assert!(lease_still_held(&p, &id, "tok", 60, Some(generation), now).unwrap());
        assert!(lease_still_held(&p, &id, "tok", 60, None, now).unwrap());
    }

    #[test]
    fn lease_still_held_false_when_generation_mismatches() {
        let (p, id, generation) = leased_run();
        let now = chrono::Utc::now();
        assert!(!lease_still_held(&p, &id, "tok", 60, Some(generation + 100), now).unwrap());
    }

    #[test]
    fn lease_still_held_false_when_another_engine_holds_it() {
        let (p, id, _) = leased_run();
        assert!(!lease_still_held(&p, &id, "other", 60, None, chrono::Utc::now()).unwrap());
    }

    #[test]
    fn lease_still_held_propagates_persistence_error() {
        let (p, id, _) = leased_run();
        p.set_fail_acquire_lease(true);
        assert!(matches!(
            lease_still_held(&p, &id, "tok", 60, None, chrono::Utc::now()),
            Err(EngineError::Persistence(_))
        ));
    }
    use crate::dsl::{InputDecl, InputType, WorkflowDef, WorkflowTrigger};

    fn make_bool_workflow(
        name: &str,
        input_name: &str,
        required: bool,
        default: Option<&str>,
    ) -> WorkflowDef {
        WorkflowDef {
            name: name.to_string(),
            title: None,
            description: String::new(),
            trigger: WorkflowTrigger::Manual,
            schedule: None,
            targets: vec![],
            group: None,
            inputs: vec![InputDecl {
                name: input_name.to_string(),
                input_type: InputType::Boolean,
                required,
                default: default.map(|s| s.to_string()),
                description: None,
            }],
            body: vec![],
            always: vec![],
            source_path: String::new(),
        }
    }

    fn map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn substitute_child_inputs_leaves_out_a_sole_unset_placeholder() {
        let raw = map(&[
            ("scope", "{{review_scope}}"),
            ("b", "{{ other }}"),
            ("note", "for {{review_scope}}"),
            ("empty", "{{blank}}"),
            ("kept", "{{...}} and {{"),
        ]);
        let vars = map(&[("blank", "")]);
        let (inputs, unset) = substitute_child_inputs(&raw, &vars);
        assert_eq!(
            inputs,
            map(&[("note", "for "), ("empty", ""), ("kept", "{{...}} and {{")])
        );
        assert_eq!(
            unset,
            vec![
                UnsetInput {
                    input: "b".into(),
                    variable: "other".into()
                },
                UnsetInput {
                    input: "scope".into(),
                    variable: "review_scope".into()
                },
            ]
        );
    }

    #[test]
    fn resolve_child_inputs_applies_the_default_to_an_unset_input() {
        let raw = map(&[("scope", "{{review_scope}}")]);
        let mut child = make_bool_workflow("review-pr", "scope", false, None);
        child.inputs[0] = InputDecl {
            name: "scope".into(),
            input_type: InputType::String,
            required: false,
            default: Some("auto".into()),
            description: None,
        };
        let inputs = resolve_child_inputs(&raw, &HashMap::new(), &child).unwrap();
        assert_eq!(inputs, map(&[("scope", "auto")]));
    }

    #[test]
    fn resolve_child_inputs_names_child_input_and_variable_for_a_missing_required_input() {
        let raw = map(&[("scope", "{{review_scope}}")]);
        let mut child = make_bool_workflow("review-pr", "scope", true, None);
        child.inputs[0].input_type = InputType::String;
        let Err(EngineError::Workflow(msg)) = resolve_child_inputs(&raw, &HashMap::new(), &child)
        else {
            panic!("expected a workflow error");
        };
        assert_eq!(
            msg,
            "child workflow 'review-pr': required input 'scope' has no value: {{review_scope}} is not set in the parent"
        );
    }

    fn child_input(unset: Vec<UnsetInput>) -> ChildWorkflowInput {
        ChildWorkflowInput {
            inputs: HashMap::new(),
            unset_inputs: unset,
            iteration: 0,
            as_identity: None,
            depth: 1,
            parent_step_id: None,
            cancellation: CancellationToken::new(),
        }
    }

    #[test]
    fn fill_declared_inputs_names_the_parent_variable_of_an_unset_input() {
        let mut child = make_bool_workflow("review-pr", "scope", true, None);
        child.inputs[0].input_type = InputType::String;
        let mut params = child_input(vec![UnsetInput {
            input: "scope".into(),
            variable: "review_scope".into(),
        }]);
        let Err(EngineError::Workflow(msg)) = params.fill_declared_inputs(&child) else {
            panic!("expected a workflow error");
        };
        assert_eq!(
            msg,
            "child workflow 'review-pr': required input 'scope' has no value: {{review_scope}} is not set in the parent"
        );
    }

    #[test]
    fn fill_declared_inputs_without_a_parent_variable_names_child_and_input() {
        let mut child = make_bool_workflow("review-pr", "scope", true, None);
        child.inputs[0].input_type = InputType::String;
        let Err(EngineError::Workflow(msg)) = child_input(vec![]).fill_declared_inputs(&child)
        else {
            panic!("expected a workflow error");
        };
        assert_eq!(
            msg,
            "child workflow 'review-pr': required input 'scope' has no value"
        );
    }

    #[test]
    fn test_boolean_input_defaults_to_false_when_absent() {
        let workflow = make_bool_workflow("wf", "flag", false, None);
        let mut inputs = HashMap::new();
        apply_workflow_input_defaults(&workflow, &mut inputs).unwrap();
        assert_eq!(inputs.get("flag").map(|s| s.as_str()), Some("false"));
    }

    #[test]
    fn test_boolean_input_uses_explicit_default_over_false() {
        let workflow = make_bool_workflow("wf", "flag", false, Some("true"));
        let mut inputs = HashMap::new();
        apply_workflow_input_defaults(&workflow, &mut inputs).unwrap();
        assert_eq!(inputs.get("flag").map(|s| s.as_str()), Some("true"));
    }

    #[test]
    fn test_boolean_input_caller_value_not_overwritten() {
        let workflow = make_bool_workflow("wf", "flag", false, None);
        let mut inputs = HashMap::new();
        inputs.insert("flag".to_string(), "true".to_string());
        apply_workflow_input_defaults(&workflow, &mut inputs).unwrap();
        assert_eq!(inputs.get("flag").map(|s| s.as_str()), Some("true"));
    }

    #[test]
    fn test_boolean_input_required_and_missing_is_error() {
        let workflow = make_bool_workflow("wf", "flag", true, None);
        let mut inputs = HashMap::new();
        let result = apply_workflow_input_defaults(&workflow, &mut inputs);
        assert!(result.is_err(), "expected error for missing required input");
    }

    #[test]
    fn fork_child_resets_runtime_state_and_preserves_shared_config() {
        use crate::cancellation::CancellationToken;
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::script_env_provider::NoOpScriptEnvProvider;
        use crate::types::WorkflowExecConfig;

        struct DummyChildRunner;
        impl ChildWorkflowRunner for DummyChildRunner {
            fn execute_child(
                &self,
                _workflow_name: &str,
                _parent_ctx: &ChildWorkflowContext,
                _params: ChildWorkflowInput,
            ) -> Result<crate::types::WorkflowResult> {
                unimplemented!()
            }
            fn resume_child(
                &self,
                _workflow_run_id: &str,
                _model: Option<&str>,
                _parent_ctx: &ChildWorkflowContext,
            ) -> Result<crate::types::WorkflowResult> {
                unimplemented!()
            }
            fn find_resumable_child(
                &self,
                _parent_run_id: &str,
                _workflow_name: &str,
            ) -> Result<Option<crate::types::WorkflowRun>> {
                unimplemented!()
            }
        }

        let parent = ExecutionState {
            persistence: Arc::new(InMemoryWorkflowPersistence::new()),
            action_registry: Arc::new(crate::traits::action_executor::ActionRegistry::new(
                HashMap::new(),
                None,
            )),
            script_env_provider: Arc::new(NoOpScriptEnvProvider),
            workflow_run_id: "run-1".to_string(),
            workflow_name: "wf".to_string(),
            run_ctx: {
                let mut vars = std::collections::HashMap::new();
                vars.insert("worktree_id", "wt".to_string());
                vars.insert("repo_path", "/repo".to_string());
                vars.insert("ticket_id", "TICK-1".to_string());
                vars.insert("repo_id", "repo-1".to_string());
                Arc::new(
                    crate::traits::run_context::NoopRunContext::with_vars(vars)
                        .with_working_dir("/tmp"),
                ) as Arc<dyn RunContext>
            },
            extra_plugin_dirs: vec!["plugins".to_string()],
            model: Some("gpt-4".to_string()),
            exec_config: WorkflowExecConfig::default(),
            inputs: {
                let mut m = HashMap::new();
                m.insert("key".to_string(), "val".to_string());
                m
            },
            parent_run_id: "parent-1".to_string(),
            depth: 3,
            target_label: Some("label".to_string()),
            step_results: {
                let mut m = HashMap::new();
                m.insert("step".to_string(), StepResult::default());
                m
            },
            contexts: vec![ContextEntry {
                step: "step".to_string(),
                iteration: 1,
                context: "ctx".to_string(),
                markers: vec![],
                structured_output: None,
                output_file: None,
            }],
            position: 42,
            all_succeeded: false,
            total_cost: 1.23,
            total_turns: 5,
            total_duration_ms: 1000,
            total_input_tokens: 100,
            total_output_tokens: 200,
            total_cache_read_input_tokens: 50,
            total_cache_creation_input_tokens: 25,
            has_llm_metrics: false,
            last_gate_feedback: Some("feedback".to_string()),
            gate_feedback_by_gate: HashMap::from([("g".to_string(), None)]),
            block_output: Some("output".to_string()),
            block_with: vec!["with".to_string()],
            resume_ctx: None,
            default_as_identity: Some("bot".to_string()),
            gate_resolvers: Default::default(),
            triggered_by_hook: true,
            schema_resolver: None,
            child_runner: Some(Arc::new(DummyChildRunner)),
            last_heartbeat_at: ExecutionState::new_heartbeat(),
            registry: Arc::new(crate::traits::item_provider::ItemProviderRegistry::new()),
            event_sinks: Arc::from(vec![]),
            cancellation: CancellationToken::new(),
            current_execution_id: Arc::new(std::sync::Mutex::new(None)),
            owner_token: None,
            lease_generation: None,
            pools: Default::default(),
        };

        let child_cancellation = CancellationToken::new();
        let child = parent.fork_child(child_cancellation.clone());

        // Shared config cloned
        assert_eq!(child.workflow_run_id, "run-1");
        assert_eq!(child.workflow_name, "wf");
        assert_eq!(child.run_ctx.working_dir_str(), "/tmp");
        assert_eq!(child.model, Some("gpt-4".to_string()));
        assert_eq!(child.depth, 3);
        assert_eq!(child.target_label, Some("label".to_string()));
        assert_eq!(child.default_as_identity, Some("bot".to_string()));
        assert_eq!(child.parent_run_id, "parent-1");

        // Runtime state reset
        assert!(child.inputs.is_empty(), "inputs should be cleared");
        assert!(
            child.step_results.is_empty(),
            "step_results should be cleared"
        );
        assert!(child.contexts.is_empty(), "contexts should be cleared");
        assert_eq!(child.position, 0);
        assert!(child.all_succeeded);
        assert_eq!(child.total_cost, 0.0);
        assert_eq!(child.total_turns, 0);
        assert_eq!(child.total_duration_ms, 0);
        assert_eq!(child.total_input_tokens, 0);
        assert_eq!(child.total_output_tokens, 0);
        assert_eq!(child.total_cache_read_input_tokens, 0);
        assert_eq!(child.total_cache_creation_input_tokens, 0);
        assert!(
            !child.has_llm_metrics,
            "has_llm_metrics should be reset in fork_child"
        );
        assert!(child.last_gate_feedback.is_none());
        assert!(child.gate_feedback_by_gate.is_empty());
        assert!(child.block_output.is_none());
        assert!(child.block_with.is_empty());
        assert!(child.resume_ctx.is_none());
        assert!(!child.triggered_by_hook);
        assert!(child.schema_resolver.is_none());
        assert!(
            child.child_runner.is_some(),
            "child_runner should be cloned from parent"
        );

        // Cancellation replaced
        assert!(!child.cancellation.is_cancelled());
        assert!(std::sync::Arc::ptr_eq(
            &child.current_execution_id,
            &child.current_execution_id
        ));
    }

    #[test]
    fn child_workflow_context_projects_fields() {
        use crate::cancellation::CancellationToken;
        use crate::events::{EngineEventData, EventSink};
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::script_env_provider::NoOpScriptEnvProvider;
        use crate::types::WorkflowExecConfig;

        struct TestSink;
        impl EventSink for TestSink {
            fn emit(&self, _: &EngineEventData) {}
        }

        let sinks: Arc<[Arc<dyn EventSink>]> = Arc::from(vec![
            Arc::new(TestSink) as Arc<dyn EventSink>,
            Arc::new(TestSink) as Arc<dyn EventSink>,
        ]);

        let mut state_inputs = HashMap::new();
        state_inputs.insert("ticket_id".to_string(), "TICK-42".to_string());
        state_inputs.insert("repo_id".to_string(), "repo-7".to_string());

        // Distinguishable by some non-default field; event_sinks below is the primary check.
        let exec_config = WorkflowExecConfig {
            dry_run: true,
            ..WorkflowExecConfig::default()
        };

        let parent = ExecutionState {
            persistence: Arc::new(InMemoryWorkflowPersistence::new()),
            action_registry: Arc::new(crate::traits::action_executor::ActionRegistry::new(
                HashMap::new(),
                None,
            )),
            script_env_provider: Arc::new(NoOpScriptEnvProvider),
            workflow_run_id: "run-projection-test".to_string(),
            workflow_name: "wf-projection".to_string(),
            run_ctx: {
                let mut vars = std::collections::HashMap::new();
                vars.insert("worktree_id", "wt-9".to_string());
                vars.insert("repo_path", "/repo/proj".to_string());
                vars.insert("ticket_id", "TICK-42".to_string());
                vars.insert("repo_id", "repo-7".to_string());
                Arc::new(
                    crate::traits::run_context::NoopRunContext::with_vars(vars)
                        .with_working_dir("/tmp/proj"),
                ) as Arc<dyn RunContext>
            },
            extra_plugin_dirs: vec!["plugin-a".to_string()],
            model: Some("opus".to_string()),
            exec_config: exec_config.clone(),
            inputs: state_inputs.clone(),
            parent_run_id: "parent-7".to_string(),
            depth: 2,
            target_label: Some("proj-label".to_string()),
            step_results: HashMap::new(),
            contexts: vec![],
            position: 11,
            all_succeeded: false,
            total_cost: 0.0,
            total_turns: 0,
            total_duration_ms: 0,
            total_input_tokens: 0,
            total_output_tokens: 0,
            total_cache_read_input_tokens: 0,
            total_cache_creation_input_tokens: 0,
            has_llm_metrics: false,
            last_gate_feedback: None,
            gate_feedback_by_gate: HashMap::new(),
            block_output: None,
            block_with: vec![],
            resume_ctx: None,
            default_as_identity: None,
            gate_resolvers: Default::default(),
            triggered_by_hook: true,
            schema_resolver: None,
            child_runner: None,
            last_heartbeat_at: ExecutionState::new_heartbeat(),
            registry: Arc::new(crate::traits::item_provider::ItemProviderRegistry::new()),
            event_sinks: Arc::clone(&sinks),
            cancellation: CancellationToken::new(),
            current_execution_id: Arc::new(std::sync::Mutex::new(None)),
            owner_token: None,
            lease_generation: None,
            pools: Default::default(),
        };

        let ctx = parent.child_workflow_context();

        // All fields project verbatim.
        assert_eq!(ctx.run_ctx.get("worktree_id").as_deref(), Some("wt-9"));
        assert_eq!(ctx.run_ctx.working_dir_str(), "/tmp/proj");
        assert_eq!(ctx.run_ctx.get("repo_path").as_deref(), Some("/repo/proj"));
        assert_eq!(ctx.run_ctx.get("ticket_id").as_deref(), Some("TICK-42"));
        assert_eq!(ctx.run_ctx.get("repo_id").as_deref(), Some("repo-7"));
        assert_eq!(ctx.extra_plugin_dirs, vec!["plugin-a"]);
        assert_eq!(ctx.workflow_run_id, "run-projection-test");
        assert_eq!(ctx.model.as_deref(), Some("opus"));
        assert!(ctx.exec_config.dry_run);
        assert_eq!(ctx.inputs, state_inputs);

        // event_sinks slice is shared, not deep-copied.
        assert_eq!(ctx.event_sinks.len(), 2);
        assert!(
            Arc::ptr_eq(&ctx.event_sinks, &sinks),
            "event_sinks slice should be shared via Arc, not cloned"
        );
    }

    use crate::test_helpers::CountingPersistence;

    /// Build a minimal ExecutionState wired to a CountingPersistence.
    fn make_state_with_counting_persistence(
        cp: std::sync::Arc<CountingPersistence>,
        run_id: String,
    ) -> ExecutionState {
        crate::test_helpers::make_test_execution_state(
            cp as Arc<dyn crate::traits::persistence::WorkflowPersistence>,
            run_id,
        )
    }

    /// When persistence reports the run cancelled, the helper sets
    /// `state.cancellation` and returns `Err(Cancelled)`.
    #[test]
    fn check_cancellation_throttled_propagates_external_cancel() {
        let cp = Arc::new(CountingPersistence::new());
        cp.set_cancelled(true);
        let state = make_state_with_counting_persistence(Arc::clone(&cp), "run-1".into());

        assert!(!state.cancellation.is_cancelled());
        let result = state.check_cancellation_throttled();
        assert!(
            matches!(result, Err(EngineError::Cancelled(_))),
            "expected Err(Cancelled), got {result:?}"
        );
        assert!(
            state.cancellation.is_cancelled(),
            "helper must set state.cancellation on external cancel"
        );
    }

    #[test]
    fn check_stuck_bounds_buffer() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::types::StepResult;

        let mut state = crate::test_helpers::make_test_execution_state(
            Arc::new(InMemoryWorkflowPersistence::new()),
            "run-bounds".into(),
        );

        let stuck_after = 3u32;
        let mut prev_marker_sets: VecDeque<HashSet<String>> = VecDeque::new();

        for i in 0u32..10 {
            let result = StepResult {
                markers: vec![format!("marker-{i}")],
                ..Default::default()
            };
            state.step_results.insert("step".to_string(), result);

            let res = check_stuck(
                &mut state,
                &mut prev_marker_sets,
                "step",
                "m",
                stuck_after,
                "while",
            );
            assert!(
                res.is_ok(),
                "should not be stuck with changing markers at iteration {i}"
            );
            assert!(
                prev_marker_sets.len() <= stuck_after as usize,
                "buffer exceeded stuck_after at iteration {i}: len={}",
                prev_marker_sets.len()
            );
        }
    }

    #[test]
    fn check_stuck_detects_stuck() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::types::StepResult;

        let mut state = crate::test_helpers::make_test_execution_state(
            Arc::new(InMemoryWorkflowPersistence::new()),
            "run-stuck".into(),
        );

        let stuck_after = 3u32;
        let mut prev_marker_sets: VecDeque<HashSet<String>> = VecDeque::new();

        let step = StepResult {
            markers: vec!["same-marker".to_string()],
            ..Default::default()
        };
        state.step_results.insert("step".to_string(), step);

        for i in 0u32..stuck_after {
            let res = check_stuck(
                &mut state,
                &mut prev_marker_sets,
                "step",
                "m",
                stuck_after,
                "while",
            );
            if i + 1 < stuck_after {
                assert!(res.is_ok(), "should not be stuck yet at iteration {i}");
            } else {
                assert!(res.is_err(), "should detect stuck at iteration {i}");
            }
        }
    }

    /// A state whose host gave it a shutdown flag, and the flag.
    fn make_state_with_shutdown_flag() -> (ExecutionState, Arc<std::sync::atomic::AtomicBool>) {
        let mut state = make_state_with_counting_persistence(
            Arc::new(CountingPersistence::new()),
            "run-1".into(),
        );
        let flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        state.exec_config.shutdown = Some(Arc::clone(&flag));
        (state, flag)
    }

    #[test]
    fn the_shutdown_flag_alone_cancels_with_engine_shutdown() {
        use crate::cancellation_reason::CancellationReason as R;
        let (state, flag) = make_state_with_shutdown_flag();
        assert!(state.error_if_cancelled_or_shut_down().is_ok());
        assert!(!state.cancellation.is_cancelled());

        flag.store(true, Ordering::SeqCst);
        let result = state.error_if_cancelled_or_shut_down();
        assert!(
            matches!(result, Err(EngineError::Cancelled(R::EngineShutdown))),
            "{result:?}"
        );
        assert_eq!(state.cancellation.reason(), Some(R::EngineShutdown));
    }

    #[test]
    fn a_cancelled_token_keeps_its_reason_over_the_shutdown_flag() {
        use crate::cancellation_reason::CancellationReason as R;
        let (state, flag) = make_state_with_shutdown_flag();
        state.cancellation.cancel(R::UserRequested(None));
        flag.store(true, Ordering::SeqCst);
        let result = state.error_if_cancelled_or_shut_down();
        assert!(
            matches!(result, Err(EngineError::Cancelled(R::UserRequested(None)))),
            "{result:?}"
        );
    }

    #[test]
    fn a_childs_shutdown_flag_does_not_hide_its_parents_reason() {
        use crate::cancellation_reason::CancellationReason as R;
        let (mut state, flag) = make_state_with_shutdown_flag();
        let parent = CancellationToken::new();
        state.cancellation = parent.child();
        parent.cancel(R::LeaseLost);
        flag.store(true, Ordering::SeqCst);
        let result = state.error_if_cancelled_or_shut_down();
        assert!(
            matches!(result, Err(EngineError::Cancelled(R::LeaseLost))),
            "{result:?}"
        );
        assert_eq!(state.cancellation.reason(), Some(R::LeaseLost));
    }

    #[test]
    fn sleep_unless_cancelled_sleeps_its_full_time() {
        let (state, _flag) = make_state_with_shutdown_flag();
        let started = Instant::now();
        state
            .sleep_unless_cancelled(Duration::from_millis(120))
            .unwrap();
        assert!(started.elapsed() >= Duration::from_millis(120));
    }

    #[test]
    fn sleep_unless_cancelled_returns_early_on_the_flag_and_on_the_token() {
        use crate::cancellation_reason::CancellationReason as R;
        for by_flag in [true, false] {
            let (state, flag) = make_state_with_shutdown_flag();
            let token = state.cancellation.clone();
            let stopper = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(100));
                if by_flag {
                    flag.store(true, Ordering::SeqCst);
                } else {
                    token.cancel(R::Timeout);
                }
            });
            let started = Instant::now();
            let result = state.sleep_unless_cancelled(Duration::from_secs(30));
            stopper.join().unwrap();
            assert!(started.elapsed() < Duration::from_secs(10));
            let expected = if by_flag {
                R::EngineShutdown
            } else {
                R::Timeout
            };
            assert!(
                matches!(&result, Err(EngineError::Cancelled(r)) if *r == expected),
                "{result:?}"
            );
        }
    }

    use crate::test_helpers::{bare_step_update as bare_update, seed_step_with};

    /// Seed a step at `position` that either failed with `fail` or completed.
    fn seed_step(
        p: &crate::persistence_memory::InMemoryWorkflowPersistence,
        run: &str,
        name: &str,
        position: i64,
        retry: i64,
        fail: Option<&str>,
    ) {
        use crate::traits::persistence::StepUpdate;
        let update = match fail {
            Some(err) => StepUpdate::failed(0, err.to_string(), retry as u32),
            None => {
                StepUpdate::completed(0, None, Some("ok".into()), None, None, retry as u32, None)
            }
        };
        seed_step_with(p, run, name, position, 0, update);
    }

    #[test]
    fn find_run_failure_cause_copies_the_failed_rows_cause() {
        use crate::traits::persistence::StepUpdate;
        let p = crate::persistence_memory::InMemoryWorkflowPersistence::new();
        p.seed_run("r");
        let cause = crate::types::StepFailureCause::TurnLimit {
            turns: 40,
            limit: 40,
        };
        seed_step_with(
            &p,
            "r",
            "implement",
            0,
            0,
            StepUpdate::failed(0, "turn_cap_reached: 40 turns", 0)
                .with_failure_cause(Some(cause.clone())),
        );
        let c = find_run_failure_cause(&p, "r").unwrap();
        assert_eq!(c.step_name.as_deref(), Some("implement"));
        assert_eq!(c.error, "turn_cap_reached: 40 turns");
        assert_eq!(c.cause, Some(cause));
    }

    #[test]
    fn find_run_failure_cause_has_no_cause_for_a_failure_without_one() {
        let p = crate::persistence_memory::InMemoryWorkflowPersistence::new();
        p.seed_run("r");
        seed_step(&p, "r", "boom", 0, 0, Some("exited 1"));
        assert_eq!(find_run_failure_cause(&p, "r").unwrap().cause, None);
    }

    #[test]
    fn find_run_failure_cause_reports_single_failed_step() {
        let p = crate::persistence_memory::InMemoryWorkflowPersistence::new();
        p.seed_run("r");
        seed_step(&p, "r", "ok", 0, 0, None);
        seed_step(&p, "r", "boom", 1, 0, Some("exited 1"));
        let c = find_run_failure_cause(&p, "r").unwrap();
        assert_eq!(c.step_name.as_deref(), Some("boom"));
        assert_eq!(c.error, "exited 1");
    }

    #[test]
    fn find_run_failure_cause_ignores_retried_then_succeeded() {
        let p = crate::persistence_memory::InMemoryWorkflowPersistence::new();
        p.seed_run("r");
        seed_step(&p, "r", "flaky", 0, 0, Some("first try"));
        seed_step(&p, "r", "flaky", 0, 1, None);
        seed_step(&p, "r", "later", 1, 0, Some("later failed"));
        let c = find_run_failure_cause(&p, "r").unwrap();
        assert_eq!(c.step_name.as_deref(), Some("later"));
    }

    #[test]
    fn find_run_failure_cause_lowest_position_wins() {
        let p = crate::persistence_memory::InMemoryWorkflowPersistence::new();
        p.seed_run("r");
        seed_step(&p, "r", "second", 2, 0, Some("b"));
        seed_step(&p, "r", "first", 1, 0, Some("a"));
        let c = find_run_failure_cause(&p, "r").unwrap();
        assert_eq!(c.step_name.as_deref(), Some("first"));
    }

    #[test]
    fn find_run_failure_cause_reports_timed_out_step() {
        let p = crate::persistence_memory::InMemoryWorkflowPersistence::new();
        p.seed_run("r");
        seed_step_with(
            &p,
            "r",
            "slow",
            0,
            0,
            bare_update(WorkflowStepStatus::TimedOut, None, None),
        );
        let c = find_run_failure_cause(&p, "r").unwrap();
        assert_eq!(c.step_name.as_deref(), Some("slow"));
        assert_eq!(c.error, WorkflowStepStatus::TimedOut.to_string());
    }

    #[test]
    fn find_run_failure_cause_error_falls_back_to_result_text_then_status() {
        let p = crate::persistence_memory::InMemoryWorkflowPersistence::new();
        p.seed_run("r");
        seed_step_with(
            &p,
            "r",
            "text-only",
            0,
            0,
            bare_update(WorkflowStepStatus::Failed, None, Some("from result text")),
        );
        let c = find_run_failure_cause(&p, "r").unwrap();
        assert_eq!(c.error, "from result text");

        let p = crate::persistence_memory::InMemoryWorkflowPersistence::new();
        p.seed_run("r");
        seed_step_with(
            &p,
            "r",
            "bare",
            0,
            0,
            bare_update(WorkflowStepStatus::Failed, None, None),
        );
        let c = find_run_failure_cause(&p, "r").unwrap();
        assert_eq!(c.error, WorkflowStepStatus::Failed.to_string());

        // step_error wins over result_text.
        let p = crate::persistence_memory::InMemoryWorkflowPersistence::new();
        p.seed_run("r");
        seed_step_with(
            &p,
            "r",
            "both",
            0,
            0,
            bare_update(WorkflowStepStatus::Failed, Some("err"), Some("text")),
        );
        assert_eq!(find_run_failure_cause(&p, "r").unwrap().error, "err");
    }

    #[test]
    fn find_run_failure_cause_none_when_get_steps_fails() {
        let p = crate::persistence_memory::InMemoryWorkflowPersistence::new();
        p.seed_run("r");
        seed_step(&p, "r", "boom", 0, 0, Some("exited 1"));
        p.set_fail_get_steps(true);
        assert!(find_run_failure_cause(&p, "r").is_none());
    }

    #[test]
    fn find_run_failure_cause_keys_steps_per_iteration() {
        // Same step name in two iterations: each (name, iteration, position) is its own
        // step, so an iteration-0 failure is still reported when iteration 1 succeeded.
        let p = crate::persistence_memory::InMemoryWorkflowPersistence::new();
        p.seed_run("r");
        seed_step_with(
            &p,
            "r",
            "loop-step",
            0,
            0,
            bare_update(WorkflowStepStatus::Failed, Some("iter0 failed"), None),
        );
        seed_step_with(
            &p,
            "r",
            "loop-step",
            1,
            1,
            bare_update(WorkflowStepStatus::Completed, None, Some("ok")),
        );
        let c = find_run_failure_cause(&p, "r").unwrap();
        assert_eq!(c.step_name.as_deref(), Some("loop-step"));
        assert_eq!(c.error, "iter0 failed");
    }

    fn attempt_row(
        name: &str,
        position: u32,
        status: WorkflowStepStatus,
        started_at: &str,
        retry_count: i64,
        id: &str,
        error: &str,
    ) -> WorkflowRunStep {
        let mut r = row(name, 0, position, status, id);
        r.started_at = Some(started_at.to_string());
        r.retry_count = retry_count;
        r.step_error = Some(error.to_string());
        r
    }

    #[test]
    fn failure_cause_ignores_earlier_attempt_after_resume() {
        let old_a = attempt_row(
            "A",
            3,
            WorkflowStepStatus::Failed,
            "2026-01-01T00:00:01Z",
            1,
            "1",
            "attempt 1",
        );
        let new_a = attempt_row(
            "A",
            3,
            WorkflowStepStatus::Completed,
            "2026-01-01T00:01:00Z",
            0,
            "2",
            "",
        );
        let b = attempt_row(
            "B",
            5,
            WorkflowStepStatus::Failed,
            "2026-01-01T00:02:00Z",
            0,
            "3",
            "b failed",
        );
        for steps in [
            vec![old_a.clone(), new_a.clone(), b.clone()],
            vec![new_a, old_a, b],
        ] {
            let c = failure_cause_from_steps(steps).unwrap();
            assert_eq!(c.step_name.as_deref(), Some("B"));
            assert_eq!(c.error, "b failed");
        }
    }

    #[test]
    fn failure_cause_reports_resumed_attempt_failure() {
        let old_a = attempt_row(
            "A",
            3,
            WorkflowStepStatus::Completed,
            "2026-01-01T00:00:01Z",
            1,
            "1",
            "",
        );
        let new_a = attempt_row(
            "A",
            3,
            WorkflowStepStatus::Failed,
            "2026-01-01T00:01:00Z",
            0,
            "2",
            "new error",
        );
        for steps in [vec![old_a.clone(), new_a.clone()], vec![new_a, old_a]] {
            let c = failure_cause_from_steps(steps).unwrap();
            assert_eq!(c.step_name.as_deref(), Some("A"));
            assert_eq!(c.error, "new error");
        }
    }

    #[test]
    fn failure_cause_retry_count_breaks_started_at_tie() {
        let t = "2026-01-01T00:00:01Z";
        let failed0 = attempt_row("A", 0, WorkflowStepStatus::Failed, t, 0, "1", "e");
        let done1 = attempt_row("A", 0, WorkflowStepStatus::Completed, t, 1, "2", "");
        assert!(failure_cause_from_steps(vec![failed0.clone(), done1.clone()]).is_none());
        assert!(failure_cause_from_steps(vec![done1, failed0]).is_none());

        let done0 = attempt_row("A", 0, WorkflowStepStatus::Completed, t, 0, "1", "");
        let failed1 = attempt_row("A", 0, WorkflowStepStatus::Failed, t, 1, "2", "e");
        assert!(failure_cause_from_steps(vec![done0.clone(), failed1.clone()]).is_some());
        assert!(failure_cause_from_steps(vec![failed1, done0]).is_some());
    }

    #[test]
    fn failure_cause_id_breaks_full_tie() {
        let t = "2026-01-01T00:00:01Z";
        let low = attempt_row("A", 0, WorkflowStepStatus::Failed, t, 0, "1", "low");
        let high = attempt_row("A", 0, WorkflowStepStatus::Failed, t, 0, "2", "high");
        for steps in [vec![low.clone(), high.clone()], vec![high, low]] {
            assert_eq!(failure_cause_from_steps(steps).unwrap().error, "high");
        }
    }

    #[test]
    fn find_run_failure_cause_none_without_failed_steps() {
        let p = crate::persistence_memory::InMemoryWorkflowPersistence::new();
        p.seed_run("r");
        seed_step(&p, "r", "ok", 0, 0, None);
        assert!(find_run_failure_cause(&p, "r").is_none());
    }

    #[test]
    fn child_failure_message_variants() {
        assert_eq!(child_failure_message("base", None), "base");
        let c = RunFailureCause {
            step_name: Some("s".into()),
            error: "e".into(),
            cause: None,
        };
        assert_eq!(child_failure_message("base", Some(&c)), "base: s: e");
        let c = RunFailureCause {
            step_name: None,
            error: "e".into(),
            cause: None,
        };
        assert_eq!(child_failure_message("base", Some(&c)), "base: e");
    }

    #[test]
    fn child_failure_message_truncates_by_chars() {
        let exact = RunFailureCause {
            step_name: None,
            error: "x".repeat(MAX_CHILD_FAILURE_CAUSE_CHARS),
            cause: None,
        };
        let m = child_failure_message("b", Some(&exact));
        assert!(!m.ends_with('…'));
        let long = RunFailureCause {
            step_name: None,
            error: format!(
                "{}é{}",
                "x".repeat(MAX_CHILD_FAILURE_CAUSE_CHARS - 1),
                "yyy"
            ),
            cause: None,
        };
        let m = child_failure_message("b", Some(&long));
        assert!(m.ends_with('…'));
        assert_eq!(
            m.chars().count(),
            "b: ".len() + MAX_CHILD_FAILURE_CAUSE_CHARS + 1
        );
    }

    #[test]
    fn fetch_child_completion_data_bubbles_contexts_in_position_order() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::persistence::{NewStep, StepUpdate};

        let p = InMemoryWorkflowPersistence::new();
        let child_run = "01CHILDRUNID0000000000000";
        p.seed_run(child_run);

        // Insert two steps in reverse position order to verify the function
        // sorts before bubbling — without sorting, contexts would land in
        // insertion order, which doesn't match the chronological order
        // parent-side agents expect.
        let step_b = p
            .insert_step(
                NewStep {
                    generation: 0,
                    workflow_run_id: child_run.to_string(),
                    step_name: "step-b".to_string(),
                    role: "actor".to_string(),
                    can_commit: false,
                    position: 2,
                    iteration: 0,
                    retry_count: Some(0),
                    gate: None,
                    script: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        let step_a = p
            .insert_step(
                NewStep {
                    generation: 0,
                    workflow_run_id: child_run.to_string(),
                    step_name: "step-a".to_string(),
                    role: "actor".to_string(),
                    can_commit: false,
                    position: 1,
                    iteration: 0,
                    retry_count: Some(0),
                    gate: None,
                    script: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();

        p.update_step(
            &step_a,
            StepUpdate::completed(
                0,
                None,
                Some("a-result".into()),
                Some("context-from-a".into()),
                Some(r#"["m-a"]"#.into()),
                0,
                Some(r#"{"k":"a"}"#.into()),
            ),
            chrono::Utc::now(),
        )
        .unwrap();
        p.update_step(
            &step_b,
            StepUpdate::completed(
                0,
                None,
                Some("b-result".into()),
                Some("context-from-b".into()),
                Some(r#"["m-b"]"#.into()),
                0,
                Some(r#"{"k":"b"}"#.into()),
            ),
            chrono::Utc::now(),
        )
        .unwrap();

        let ((final_markers, final_context), step_results, child_contexts) =
            fetch_child_completion_data(&p, child_run);

        // Final output is the highest-position step (step-b at position 2).
        assert_eq!(final_markers, vec!["m-b".to_string()]);
        assert_eq!(final_context, "context-from-b");

        // Both steps reachable by name in the bubble-up step_results map.
        assert!(step_results.contains_key("step-a"));
        assert!(step_results.contains_key("step-b"));

        // Child contexts bubbled in position order regardless of insert order,
        // and carry the per-step context_out + structured_output so parent
        // agents downstream of call_workflow can read them via prior_contexts.
        assert_eq!(child_contexts.len(), 2);
        assert_eq!(child_contexts[0].step, "step-a");
        assert_eq!(child_contexts[0].context, "context-from-a");
        assert_eq!(child_contexts[0].markers, vec!["m-a".to_string()]);
        assert_eq!(
            child_contexts[0].structured_output.as_deref(),
            Some(r#"{"k":"a"}"#)
        );
        assert_eq!(child_contexts[1].step, "step-b");
        assert_eq!(child_contexts[1].context, "context-from-b");
        assert_eq!(child_contexts[1].markers, vec!["m-b".to_string()]);
        assert_eq!(
            child_contexts[1].structured_output.as_deref(),
            Some(r#"{"k":"b"}"#)
        );
    }

    #[test]
    fn fetch_child_completion_data_returns_empty_contexts_on_persistence_error() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;

        let p = InMemoryWorkflowPersistence::new();
        p.set_fail_get_steps(true);

        let ((markers, context), step_results, child_contexts) =
            fetch_child_completion_data(&p, "any-run-id");

        assert!(markers.is_empty());
        assert!(context.is_empty());
        assert!(step_results.is_empty());
        assert!(child_contexts.is_empty());
    }

    #[test]
    fn child_workflow_context_new_sets_required_fields_and_zeros_optional() {
        use crate::traits::run_context::NoopRunContext;
        use crate::types::WorkflowExecConfig;

        let run_ctx = Arc::new(NoopRunContext::default()) as Arc<dyn RunContext>;
        let ctx = ChildWorkflowContext::new(
            Arc::clone(&run_ctx),
            vec!["plugins".to_string()],
            "run-42".to_string(),
            Some("gpt-4".to_string()),
            WorkflowExecConfig::default(),
            HashMap::new(),
            Arc::from(vec![]),
        );

        assert_eq!(ctx.workflow_run_id, "run-42");
        assert_eq!(ctx.extra_plugin_dirs, vec!["plugins"]);
        assert_eq!(ctx.model.as_deref(), Some("gpt-4"));
        assert!(ctx.inputs.is_empty());
        assert_eq!(ctx.event_sinks.len(), 0);
    }

    fn row(
        name: &str,
        iteration: i64,
        position: u32,
        status: WorkflowStepStatus,
        id: &str,
    ) -> WorkflowRunStep {
        WorkflowRunStep {
            id: id.to_string(),
            step_name: name.to_string(),
            iteration,
            position: position.into(),
            status,
            ..Default::default()
        }
    }

    #[test]
    fn resume_context_empty_and_failed_only_are_empty() {
        assert!(ResumeContext::default().is_empty());
        assert!(ResumeContext::from_steps(vec![]).is_empty());
        let ctx = ResumeContext::from_steps(vec![row("a", 0, 0, WorkflowStepStatus::Failed, "1")]);
        assert!(ctx.is_empty());
        let ctx =
            ResumeContext::from_steps(vec![row("a", 0, 0, WorkflowStepStatus::Completed, "1")]);
        assert!(!ctx.is_empty());
    }

    #[test]
    fn resume_context_claims_occurrences_in_position_order() {
        let mut ctx = ResumeContext::from_steps(vec![
            row("a", 0, 2, WorkflowStepStatus::Failed, "late"),
            row("a", 0, 0, WorkflowStepStatus::Completed, "first"),
        ]);
        assert_eq!(ctx.claim("a", 0).unwrap().id, "first");
        assert!(ctx.claim("a", 0).is_none(), "failed occurrence must run");
        assert!(ctx.claim("a", 0).is_none(), "past the last occurrence");
    }

    #[test]
    fn resume_context_keeps_latest_failed_attempt_with_child_run() {
        let mut older = row("a", 0, 0, WorkflowStepStatus::Failed, "older");
        older.started_at = Some("2026-01-01T00:00:00Z".to_string());
        older.child_run_id = Some("run-old".to_string());
        let mut newer = row("a", 0, 0, WorkflowStepStatus::Failed, "newer");
        newer.started_at = Some("2026-01-02T00:00:00Z".to_string());
        newer.child_run_id = Some("run-new".to_string());
        newer.result_text = Some("bad output".to_string());
        // A failed row with no child run is never a candidate.
        let mut unlinked = row("a", 0, 0, WorkflowStepStatus::Failed, "unlinked");
        unlinked.started_at = Some("2026-01-03T00:00:00Z".to_string());
        let ctx = ResumeContext::from_steps(vec![older, unlinked, newer]);
        let prior = ctx.next_prior_failed("a", 0).expect("failed attempt");
        assert_eq!(prior.child_run_id, "run-new");
        assert_eq!(prior.step_error.as_deref(), Some("bad output"));
        assert!(ctx.next_prior_failed("a", 1).is_none());
        assert!(ctx.next_prior_failed("b", 0).is_none());
    }

    #[test]
    fn resume_context_drops_failed_attempt_when_occurrence_completed() {
        let mut failed = row("a", 0, 0, WorkflowStepStatus::Failed, "f");
        failed.child_run_id = Some("run-1".to_string());
        let done = row("a", 0, 0, WorkflowStepStatus::Completed, "c");
        let ctx = ResumeContext::from_steps(vec![failed, done]);
        assert!(ctx.next_prior_failed("a", 0).is_none());
    }

    #[test]
    fn resume_context_prior_failed_peek_follows_cursor() {
        let mut failed = row("a", 0, 1, WorkflowStepStatus::Failed, "f");
        failed.child_run_id = Some("run-1".to_string());
        let mut ctx = ResumeContext::from_steps(vec![
            row("a", 0, 0, WorkflowStepStatus::Completed, "c"),
            failed,
        ]);
        assert!(ctx.next_prior_failed("a", 0).is_none());
        ctx.claim("a", 0);
        assert_eq!(ctx.next_prior_failed("a", 0).unwrap().child_run_id, "run-1");
    }

    #[test]
    fn resume_context_reuses_a_rejected_gate_row_only_when_the_run_waits_at_it() {
        let mut rejected = row("g", 0, 0, WorkflowStepStatus::Failed, "gate-1");
        rejected.gate_type = Some("human_approval".to_string());
        rejected.gate_approved_by = Some("alice".to_string());
        let reusable = |row: &WorkflowRunStep, id: Option<&str>| {
            let ctx = ResumeContext::from_steps_waiting_at(vec![row.clone()], id);
            assert_eq!(ctx.has_waiting(), ctx.next_waiting("g", 0).is_some());
            ctx.has_waiting()
        };
        assert!(reusable(&rejected, Some("gate-1")));
        assert!(!reusable(&rejected, Some("gate-2")));
        assert!(!reusable(&rejected, None));
        assert!(!ResumeContext::from_steps(vec![rejected.clone()]).has_waiting());

        // A timed-out row, or one settled by a cancel, records nobody's decision.
        let mut undecided = rejected.clone();
        undecided.gate_approved_by = None;
        assert!(!reusable(&undecided, Some("gate-1")));
    }

    #[test]
    fn resume_context_duplicate_completed_rows_use_latest() {
        let mut older = row("a", 0, 0, WorkflowStepStatus::Completed, "older");
        older.started_at = Some("2026-01-01T00:00:00Z".to_string());
        let mut newer = row("a", 0, 0, WorkflowStepStatus::Completed, "newer");
        newer.started_at = Some("2026-01-02T00:00:00Z".to_string());
        let mut ctx = ResumeContext::from_steps(vec![newer, older]);
        assert_eq!(ctx.claim("a", 0).unwrap().id, "newer");
    }

    #[test]
    fn resume_context_unknown_name_or_iteration_does_not_advance() {
        let mut ctx =
            ResumeContext::from_steps(vec![row("a", 0, 0, WorkflowStepStatus::Completed, "1")]);
        assert!(ctx.claim("missing", 0).is_none());
        assert!(ctx.claim("a", 1).is_none());
        assert_eq!(ctx.cursor("missing", 0), 0);
        assert_eq!(ctx.cursor("a", 1), 0);
        assert_eq!(ctx.claim("a", 0).unwrap().id, "1");
    }

    #[test]
    fn resume_context_advance_skips_occurrences() {
        let mut ctx = ResumeContext::from_steps(vec![
            row("a", 0, 0, WorkflowStepStatus::Completed, "1"),
            row("a", 0, 1, WorkflowStepStatus::Completed, "2"),
        ]);
        ctx.advance("a", 0, 1);
        assert_eq!(ctx.claim("a", 0).unwrap().id, "2");
    }

    #[test]
    #[allow(deprecated)]
    fn resume_context_step_map_view_holds_latest_completed_row() {
        let ctx = ResumeContext::from_steps(vec![
            row("a", 0, 0, WorkflowStepStatus::Completed, "1"),
            row("a", 0, 1, WorkflowStepStatus::Completed, "2"),
        ]);
        assert_eq!(ctx.step_map()["a"][&0].id, "2");
    }

    #[test]
    fn claim_completed_step_without_resume_ctx_is_none() {
        let mut state = crate::test_helpers::make_test_execution_state(
            Arc::new(crate::persistence_memory::InMemoryWorkflowPersistence::new()),
            "run".to_string(),
        );
        state.resume_ctx = None;
        assert!(claim_completed_step(&mut state, "a", 0).is_none());
    }

    // ---- loop cost ceiling (#257) ----

    fn cost_state() -> ExecutionState {
        crate::test_helpers::make_test_execution_state(
            Arc::new(crate::persistence_memory::InMemoryWorkflowPersistence::new()),
            "run".to_string(),
        )
    }

    #[test]
    fn check_max_cost_under_the_ceiling_goes_on() {
        let mut state = cost_state();
        for mode in [crate::dsl::OnMaxIter::Fail, crate::dsl::OnMaxIter::Continue] {
            assert!(check_max_cost(&mut state, 4.99, 5.0, &mode, || "x".into())
                .unwrap()
                .is_none());
        }
        assert!(state.all_succeeded);
    }

    #[test]
    fn check_max_cost_at_or_over_the_ceiling_continues() {
        let mut state = cost_state();
        let mode = crate::dsl::OnMaxIter::Continue;
        assert_eq!(
            check_max_cost(&mut state, 5.0, 5.0, &mode, || "why".into()).unwrap(),
            Some("why".to_string())
        );
        assert!(check_max_cost(&mut state, 6.5, 5.0, &mode, || "why".into())
            .unwrap()
            .is_some());
        assert!(state.all_succeeded);
    }

    #[test]
    fn check_max_cost_at_or_over_the_ceiling_fails_with_ceiling_and_spend() {
        for spent in [5.0, 6.004] {
            let mut state = cost_state();
            let err = check_max_cost(&mut state, spent, 5.0, &crate::dsl::OnMaxIter::Fail, || {
                max_cost_reason(spent, 5.0, "review", "blocking", "while")
            })
            .unwrap_err();
            let EngineError::Workflow(msg) = err else {
                panic!("expected a workflow error, got {err:?}");
            };
            assert_eq!(
                msg,
                format!("while review.blocking reached max_cost_usd ($5.00): spent ${spent:.2}")
            );
            assert!(!state.all_succeeded);
        }
    }

    #[test]
    fn resolve_cost_ceiling_reads_literals_and_templates() {
        let mut state = cost_state();
        state.inputs.insert("budget".into(), "7.5".into());
        state.inputs.insert("off".into(), String::new());
        let resolve = |state: &mut ExecutionState, raw: Option<&str>| {
            resolve_cost_ceiling(state, raw, "do", "r", "b")
        };
        assert_eq!(resolve(&mut state, None).unwrap(), None);
        assert_eq!(resolve(&mut state, Some("8")).unwrap(), Some(8.0));
        assert_eq!(resolve(&mut state, Some("{{budget}}")).unwrap(), Some(7.5));
        assert_eq!(resolve(&mut state, Some("{{off}}")).unwrap(), None);
        assert!(state.all_succeeded);
    }

    #[test]
    fn resolve_cost_ceiling_rejects_garbage() {
        for raw in ["lots", "0", "-3"] {
            let mut state = cost_state();
            state.inputs.insert("budget".into(), raw.into());
            let err =
                resolve_cost_ceiling(&mut state, Some("{{budget}}"), "do", "r", "b").unwrap_err();
            let EngineError::Workflow(msg) = err else {
                panic!("expected a workflow error, got {err:?}");
            };
            assert!(msg.starts_with("do r.b: Invalid max_cost_usd"), "{msg}");
            assert!(!state.all_succeeded);
        }
    }
}
