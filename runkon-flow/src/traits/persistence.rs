use std::collections::HashMap;

use crate::cancellation_reason::CancellationReason;
use crate::dsl::GateKind;
use crate::engine_error::EngineError;
use crate::status::{WorkflowRunStatus, WorkflowStepStatus};
use crate::types::{WaitingOn, WorkflowRun, WorkflowRunStep};

pub use crate::traits::gate_approval_store::{
    gate_approval_state_from_fields, GateAnswer, GateApprovalState, GateApprovalStore,
    GateDecisionStore,
};
pub use crate::types::FanOutItemRow;

/// Outcome of a guarded run-status write
/// ([`update_run_status`](RunStore::update_run_status) and
/// [`update_run_status_fenced`](RunStore::update_run_status_fenced)).
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunStatusWrite {
    /// The run now has the requested status.
    Applied,
    /// The transition guard ([`WorkflowRunStatus::can_transition_to`]) refused the
    /// write; nothing changed and the run keeps `status`.
    Kept { status: WorkflowRunStatus },
}

/// The error for a write whose lease fence (owner token and generation) no longer holds.
pub(crate) fn lease_lost() -> EngineError {
    EngineError::Cancelled(CancellationReason::LeaseLost)
}

/// The error for a run-row write or read that names a missing run.
pub(crate) fn run_not_found(run_id: &str) -> EngineError {
    EngineError::Persistence(format!("run {run_id} not found"))
}

/// Whether a run held by `owner` at `generation` is held by `token` at `expected_generation`.
pub(crate) fn fence_holds(
    owner: Option<&str>,
    generation: i64,
    token: &str,
    expected_generation: i64,
) -> bool {
    owner == Some(token) && generation == expected_generation
}

/// Run-status writes never set `Waiting`; `set_run_waiting` does, with its `waiting_on`.
pub(crate) fn refuse_waiting_status(status: &WorkflowRunStatus) -> Result<(), EngineError> {
    if matches!(status, WorkflowRunStatus::Waiting) {
        return Err(EngineError::Persistence(
            "Use set_run_waiting() to transition a workflow run to Waiting status".into(),
        ));
    }
    Ok(())
}

/// How many ancestors a backend's ancestor-wait recompute walks before it stops, a guard
/// against a `parent_workflow_run_id` cycle.
pub(crate) const MAX_ANCESTOR_DEPTH: usize = 64;

/// What an ancestor-wait recompute writes on one ancestor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AncestorWait {
    /// Leave the ancestor as it is.
    Keep,
    /// Set the ancestor `waiting` with this wait.
    Show(WaitingOn),
    /// Return the ancestor to `running` and clear its wait.
    Clear,
}

/// The wait an ancestor shows, by the rule [`RunStore::set_run_waiting`]
/// documents. `status` and `current` are the ancestor's; `child_waits` are the waits of
/// its direct children in `waiting` status. `own_gate_waits` rebuilds the ancestor's own
/// gate waits from its waiting gate rows; it is called only when the ancestor shows an
/// inherited wait, which may have hidden its own gate.
pub(crate) fn ancestor_wait(
    ancestor_id: &str,
    status: &WorkflowRunStatus,
    current: Option<&WaitingOn>,
    child_waits: &[WaitingOn],
    own_gate_waits: impl FnOnce() -> Result<Vec<WaitingOn>, EngineError>,
) -> Result<AncestorWait, EngineError> {
    if !matches!(
        status,
        WorkflowRunStatus::Running | WorkflowRunStatus::Waiting
    ) {
        return Ok(AncestorWait::Keep);
    }
    let waiting = *status == WorkflowRunStatus::Waiting;
    let inherited = waiting && current.is_some_and(|w| w.run_id() != ancestor_id);
    let own: Vec<WaitingOn> = match current {
        Some(w) if waiting && w.run_id() == ancestor_id => vec![w.clone()],
        _ if inherited => own_gate_waits()?,
        _ => Vec::new(),
    };
    match WaitingOn::most_pressing(own.iter().chain(child_waits)) {
        Some(best) if waiting && current == Some(best) => Ok(AncestorWait::Keep),
        Some(best) => Ok(AncestorWait::Show(best.clone())),
        None if inherited => Ok(AncestorWait::Clear),
        None => Ok(AncestorWait::Keep),
    }
}

/// What the ancestor-wait walk reads of one run.
pub(crate) struct AncestorState {
    pub parent: Option<String>,
    pub started_at: String,
    pub status: WorkflowRunStatus,
    pub waiting_on: Option<WaitingOn>,
}

/// The reads and writes of the ancestor-wait walk that differ by backend. The walk itself,
/// [`recompute_ancestor_waits`], is shared.
pub(crate) trait AncestorWaitStore {
    /// The run's state, or `None` when it is missing.
    fn ancestor(&mut self, run_id: &str) -> Result<Option<AncestorState>, EngineError>;
    /// The waits of `run_id`'s direct children in `waiting` status.
    fn child_waits(&mut self, run_id: &str) -> Result<Vec<WaitingOn>, EngineError>;
    /// The waits of `run_id`'s own `waiting` gate rows (see `GateWait::waits_from_rows`).
    /// `started_at` is the run's start, for a row without one.
    fn own_gate_waits(
        &mut self,
        run_id: &str,
        started_at: &str,
    ) -> Result<Vec<WaitingOn>, EngineError>;
    /// Write the decision on the run; `Keep` writes nothing.
    fn apply(&mut self, run_id: &str, decision: AncestorWait) -> Result<(), EngineError>;
}

/// Recompute the waits of `run_id`'s ancestors after its wait changed, by the rule
/// [`RunStore::set_run_waiting`] documents. Stops at a missing run or a
/// `parent_workflow_run_id` cycle, and after [`MAX_ANCESTOR_DEPTH`] ancestors.
pub(crate) fn recompute_ancestor_waits<S: AncestorWaitStore>(
    store: &mut S,
    run_id: &str,
) -> Result<(), EngineError> {
    let mut visited = std::collections::HashSet::from([run_id.to_string()]);
    let mut next = store.ancestor(run_id)?.and_then(|r| r.parent);
    while let Some(id) = next {
        if !visited.insert(id.clone()) || visited.len() > MAX_ANCESTOR_DEPTH {
            break;
        }
        let Some(ancestor) = store.ancestor(&id)? else {
            break;
        };
        next = ancestor.parent.clone();
        let child_waits = store.child_waits(&id)?;
        let decision = ancestor_wait(
            &id,
            &ancestor.status,
            ancestor.waiting_on.as_ref(),
            &child_waits,
            || store.own_gate_waits(&id, &ancestor.started_at),
        )?;
        store.apply(&id, decision)?;
    }
    Ok(())
}

/// A wait as the JSON stored in the `blocked_on` column.
#[cfg(feature = "sqlite")]
pub(crate) fn waiting_on_json(waiting_on: &WaitingOn) -> Result<String, EngineError> {
    serde_json::to_string(waiting_on)
        .map_err(|e| EngineError::Persistence(format!("serialize waiting_on: {e}")))
}

/// Parameters for creating a new workflow run.
pub struct NewRun {
    pub workflow_name: String,
    pub parent_run_id: String,
    pub dry_run: bool,
    pub trigger: String,
    pub definition_snapshot: Option<String>,
    pub parent_workflow_run_id: Option<String>,
}

/// Parameters for inserting a new workflow step.
///
/// When `retry_count` is `Some`, the step is inserted with `status = 'running'`
/// and `started_at` set atomically. When `None`, the step starts as `'pending'`.
///
/// `generation` must match the parent `workflow_runs.generation` at write time;
/// a mismatch means another engine re-claimed the run and the insert is rejected
/// with `EngineError::Cancelled(CancellationReason::LeaseLost)`, writing no row.
/// Default is intentionally not derived — a silent `generation: 0` would mask
/// stale-write bugs.
pub struct NewStep {
    pub generation: i64,
    pub workflow_run_id: String,
    pub step_name: String,
    pub role: String,
    pub can_commit: bool,
    pub position: i64,
    pub iteration: i64,
    /// `Some(n)` → insert as running with retry_count=n; `None` → insert as pending.
    pub retry_count: Option<i64>,
    /// Gate metadata. `Some` only for human gate steps; backends must persist it
    /// in the same write that creates the row (`gate_type`, `gate_prompt`,
    /// `gate_timeout`, `gate_options`) so no reader sees a gate step without it.
    pub gate: Option<GateStepInfo>,
}

/// One selectable option of a human gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateOption {
    pub value: String,
    pub label: String,
}

/// Metadata describing a human gate step, carried on [`NewStep::gate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateStepInfo {
    /// The gate's kind; backends write `gate_type.as_str()` to the `gate_type` column.
    pub gate_type: GateKind,
    pub prompt: Option<String>,
    pub timeout_secs: u64,
    /// Resolved options; empty when the gate defines none.
    pub options: Vec<GateOption>,
}

/// The four gate columns of a step row, derived from [`NewStep::gate`].
/// All `None` for non-gate steps. Backends destructure this instead of
/// re-deriving each column.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GateColumns {
    pub gate_type: Option<String>,
    pub gate_prompt: Option<String>,
    pub gate_timeout: Option<String>,
    pub gate_options: Option<String>,
}

impl NewStep {
    /// Gate column values to write with this step's row.
    pub fn gate_columns(&self) -> GateColumns {
        match &self.gate {
            Some(g) => GateColumns {
                gate_type: Some(g.gate_type.as_str().to_string()),
                gate_prompt: g.prompt.clone(),
                gate_timeout: Some(g.timeout_text()),
                gate_options: g.options_json(),
            },
            None => GateColumns::default(),
        }
    }
}

impl GateStepInfo {
    /// Column format for `gate_timeout`: `"{secs}s"`.
    pub fn timeout_text(&self) -> String {
        format!("{}s", self.timeout_secs)
    }

    /// Column format for `gate_options`: a JSON array of `{"value","label"}`
    /// objects, or `None` when there are no options.
    pub fn options_json(&self) -> Option<String> {
        if self.options.is_empty() {
            return None;
        }
        let arr: Vec<serde_json::Value> = self
            .options
            .iter()
            .map(|o| serde_json::json!({"value": o.value, "label": o.label}))
            .collect();
        Some(serde_json::Value::Array(arr).to_string())
    }
}

/// Fields to update on an existing workflow step.
///
/// `generation` must match the parent `workflow_runs.generation` at write time;
/// a mismatch means another engine re-claimed the run and the write is rejected
/// with `EngineError::Cancelled(CancellationReason::LeaseLost)`.
/// Default is intentionally not derived — a silent `generation: 0` would mask
/// stale-write bugs.
pub struct StepUpdate {
    pub generation: i64,
    pub status: WorkflowStepStatus,
    pub child_run_id: Option<String>,
    pub result_text: Option<String>,
    pub context_out: Option<String>,
    pub markers_out: Option<String>,
    pub retry_count: Option<i64>,
    pub structured_output: Option<String>,
    pub step_error: Option<String>,
    /// Path of a file the step produced, such as a script step's stderr log
    /// (#183). Persisted on terminal updates with COALESCE semantics: `None`
    /// keeps the value already stored.
    pub output_file: Option<String>,
}

impl StepUpdate {
    /// Set the `output_file` recorded with this update.
    pub fn with_output_file(mut self, output_file: Option<String>) -> Self {
        self.output_file = output_file;
        self
    }

    /// Convenience constructor for a successful step completion.
    pub fn completed(
        generation: i64,
        child_run_id: Option<String>,
        result_text: Option<String>,
        context_out: Option<String>,
        markers_out: Option<String>,
        attempt: u32,
        structured_output: Option<String>,
    ) -> Self {
        Self {
            generation,
            status: WorkflowStepStatus::Completed,
            child_run_id,
            result_text,
            context_out,
            markers_out,
            retry_count: Some(attempt as i64),
            structured_output,
            step_error: None,
            output_file: None,
        }
    }

    /// Convenience constructor for a failed step.
    pub fn failed(generation: i64, err_msg: impl Into<String>, attempt: u32) -> Self {
        Self::failed_with_child(generation, err_msg, attempt, None)
    }

    /// Convenience constructor for a failed step with an optional child run ID.
    pub fn failed_with_child(
        generation: i64,
        err_msg: impl Into<String>,
        attempt: u32,
        child_run_id: Option<String>,
    ) -> Self {
        Self::terminal_with_error(
            WorkflowStepStatus::Failed,
            generation,
            err_msg.into(),
            attempt,
            child_run_id,
        )
    }

    /// Convenience constructor for a step that stopped the run on purpose. The reason
    /// is stored as both `result_text` and `step_error`.
    pub fn stopped(
        generation: i64,
        reason: impl Into<String>,
        attempt: u32,
        child_run_id: Option<String>,
    ) -> Self {
        Self::terminal_with_error(
            WorkflowStepStatus::Stopped,
            generation,
            reason.into(),
            attempt,
            child_run_id,
        )
    }

    /// A terminal step update carrying `message` as both `result_text` and `step_error`.
    fn terminal_with_error(
        status: WorkflowStepStatus,
        generation: i64,
        message: String,
        attempt: u32,
        child_run_id: Option<String>,
    ) -> Self {
        Self {
            generation,
            status,
            child_run_id,
            result_text: Some(message.clone()),
            context_out: None,
            markers_out: None,
            retry_count: Some(attempt as i64),
            structured_output: None,
            step_error: Some(message),
            output_file: None,
        }
    }
}

/// Status values for fan-out items, mirroring the string constants stored in the DB.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FanOutItemStatus {
    Pending,
    Running,
    Completed,
    Failed,
    Skipped,
}

impl FanOutItemStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
        }
    }
}

impl TryFrom<&str> for FanOutItemStatus {
    type Error = String;
    fn try_from(s: &str) -> std::result::Result<Self, Self::Error> {
        match s {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "skipped" => Ok(Self::Skipped),
            other => Err(format!("unknown FanOutItemStatus: {other}")),
        }
    }
}

/// Update payload for a fan-out item, mapping the two existing update variants.
#[derive(Clone)]
pub enum FanOutItemUpdate {
    Running { child_run_id: String },
    Terminal { status: FanOutItemStatus },
}

/// Run rows: creating and reading runs, their status, and what a waiting run waits on.
///
/// One of the five stores whose union is [`WorkflowPersistence`]. All methods acquire a
/// lock internally; no external synchronization is needed.
pub trait RunStore: Send + Sync {
    fn create_run(&self, new_run: NewRun) -> Result<WorkflowRun, EngineError>;
    fn get_run(&self, run_id: &str) -> Result<Option<WorkflowRun>, EngineError>;
    fn list_active_runs(
        &self,
        statuses: &[WorkflowRunStatus],
    ) -> Result<Vec<WorkflowRun>, EngineError>;
    /// Update a run's status without a lease fence, for hosts and
    /// `FlowEngine::cancel_run`. The engine itself uses
    /// [`update_run_status_fenced`](Self::update_run_status_fenced).
    ///
    /// The write is guarded by [`WorkflowRunStatus::can_transition_to`]: nothing leaves
    /// a terminal status (`completed`, `failed`, `cancelled`, `stopped`), and a
    /// `cancelling` run can only become `cancelled`. A refused write changes nothing and
    /// returns [`RunStatusWrite::Kept`] with the status the run keeps. A missing run is
    /// an `EngineError::Persistence`.
    ///
    /// An applied write always clears `waiting_on`, and sets `ended_at` when `status` is
    /// terminal. When it applies `Cancelled`, the run's `waiting` step rows become
    /// `failed` with `step_error = "cancelled"` in the same write, so a cancelled run
    /// never leaves a gate waiting. An applied write also recomputes the run's ancestors'
    /// waits, as [`set_run_waiting`](Self::set_run_waiting) describes, in the same write.
    ///
    /// NOTE: must not be called with `WorkflowRunStatus::Waiting` — use
    /// [`set_run_waiting`](Self::set_run_waiting) instead.
    fn update_run_status(
        &self,
        run_id: &str,
        status: WorkflowRunStatus,
        result_summary: Option<&str>,
        error: Option<&str>,
    ) -> Result<RunStatusWrite, EngineError>;
    /// [`update_run_status`](Self::update_run_status), fenced by the lease: the engine's
    /// run-status writes.
    ///
    /// The checks run atomically, in this order:
    /// 1. the run is missing: `EngineError::Persistence`;
    /// 2. the run's `owner_token` is not `token` or its `generation` is not `generation`
    ///    (another engine took the run over): `EngineError::Cancelled(LeaseLost)`,
    ///    writing nothing;
    /// 3. the transition guard refuses: `Ok(RunStatusWrite::Kept { .. })`;
    /// 4. otherwise the write applies as for `update_run_status`, including the
    ///    settle of waiting steps on `Cancelled`.
    fn update_run_status_fenced(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
        status: WorkflowRunStatus,
        result_summary: Option<&str>,
        error: Option<&str>,
    ) -> Result<RunStatusWrite, EngineError>;
    /// Reopen a `failed` run for `FlowEngine::resume`, fenced like
    /// [`update_run_status_fenced`](Self::update_run_status_fenced) (missing run: error;
    /// fence mismatch: `LeaseLost`).
    ///
    /// The only way out of a terminal status. Changes the run only when its status is
    /// `failed`: it becomes `running` and `ended_at`, `error`, `result_summary` and
    /// `waiting_on` are cleared, and its ancestors' waits are recomputed. Returns whether
    /// the run was reopened.
    fn reopen_failed_run(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
    ) -> Result<bool, EngineError>;
    /// Move a run to `Waiting` and record what it waits on: a gate (`Person` or
    /// `Automatic`) or a resource pool (`Resource`). `waiting_on.run_id()` is normally
    /// `run_id`, and `since` an RFC 3339 UTC timestamp. SQLite stores the value as JSON
    /// in the `blocked_on` column.
    ///
    /// This is the only way into `Waiting`. Fenced by the lease: it changes the run only
    /// when its `owner_token` is `token`, its `generation` is `generation`, and its status
    /// is `pending`, `running` or `waiting`, so it never overwrites a cancel, a terminal
    /// status or another engine's run. Returns `Ok(false)` when no row changed (run
    /// missing, fence mismatch, `cancelling` or terminal); callers treat it as best effort.
    ///
    /// **Ancestors.** In the same write (lock or transaction), the backend recomputes
    /// every ancestor reached through `parent_workflow_run_id`, from the direct parent up.
    /// An ancestor's candidates are the waits of its direct children in `waiting` status
    /// plus its own gate wait (one whose `run_id` is the ancestor's id); it shows the most
    /// pressing one ([`WaitingOn::most_pressing`]: `Person` first, then the oldest
    /// `since`) with status `waiting`. An ancestor left with no candidate that waited on an
    /// inherited wait goes back to `running`. Only `running` and `waiting` ancestors are
    /// changed: a `pending`, `cancelling` or terminal ancestor is left alone. Ancestor
    /// writes are not fenced by the ancestor's lease. The walk stops at a run with no
    /// parent, or whose parent is not in this store, so propagation needs hosts to set
    /// `parent_workflow_run_id` on child runs in the same store. The writes that clear a
    /// wait ([`clear_run_waiting`](Self::clear_run_waiting), an applied
    /// [`update_run_status`](Self::update_run_status) or
    /// [`update_run_status_fenced`](Self::update_run_status_fenced), and
    /// [`reopen_failed_run`](Self::reopen_failed_run)) recompute ancestors the same way.
    /// Implementors must maintain this.
    fn set_run_waiting(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
        waiting_on: &WaitingOn,
    ) -> Result<bool, EngineError>;
    /// Move a `Waiting` run back to `Running` and clear `waiting_on`.
    ///
    /// Fenced like [`set_run_waiting`](Self::set_run_waiting), and changes the run only
    /// when its status is `waiting`; a `cancelling` written while a gate waited is left
    /// alone. Returns whether a row changed. A changed row recomputes the run's ancestors'
    /// waits in the same write, as `set_run_waiting` describes.
    fn clear_run_waiting(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
    ) -> Result<bool, EngineError>;
}

/// Step rows: one per step attempt of a run.
///
/// One of the five stores whose union is [`WorkflowPersistence`].
pub trait StepStore: Send + Sync {
    /// Insert a step row, fenced by lease generation.
    ///
    /// The generation check and the insert must be atomic: if
    /// `new_step.generation` differs from the run's current generation, write
    /// nothing and return `EngineError::Cancelled(CancellationReason::LeaseLost)`.
    /// A missing run is an error, not `LeaseLost`.
    fn insert_step(&self, new_step: NewStep) -> Result<String, EngineError>;
    fn update_step(&self, step_id: &str, update: StepUpdate) -> Result<(), EngineError>;
    fn get_steps(&self, run_id: &str) -> Result<Vec<WorkflowRunStep>, EngineError>;
}

/// Fan-out item rows: the items a `foreach` step dispatches.
///
/// One of the five stores whose union is [`WorkflowPersistence`].
pub trait FanOutStore: Send + Sync {
    /// Insert a new fan-out item row. Backends serialize `context` as JSON.
    fn insert_fan_out_item(
        &self,
        step_run_id: &str,
        item_type: &str,
        item_id: &str,
        item_ref: &str,
        context: &HashMap<String, String>,
    ) -> Result<String, EngineError>;
    fn update_fan_out_item(
        &self,
        item_id: &str,
        update: FanOutItemUpdate,
    ) -> Result<(), EngineError>;
    /// Flush a batch of fan-out item updates in a single operation.
    ///
    /// The default impl loops over `update_fan_out_item` for backwards compatibility.
    /// Production backends override this with a transactional bulk-write.
    fn batch_update_fan_out_items(
        &self,
        updates: &[(String, FanOutItemUpdate)],
    ) -> Result<(), EngineError> {
        for (id, update) in updates {
            self.update_fan_out_item(id, update.clone())?;
        }
        Ok(())
    }
    fn get_fan_out_items(
        &self,
        step_run_id: &str,
        status_filter: Option<FanOutItemStatus>,
    ) -> Result<Vec<FanOutItemRow>, EngineError>;
}

/// Run ownership: acquiring and releasing the lease that fences an engine's writes, and
/// reading whether a run was cancelled.
///
/// One of the five stores whose union is [`WorkflowPersistence`].
pub trait LeaseStore: Send + Sync {
    /// Atomically claim ownership of a workflow run. Returns the new generation on
    /// success, or `None` if another engine already holds the lease.
    fn acquire_lease(
        &self,
        run_id: &str,
        token: &str,
        ttl_seconds: i64,
    ) -> Result<Option<i64>, EngineError>;

    /// Give up a lease held by `token` at `generation`, so another engine (or the same
    /// token) can take the run over at once instead of waiting for the lease to expire.
    ///
    /// Fenced like the other lease writes. When the run's `owner_token` is `token` and its
    /// `generation` is `generation`, the backend clears `owner_token` and `lease_until`
    /// and returns `Ok(true)`. The run's `generation` and status are left unchanged: the
    /// next [`acquire_lease`](Self::acquire_lease), by any token, bumps the generation,
    /// so writes fenced by the released `(token, generation)` fail with `LeaseLost`
    /// afterwards.
    ///
    /// On a fence mismatch (another token holds the run, or `generation` is stale) or a
    /// missing run, nothing changes and the result is `Ok(false)`: releasing is best
    /// effort, and a stale holder's release is harmless.
    fn release_lease(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
    ) -> Result<bool, EngineError>;

    /// Returns true if the run has been cancelled (e.g. via external request).
    fn is_run_cancelled(&self, run_id: &str) -> Result<bool, EngineError>;
}

/// All persistence reads and writes the workflow engine needs: the union of
/// [`RunStore`], [`StepStore`], [`FanOutStore`], [`LeaseStore`] and
/// [`GateDecisionStore`].
///
/// The trait has no methods of its own and a blanket impl for every type that implements
/// the five stores, so the engine can keep holding an `Arc<dyn WorkflowPersistence>`.
/// Implementers implement the five store traits, not this one. Callers that call store
/// methods on a concrete store (`InMemoryWorkflowPersistence`,
/// `SqliteWorkflowPersistence`) import the trait that defines the method, or
/// [`prelude`]`::*`.
pub trait WorkflowPersistence:
    RunStore + StepStore + FanOutStore + LeaseStore + GateDecisionStore + Send + Sync
{
}

impl<T> WorkflowPersistence for T where
    T: ?Sized + RunStore + StepStore + FanOutStore + LeaseStore + GateDecisionStore
{
}

/// The six persistence traits, for callers that call store methods on a concrete store:
/// `use runkon_flow::traits::persistence::prelude::*;`.
pub mod prelude {
    pub use super::{
        FanOutStore, GateDecisionStore, LeaseStore, RunStore, StepStore, WorkflowPersistence,
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::status::WorkflowStepStatus;

    #[test]
    fn pending_when_status_is_waiting_and_no_approved_at() {
        let state = gate_approval_state_from_fields(None, WorkflowStepStatus::Waiting, None, None);
        assert!(matches!(state, GateApprovalState::Pending));
    }

    #[test]
    fn approved_when_approved_at_is_set_regardless_of_status() {
        let state = gate_approval_state_from_fields(
            Some("2025-01-01T00:00:00Z"),
            WorkflowStepStatus::Waiting,
            Some("lgtm".into()),
            None,
        );
        match state {
            GateApprovalState::Approved { feedback, .. } => {
                assert_eq!(feedback.as_deref(), Some("lgtm"));
            }
            other => panic!("expected Approved, got {other:?}"),
        }
    }

    #[test]
    fn pending_when_status_completed_and_no_approved_at() {
        // A completed step is not an approval: only `gate_approved_at` is.
        let state = gate_approval_state_from_fields(
            None,
            WorkflowStepStatus::Completed,
            None,
            Some(vec!["option-a".to_string()]),
        );
        assert!(matches!(state, GateApprovalState::Pending), "{state:?}");
    }

    #[test]
    fn approved_when_status_completed_and_approved_at_is_set() {
        let selections = vec!["option-a".to_string()];
        let state = gate_approval_state_from_fields(
            Some("2025-01-01T00:00:00Z"),
            WorkflowStepStatus::Completed,
            None,
            Some(selections.clone()),
        );
        match state {
            GateApprovalState::Approved {
                feedback,
                selections: s,
            } => {
                assert!(feedback.is_none());
                assert_eq!(s, Some(selections));
            }
            other => panic!("expected Approved, got {other:?}"),
        }
    }

    #[test]
    fn rejected_when_status_failed_surfaces_feedback() {
        let state = gate_approval_state_from_fields(
            None,
            WorkflowStepStatus::Failed,
            Some("not ready".into()),
            None,
        );
        match state {
            GateApprovalState::Rejected { feedback } => {
                assert_eq!(feedback.as_deref(), Some("not ready"));
            }
            other => panic!("expected Rejected, got {other:?}"),
        }
    }

    #[test]
    fn rejected_with_no_feedback_when_none_stored() {
        let state = gate_approval_state_from_fields(None, WorkflowStepStatus::Failed, None, None);
        match state {
            GateApprovalState::Rejected { feedback } => {
                assert!(feedback.is_none());
            }
            other => panic!("expected Rejected, got {other:?}"),
        }
    }

    #[test]
    fn step_update_completed_sets_correct_fields() {
        let update = StepUpdate::completed(
            7,
            Some("child-123".into()),
            Some("result".into()),
            Some("ctx".into()),
            Some("markers".into()),
            3,
            Some("{\"key\": \"val\"}".into()),
        );
        assert_eq!(update.generation, 7);
        assert_eq!(update.status, WorkflowStepStatus::Completed);
        assert_eq!(update.child_run_id, Some("child-123".into()));
        assert_eq!(update.result_text, Some("result".into()));
        assert_eq!(update.context_out, Some("ctx".into()));
        assert_eq!(update.markers_out, Some("markers".into()));
        assert_eq!(update.retry_count, Some(3));
        assert_eq!(update.structured_output, Some("{\"key\": \"val\"}".into()));
        assert!(update.step_error.is_none());
    }

    #[test]
    fn step_update_failed_sets_correct_fields() {
        let update = StepUpdate::failed(5, "oops", 2);
        assert_eq!(update.generation, 5);
        assert_eq!(update.status, WorkflowStepStatus::Failed);
        assert_eq!(update.result_text, Some("oops".into()));
        assert_eq!(update.step_error, Some("oops".into()));
        assert!(update.child_run_id.is_none());
        assert!(update.context_out.is_none());
        assert!(update.markers_out.is_none());
        assert!(update.structured_output.is_none());
        assert_eq!(update.retry_count, Some(2));
    }

    #[test]
    fn step_update_stopped_sets_correct_fields() {
        let update = StepUpdate::stopped(4, "not ready", 0, Some("child-7".into()));
        assert_eq!(update.generation, 4);
        assert_eq!(update.status, WorkflowStepStatus::Stopped);
        assert_eq!(update.result_text, Some("not ready".into()));
        assert_eq!(update.step_error, Some("not ready".into()));
        assert_eq!(update.child_run_id, Some("child-7".into()));
        assert_eq!(update.retry_count, Some(0));
        assert!(update.context_out.is_none());
        assert!(update.markers_out.is_none());
        assert!(update.structured_output.is_none());
    }

    #[test]
    fn step_update_failed_with_child_sets_child_run_id() {
        let update = StepUpdate::failed_with_child(3, "child err", 1, Some("child-run-42".into()));
        assert_eq!(update.generation, 3);
        assert_eq!(update.status, WorkflowStepStatus::Failed);
        assert_eq!(update.result_text, Some("child err".into()));
        assert_eq!(update.step_error, Some("child err".into()));
        assert_eq!(update.child_run_id, Some("child-run-42".into()));
        assert_eq!(update.retry_count, Some(1));
        assert!(update.context_out.is_none());
        assert!(update.markers_out.is_none());
        assert!(update.structured_output.is_none());
    }
}

#[cfg(test)]
mod gate_info_tests {
    use super::*;

    fn info(options: Vec<GateOption>) -> GateStepInfo {
        GateStepInfo {
            gate_type: GateKind::parse("human"),
            prompt: Some("ok?".into()),
            timeout_secs: 90,
            options,
        }
    }

    #[test]
    fn timeout_text_format() {
        assert_eq!(info(vec![]).timeout_text(), "90s");
    }

    #[test]
    fn options_json_empty_is_none() {
        assert_eq!(info(vec![]).options_json(), None);
    }

    #[test]
    fn options_json_shape() {
        let json = info(vec![GateOption {
            value: "a".into(),
            label: "Alpha".into(),
        }])
        .options_json()
        .unwrap();
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v[0]["value"], "a");
        assert_eq!(v[0]["label"], "Alpha");
    }

    fn new_step(gate: Option<GateStepInfo>) -> NewStep {
        NewStep {
            generation: 0,
            workflow_run_id: "run".into(),
            step_name: "gate".into(),
            role: "gate".into(),
            can_commit: false,
            position: 0,
            iteration: 0,
            retry_count: None,
            gate,
        }
    }

    #[test]
    fn gate_columns_none_is_default() {
        assert_eq!(new_step(None).gate_columns(), GateColumns::default());
    }

    #[test]
    fn gate_columns_without_prompt_or_options() {
        let mut g = info(vec![]);
        g.prompt = None;
        let cols = new_step(Some(g)).gate_columns();
        assert_eq!(cols.gate_type.as_deref(), Some("human"));
        assert_eq!(cols.gate_timeout.as_deref(), Some("90s"));
        assert_eq!(cols.gate_prompt, None);
        assert_eq!(cols.gate_options, None);
    }

    #[test]
    fn gate_columns_with_prompt_and_options() {
        let cols = new_step(Some(info(vec![GateOption {
            value: "a".into(),
            label: "Alpha".into(),
        }])))
        .gate_columns();
        assert_eq!(cols.gate_type.as_deref(), Some("human"));
        assert_eq!(cols.gate_prompt.as_deref(), Some("ok?"));
        assert_eq!(cols.gate_timeout.as_deref(), Some("90s"));
        let v: serde_json::Value = serde_json::from_str(&cols.gate_options.unwrap()).unwrap();
        assert_eq!(v, serde_json::json!([{"value": "a", "label": "Alpha"}]));
    }
}
