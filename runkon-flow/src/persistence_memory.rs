#![allow(dead_code)]

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};

use crate::engine_error::EngineError;
use crate::extensions::Extensions;
use crate::status::{WorkflowRunStatus, WorkflowStepStatus};
use crate::traits::gate_approval_store::{
    gate_approval_state_from_fields, gate_unanswerable_reason, GateAnswer, GateApprovalState,
    GateDecisionStore,
};
use crate::traits::persistence::{
    check_list_args, fence_holds, lease_expiry, lease_lost, recompute_ancestor_waits,
    refuse_waiting_status, run_not_found, walk_ancestors, walk_descendants, AncestorState,
    AncestorWait, AncestorWaitStore, FanOutItemStatus, FanOutItemUpdate, FanOutStore, LeaseStore,
    NewRun, NewStep, PauseWrite, RunFilter, RunParent, RunStatusWrite, RunStore,
    StepProgressUpdate, StepStore, StepUpdate,
};
use crate::traits::schema::{SchemaStore, SchemaVersions, FLOW_SCHEMA_VERSION};
use crate::types::{
    FanOutItemRow, GateWait, NewRunWait, PauseRequest, RunSummary, RunWaitKind, RunWaitRow,
    StepUsage, StepUsageRow, UsageTotals, WaitingOn, WorkflowRun, WorkflowRunStep,
};
use runkon_pool::{wake, WakeCounter};

struct InMemoryStore {
    runs: HashMap<String, WorkflowRun>,
    steps: HashMap<String, WorkflowRunStep>,
    fan_out_items: HashMap<String, FanOutItemRow>,
    /// Secondary index: step_run_id → (item_type, item_id) → fan_out_item id for O(1)
    /// idempotency check.
    fan_out_index: HashMap<String, HashMap<(String, String), String>>,
    /// Insertion-order list of fan_out_item ids; used to return items in stable order
    /// (mirrors real SQLite behaviour where rows sort by rowid = insertion order).
    fan_out_order: Vec<String>,
    /// `workflow_step_usage` rows, in insertion order.
    usage: Vec<StepUsageRow>,
    /// `workflow_run_waits` rows, in insertion order.
    waits: Vec<RunWaitRow>,
}

/// In-memory implementation of `WorkflowPersistence` for test isolation.
///
/// All state is held in a `Mutex<InMemoryStore>` and discarded when the struct
/// is dropped. No SQLite or filesystem access is required.
pub struct InMemoryWorkflowPersistence {
    store: Mutex<InMemoryStore>,
    /// When `true`, `get_fan_out_items` returns a `Persistence` error.
    fail_get_fan_out_items: AtomicBool,
    /// When `true`, `get_steps` returns a `Workflow` error.
    fail_get_steps: AtomicBool,
    /// When `true`, `get_run` returns a `Persistence` error.
    fail_get_run: AtomicBool,
    /// When `true`, `acquire_lease` returns a `Persistence` error.
    fail_acquire_lease: AtomicBool,
    /// How many of the next `acquire_lease` calls return a `Persistence` error.
    fail_next_acquire_leases: AtomicUsize,
    /// How many `acquire_lease` calls an injected failure has ended.
    failed_acquire_leases: AtomicUsize,
    /// Raised when a run ends or suspends and when a gate is answered.
    wake: Option<Arc<WakeCounter>>,
}

impl InMemoryWorkflowPersistence {
    pub fn new() -> Self {
        Self {
            store: Mutex::new(InMemoryStore {
                runs: HashMap::new(),
                steps: HashMap::new(),
                fan_out_items: HashMap::new(),
                fan_out_index: HashMap::new(),
                fan_out_order: Vec::new(),
                usage: Vec::new(),
                waits: Vec::new(),
            }),
            fail_get_fan_out_items: AtomicBool::new(false),
            fail_get_steps: AtomicBool::new(false),
            fail_get_run: AtomicBool::new(false),
            fail_acquire_lease: AtomicBool::new(false),
            fail_next_acquire_leases: AtomicUsize::new(0),
            failed_acquire_leases: AtomicUsize::new(0),
            wake: None,
        }
    }

    /// The store, raising `counter` when a run ends or suspends and when a gate is
    /// answered, as the SQLite store raises `runkon_wake`. Give the same counter to the
    /// other in-memory stores and to the queue runner's `watch`.
    pub fn with_wake(mut self, counter: Arc<WakeCounter>) -> Self {
        self.wake = Some(counter);
        self
    }

    /// Raise the wake counter after a status write applied a terminal status.
    fn raise_on_end(&self, write: &RunStatusWrite, status_was_terminal: bool) {
        if status_was_terminal && *write == RunStatusWrite::Applied {
            wake::raise(self.wake.as_ref());
        }
    }
}

impl Default for InMemoryWorkflowPersistence {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryWorkflowPersistence {
    /// Inject a failure into `get_fan_out_items`. When `fail` is `true`, the next
    /// call to `get_fan_out_items` returns `EngineError::Persistence`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_fail_get_fan_out_items(&self, fail: bool) {
        self.fail_get_fan_out_items
            .store(fail, std::sync::atomic::Ordering::Relaxed);
    }

    /// Inject a failure into `get_steps`. When `fail` is `true`, every call to
    /// `get_steps` returns `EngineError::Workflow`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_fail_get_steps(&self, fail: bool) {
        self.fail_get_steps
            .store(fail, std::sync::atomic::Ordering::Relaxed);
    }

    /// Inject a failure into `get_run`. When `fail` is `true`, every call to
    /// `get_run` returns `EngineError::Persistence`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_fail_get_run(&self, fail: bool) {
        self.fail_get_run
            .store(fail, std::sync::atomic::Ordering::Relaxed);
    }

    /// Inject a failure into `acquire_lease`. When `fail` is `true`, every call
    /// to `acquire_lease` returns `EngineError::Persistence`. Used to test the
    /// refresh-thread DB error path.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_fail_acquire_lease(&self, fail: bool) {
        self.fail_acquire_lease
            .store(fail, std::sync::atomic::Ordering::Relaxed);
    }

    /// Inject a failure into the next `n` calls to `acquire_lease`: each returns
    /// `EngineError::Persistence`, and the calls after them work. Used to test a lease
    /// renewal that fails for a while and then works.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn fail_next_acquire_leases(&self, n: usize) {
        self.fail_next_acquire_leases.store(n, Ordering::SeqCst);
    }

    /// How many calls to `acquire_lease` an injected failure has ended, through
    /// [`set_fail_acquire_lease`](Self::set_fail_acquire_lease) or
    /// [`fail_next_acquire_leases`](Self::fail_next_acquire_leases).
    #[cfg(any(test, feature = "test-utils"))]
    pub fn failed_acquire_leases(&self) -> usize {
        self.failed_acquire_leases.load(Ordering::SeqCst)
    }

    /// Test helper: insert a minimal `WorkflowRun` with the given `id` so that
    /// `acquire_lease` can find it. Use this in tests that call `FlowEngine::run`
    /// or `FlowEngine::resume` against an `InMemoryWorkflowPersistence` without
    /// going through `create_run` (which generates its own id).
    #[cfg(test)]
    pub fn seed_run(&self, id: &str) {
        let now = chrono::Utc::now().to_rfc3339();
        let run = crate::types::WorkflowRun {
            id: id.to_string(),
            workflow_name: String::new(),
            parent_run_id: String::new(),
            status: crate::status::WorkflowRunStatus::Pending,
            dry_run: false,
            trigger: "test".to_string(),
            started_at: now,
            ended_at: None,
            result_summary: None,
            error: None,
            definition_snapshot: None,
            inputs: std::collections::HashMap::new(),
            parent_workflow_run_id: None,
            iteration: 0,
            waiting_on: None,
            workflow_title: None,
            total_duration_ms: None,
            dismissed: false,
            pause: None,
            extensions: Extensions::default(),
            owner_token: None,
            lease_until: None,
            generation: 0,
        };
        self.store.lock().unwrap().runs.insert(id.to_string(), run);
    }

    /// Test helper: expire the current lease for `run_id` so another engine can resume
    /// it, as when the previous owner has stopped.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn expire_lease(&self, run_id: &str) {
        let mut store = self.store.lock().unwrap();
        if let Some(run) = store.runs.get_mut(run_id) {
            run.lease_until = Some("1970-01-01T00:00:00Z".to_string());
        }
    }

    /// Test helper: set the `dismissed` flag of `run_id`, as a host does. Nothing in
    /// runkon writes it.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_run_dismissed(&self, run_id: &str, dismissed: bool) {
        let mut store = self.store.lock().unwrap();
        if let Some(run) = store.runs.get_mut(run_id) {
            run.dismissed = dismissed;
        }
    }

    /// Test helper: set the `inputs` of `run_id`, as a host does when it starts a run.
    /// Nothing in the store traits writes them.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_run_inputs(&self, run_id: &str, inputs: &HashMap<String, String>) {
        let mut store = self.store.lock().unwrap();
        if let Some(run) = store.runs.get_mut(run_id) {
            run.inputs = inputs.clone();
        }
    }

    /// Test helper: clear the lease owner for `run_id` and keep a `grace_secs` lease, as a
    /// host does when it releases a run for resume. The next `acquire_lease` succeeds
    /// immediately and bumps the generation, even if the previous owner is still alive.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn clear_lease_owner(&self, run_id: &str, grace_secs: i64) {
        let mut store = self.store.lock().unwrap();
        if let Some(run) = store.runs.get_mut(run_id) {
            run.owner_token = None;
            run.lease_until =
                Some((chrono::Utc::now() + chrono::Duration::seconds(grace_secs)).to_rfc3339());
        }
    }

    /// Test helper: forcibly expire the current lease for `run_id`, then immediately
    /// steal it with `new_token`. Used to simulate another engine claiming the lease
    /// while the original engine is still running.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn expire_and_steal_lease(&self, run_id: &str, new_token: &str) {
        self.expire_lease(run_id);
        // Past the injected failures, so a test can steal a run while its renewals fail.
        self.take_lease(run_id, new_token, 3600, Utc::now())
            .unwrap();
    }
}

fn lock_err() -> EngineError {
    EngineError::Persistence("InMemoryWorkflowPersistence: mutex poisoned".into())
}

impl InMemoryWorkflowPersistence {
    fn lock(&self) -> Result<std::sync::MutexGuard<'_, InMemoryStore>, EngineError> {
        self.store.lock().map_err(|_| lock_err())
    }

    fn with_store<F, T>(&self, f: F) -> Result<T, EngineError>
    where
        F: FnOnce(&mut InMemoryStore) -> Result<T, EngineError>,
    {
        let mut store = self.store.lock().map_err(|_| lock_err())?;
        f(&mut store)
    }
}

/// Whether `run` is held by `token` at `generation`.
fn run_holds_fence(run: &WorkflowRun, token: &str, generation: i64) -> bool {
    fence_holds(
        run.owner_token.as_deref(),
        run.generation,
        token,
        generation,
    )
}

/// Whether an engine holds `run`'s lease at `now`: it has an owner whose `lease_until` is
/// not before `now` (or can't be read). The rule `acquire_lease` takes a lease by.
fn lease_held(run: &WorkflowRun, now: DateTime<Utc>) -> bool {
    run.owner_token.is_some()
        && !run.lease_until.as_deref().is_some_and(|until| {
            chrono::DateTime::parse_from_rfc3339(until)
                .map(|exp| exp < now)
                .unwrap_or(false)
        })
}

impl AncestorWaitStore for InMemoryStore {
    fn ancestor(&mut self, run_id: &str) -> Result<Option<AncestorState>, EngineError> {
        Ok(self.runs.get(run_id).map(|r| AncestorState {
            parent: r.parent_workflow_run_id.clone(),
            started_at: r.started_at.clone(),
            status: r.status.clone(),
            waiting_on: r.waiting_on.clone(),
        }))
    }

    fn child_waits(&mut self, run_id: &str) -> Result<Vec<WaitingOn>, EngineError> {
        Ok(self
            .runs
            .values()
            .filter(|c| {
                c.parent_workflow_run_id.as_deref() == Some(run_id)
                    && c.status == WorkflowRunStatus::Waiting
            })
            .filter_map(|c| c.waiting_on.clone())
            .collect())
    }

    fn own_gate_waits(
        &mut self,
        run_id: &str,
        started_at: &str,
    ) -> Result<Vec<WaitingOn>, EngineError> {
        Ok(GateWait::waits_from_rows(
            self.steps
                .values()
                .filter(|s| s.workflow_run_id == run_id && s.status == WorkflowStepStatus::Waiting),
            started_at,
        ))
    }

    fn apply(&mut self, run_id: &str, decision: AncestorWait) -> Result<(), EngineError> {
        let Some(run) = self.runs.get_mut(run_id) else {
            return Ok(());
        };
        match decision {
            AncestorWait::Keep => {}
            AncestorWait::Show(wait) => {
                run.status = WorkflowRunStatus::Waiting;
                run.waiting_on = Some(wait);
            }
            AncestorWait::Clear => {
                run.status = WorkflowRunStatus::Running;
                run.waiting_on = None;
            }
        }
        Ok(())
    }
}

impl InMemoryStore {
    /// Apply a guarded run-status write to an existing run. The caller holds the store
    /// lock and has checked the run exists (and, for a fenced write, the fence).
    fn write_run_status(
        &mut self,
        run_id: &str,
        status: WorkflowRunStatus,
        result_summary: Option<&str>,
        error: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<RunStatusWrite, EngineError> {
        let run = self
            .runs
            .get_mut(run_id)
            .ok_or_else(|| run_not_found(run_id))?;
        if !run.status.can_transition_to(&status) {
            return Ok(RunStatusWrite::Kept {
                status: run.status.clone(),
            });
        }
        let now = now.to_rfc3339();
        let is_terminal = status.is_terminal();
        let settle = status == WorkflowRunStatus::Cancelled;
        run.status = status;
        run.result_summary = result_summary.map(String::from);
        run.error = error.map(String::from);
        run.waiting_on = None;
        if is_terminal {
            run.ended_at = Some(now.clone());
            // An ended run has nothing left to pause.
            run.pause = None;
        }
        self.after_status_write(run_id, &now, settle)?;
        Ok(RunStatusWrite::Applied)
    }

    /// What every applied run-status write does after the run row: close the run's open
    /// `pool` waits at `now`, settle its waiting steps when `settle` (a cancel), and
    /// recompute its ancestors' waits.
    fn after_status_write(
        &mut self,
        run_id: &str,
        now: &str,
        settle: bool,
    ) -> Result<(), EngineError> {
        self.close_pool_waits(run_id, now);
        if settle {
            for step in self
                .steps
                .values_mut()
                .filter(|s| s.workflow_run_id == run_id && s.status == WorkflowStepStatus::Waiting)
            {
                step.status = WorkflowStepStatus::Failed;
                step.step_error = Some(crate::constants::STEP_ERROR_CANCELLED.to_string());
                step.ended_at = Some(now.to_string());
            }
        }
        recompute_ancestor_waits(self, run_id)
    }

    /// [`RunStore::cancel_ended_run`]: cancel a `failed` or `stopped` run no engine holds
    /// at `now`. The caller holds the store lock.
    fn cancel_ended_run(
        &mut self,
        run_id: &str,
        error: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, EngineError> {
        let run = self
            .runs
            .get_mut(run_id)
            .ok_or_else(|| run_not_found(run_id))?;
        let ended = matches!(
            run.status,
            WorkflowRunStatus::Failed | WorkflowRunStatus::Stopped
        );
        if !ended || lease_held(run, now) {
            return Ok(false);
        }
        let now = now.to_rfc3339();
        run.status = WorkflowRunStatus::Cancelled;
        run.error = Some(error.to_string());
        run.waiting_on = None;
        run.ended_at = Some(now.clone());
        self.after_status_write(run_id, &now, true)?;
        Ok(true)
    }

    /// Close every open `pool` wait of `run_id` at `now`.
    fn close_pool_waits(&mut self, run_id: &str, now: &str) {
        for wait in self
            .waits
            .iter_mut()
            .filter(|w| w.run_id == run_id && w.kind == RunWaitKind::Pool && w.ended_at.is_none())
        {
            wait.ended_at = Some(now.to_string());
        }
    }

    /// Open a `pool` wait for `run_id` when `waiting_on` is the run's own pool wait and
    /// the run has no open one.
    fn open_pool_wait(&mut self, run_id: &str, waiting_on: &WaitingOn) {
        let WaitingOn::Resource {
            run_id: waiting_run,
            pool,
            since,
            ..
        } = waiting_on
        else {
            return;
        };
        let open = self
            .waits
            .iter()
            .any(|w| w.run_id == run_id && w.kind == RunWaitKind::Pool && w.ended_at.is_none());
        if waiting_run != run_id || open {
            return;
        }
        self.waits.push(RunWaitRow {
            id: ulid::Ulid::new().to_string(),
            run_id: run_id.to_string(),
            step_id: None,
            kind: RunWaitKind::Pool,
            detail: pool.as_str().to_string(),
            started_at: since.clone(),
            ended_at: None,
        });
    }

    /// Reopen a `failed` or `stopped` run, fenced. With `now`, also write the closed
    /// `stopped` wait from the run's old `ended_at` to `now` and close its open `pool`
    /// waits.
    fn reopen_run(
        &mut self,
        run_id: &str,
        token: &str,
        generation: i64,
        now: Option<DateTime<Utc>>,
    ) -> Result<bool, EngineError> {
        let Some(run) = self.fenced_run(run_id, token, generation)? else {
            return Err(lease_lost());
        };
        if !matches!(
            run.status,
            WorkflowRunStatus::Failed | WorkflowRunStatus::Stopped
        ) {
            return Ok(false);
        }
        let ended = (run.status.to_string(), run.ended_at.take());
        run.status = WorkflowRunStatus::Running;
        run.error = None;
        run.result_summary = None;
        run.waiting_on = None;
        if let Some(now) = now {
            let now = now.to_rfc3339();
            if let (status, Some(ended_at)) = ended {
                self.waits.push(RunWaitRow {
                    id: ulid::Ulid::new().to_string(),
                    run_id: run_id.to_string(),
                    step_id: None,
                    kind: RunWaitKind::Stopped,
                    detail: status,
                    started_at: ended_at,
                    ended_at: Some(now.clone()),
                });
            }
            self.close_pool_waits(run_id, &now);
        }
        recompute_ancestor_waits(self, run_id)?;
        Ok(true)
    }

    /// The run, when `token` and `generation` still hold its lease; `Ok(None)` on a
    /// fence mismatch. A missing run is an error.
    fn fenced_run(
        &mut self,
        run_id: &str,
        token: &str,
        generation: i64,
    ) -> Result<Option<&mut WorkflowRun>, EngineError> {
        let run = self
            .runs
            .get_mut(run_id)
            .ok_or_else(|| run_not_found(run_id))?;
        Ok(run_holds_fence(run, token, generation).then_some(run))
    }

    /// The gate step `step_id` of run `run_id`, when it is still waiting; otherwise why
    /// an answer to it changes nothing.
    fn waiting_gate_step(
        &mut self,
        run_id: &str,
        step_id: &str,
    ) -> std::result::Result<&mut WorkflowRunStep, GateAnswer> {
        let step = self.steps.get_mut(step_id);
        let facts = step.as_deref().map(|step| {
            (
                step.workflow_run_id.as_str(),
                step.gate_type.is_some(),
                &step.status,
            )
        });
        match gate_unanswerable_reason(run_id, facts) {
            Some(answer) => Err(answer),
            None => step.ok_or(GateAnswer::NoGate),
        }
    }
}

impl GateDecisionStore for InMemoryWorkflowPersistence {
    fn get_gate_approval(&self, step_id: &str) -> Result<GateApprovalState, EngineError> {
        let store = self.lock()?;
        let Some(step) = store.steps.get(step_id) else {
            return Ok(GateApprovalState::Pending);
        };
        let selections = step.gate_selections.as_deref().and_then(|s| {
            serde_json::from_str::<Vec<String>>(s)
                .map_err(|e| {
                    tracing::warn!(
                        "get_gate_approval: malformed gate_selections JSON for step '{step_id}': {e}"
                    );
                    e
                })
                .ok()
        });
        Ok(gate_approval_state_from_fields(
            step.gate_approved_at.as_deref(),
            step.status.clone(),
            step.gate_feedback.clone(),
            selections,
        ))
    }

    fn approve_gate(
        &self,
        run_id: &str,
        step_id: &str,
        approved_by: &str,
        feedback: Option<&str>,
        selections: Option<&[String]>,
        now: DateTime<Utc>,
    ) -> Result<GateAnswer, EngineError> {
        let mut store = self.lock()?;
        let now = now.to_rfc3339();
        let step = match store.waiting_gate_step(run_id, step_id) {
            Ok(step) => step,
            Err(answer) => return Ok(answer),
        };
        step.gate_approved_at = Some(now.clone());
        step.gate_approved_by = Some(approved_by.to_string());
        step.gate_feedback = feedback.map(String::from);
        step.gate_selections = selections
            .map(|s| serde_json::to_string(s).expect("Vec<String> serialization is infallible"));
        if let Some(items) = selections.filter(|s| !s.is_empty()) {
            step.context_out = Some(crate::helpers::format_gate_selection_context(items));
        }
        step.status = WorkflowStepStatus::Completed;
        step.ended_at = Some(now);
        wake::raise(self.wake.as_ref());
        Ok(GateAnswer::Recorded)
    }

    fn reject_gate(
        &self,
        run_id: &str,
        step_id: &str,
        rejected_by: &str,
        feedback: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<GateAnswer, EngineError> {
        let mut store = self.lock()?;
        let now = now.to_rfc3339();
        let step = match store.waiting_gate_step(run_id, step_id) {
            Ok(step) => step,
            Err(answer) => return Ok(answer),
        };
        step.gate_approved_by = Some(rejected_by.to_string());
        step.gate_feedback = feedback.map(String::from);
        step.status = WorkflowStepStatus::Failed;
        step.ended_at = Some(now);
        wake::raise(self.wake.as_ref());
        Ok(GateAnswer::Recorded)
    }
}

impl RunStore for InMemoryWorkflowPersistence {
    fn create_run(&self, new_run: NewRun, now: DateTime<Utc>) -> Result<WorkflowRun, EngineError> {
        let id = ulid::Ulid::new().to_string();
        let now = now.to_rfc3339();
        let run = WorkflowRun {
            id: id.clone(),
            workflow_name: new_run.workflow_name,
            parent_run_id: new_run.parent_run_id,
            status: WorkflowRunStatus::Pending,
            dry_run: new_run.dry_run,
            trigger: new_run.trigger,
            started_at: now,
            ended_at: None,
            result_summary: None,
            error: None,
            definition_snapshot: new_run.definition_snapshot,
            inputs: HashMap::new(),
            parent_workflow_run_id: new_run.parent_workflow_run_id,
            iteration: 0,
            waiting_on: None,
            workflow_title: None,
            total_duration_ms: None,
            dismissed: false,
            pause: None,
            extensions: Extensions::default(),
            owner_token: None,
            lease_until: None,
            generation: 0,
        };
        let mut store = self.lock()?;
        store.runs.insert(id, run.clone());
        Ok(run)
    }

    fn get_run(&self, run_id: &str) -> Result<Option<WorkflowRun>, EngineError> {
        if self.fail_get_run.load(Ordering::Relaxed) {
            return Err(EngineError::Persistence(
                "injected get_run failure".to_string(),
            ));
        }
        let store = self.lock()?;
        Ok(store.runs.get(run_id).cloned())
    }

    fn list_active_runs(
        &self,
        statuses: &[WorkflowRunStatus],
    ) -> Result<Vec<WorkflowRun>, EngineError> {
        let store = self.lock()?;
        let mut runs: Vec<WorkflowRun> = store
            .runs
            .values()
            .filter(|r| statuses.contains(&r.status))
            .cloned()
            .collect();
        runs.sort_by(|a, b| b.started_at.cmp(&a.started_at));
        Ok(runs)
    }

    fn list_runs(
        &self,
        filter: &RunFilter,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<RunSummary>, EngineError> {
        let after = check_list_args(after, limit)?;
        let created_floor = filter.created_since_floor();
        let store = self.lock()?;
        let mut runs: Vec<&WorkflowRun> = store
            .runs
            .values()
            .filter(|r| {
                created_floor
                    .as_deref()
                    .is_none_or(|floor| r.id.as_str() >= floor)
            })
            .filter(|r| after.as_deref().is_none_or(|after| r.id.as_str() < after))
            .filter(|r| filter.include_dismissed || !r.dismissed)
            .filter(|r| filter.statuses.is_empty() || filter.statuses.contains(&r.status))
            .filter(|r| {
                filter
                    .workflow_name
                    .as_deref()
                    .is_none_or(|name| r.workflow_name == name)
            })
            .filter(|r| {
                filter
                    .input
                    .as_ref()
                    .is_none_or(|(name, value)| r.inputs.get(name) == Some(value))
            })
            .filter(|r| match &filter.parent {
                RunParent::Any => true,
                RunParent::RootsOnly => r.parent_workflow_run_id.is_none(),
                RunParent::ChildrenOf(parent) => {
                    r.parent_workflow_run_id.as_deref() == Some(parent.as_str())
                }
            })
            .collect();
        runs.sort_by(|a, b| b.id.cmp(&a.id));
        runs.truncate(limit);
        // Each run's own usage totals, from one pass over the rows of the page's runs. A
        // run with no rows gets no entry, so its totals stay `None`.
        let page: std::collections::HashSet<&str> = runs.iter().map(|r| r.id.as_str()).collect();
        let mut totals: HashMap<&str, UsageTotals> = HashMap::new();
        for row in store
            .usage
            .iter()
            .filter(|row| page.contains(row.run_id.as_str()))
        {
            totals
                .entry(row.run_id.as_str())
                .or_default()
                .add(&row.usage);
        }
        Ok(runs
            .into_iter()
            .map(|r| {
                let mut summary = RunSummary::from(r);
                summary.set_usage(totals.remove(r.id.as_str()));
                summary
            })
            .collect())
    }

    fn child_runs(&self, parent_ids: &[String]) -> Result<Vec<RunSummary>, EngineError> {
        let parents: std::collections::HashSet<&str> =
            parent_ids.iter().map(String::as_str).collect();
        let store = self.lock()?;
        let mut runs: Vec<&WorkflowRun> = store
            .runs
            .values()
            .filter(|r| {
                r.parent_workflow_run_id
                    .as_deref()
                    .is_some_and(|parent| parents.contains(parent))
            })
            .collect();
        runs.sort_by(|a, b| b.id.cmp(&a.id));
        Ok(runs.into_iter().map(RunSummary::from).collect())
    }

    fn get_runs(&self, run_ids: &[String]) -> Result<Vec<RunSummary>, EngineError> {
        let wanted: std::collections::HashSet<&str> = run_ids.iter().map(String::as_str).collect();
        let store = self.lock()?;
        let mut runs: Vec<&WorkflowRun> = store
            .runs
            .values()
            .filter(|r| wanted.contains(r.id.as_str()))
            .collect();
        runs.sort_by(|a, b| b.id.cmp(&a.id));
        Ok(runs.into_iter().map(RunSummary::from).collect())
    }

    fn update_run_status(
        &self,
        run_id: &str,
        status: WorkflowRunStatus,
        result_summary: Option<&str>,
        error: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<RunStatusWrite, EngineError> {
        refuse_waiting_status(&status)?;
        let terminal = status.is_terminal();
        let mut store = self.lock()?;
        let write = store.write_run_status(run_id, status, result_summary, error, now)?;
        self.raise_on_end(&write, terminal);
        Ok(write)
    }

    fn update_run_status_fenced(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
        status: WorkflowRunStatus,
        result_summary: Option<&str>,
        error: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<RunStatusWrite, EngineError> {
        refuse_waiting_status(&status)?;
        let mut store = self.lock()?;
        if store.fenced_run(run_id, token, generation)?.is_none() {
            return Err(lease_lost());
        }
        let terminal = status.is_terminal();
        let write = store.write_run_status(run_id, status, result_summary, error, now)?;
        self.raise_on_end(&write, terminal);
        Ok(write)
    }

    fn reopen_ended_run(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
    ) -> Result<bool, EngineError> {
        self.lock()?.reopen_run(run_id, token, generation, None)
    }

    fn cancel_ended_run(
        &self,
        run_id: &str,
        error: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, EngineError> {
        let cancelled = self.lock()?.cancel_ended_run(run_id, error, now)?;
        if cancelled {
            // The run ended: its item can move on.
            wake::raise(self.wake.as_ref());
        }
        Ok(cancelled)
    }

    fn set_run_waiting(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
        waiting_on: &WaitingOn,
    ) -> Result<bool, EngineError> {
        let mut store = self.lock()?;
        match store.runs.get_mut(run_id) {
            Some(run)
                if run_holds_fence(run, token, generation)
                    && matches!(
                        run.status,
                        WorkflowRunStatus::Pending
                            | WorkflowRunStatus::Running
                            | WorkflowRunStatus::Waiting
                    ) =>
            {
                run.status = WorkflowRunStatus::Waiting;
                run.waiting_on = Some(waiting_on.clone());
                store.open_pool_wait(run_id, waiting_on);
                recompute_ancestor_waits(&mut *store, run_id)?;
                wake::raise(self.wake.as_ref());
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn clear_run_waiting(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
    ) -> Result<bool, EngineError> {
        let mut store = self.lock()?;
        match store.runs.get_mut(run_id) {
            Some(run)
                if run_holds_fence(run, token, generation)
                    && run.status == WorkflowRunStatus::Waiting =>
            {
                run.status = WorkflowRunStatus::Running;
                run.waiting_on = None;
                recompute_ancestor_waits(&mut *store, run_id)?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn request_pause(
        &self,
        run_id: &str,
        request: &PauseRequest,
    ) -> Result<PauseWrite, EngineError> {
        let mut store = self.lock()?;
        let run = store
            .runs
            .get_mut(run_id)
            .ok_or_else(|| run_not_found(run_id))?;
        if !run.status.accepts_pause_request() {
            return Ok(PauseWrite::Kept {
                status: run.status.clone(),
            });
        }
        if let Some(pause) = &run.pause {
            return Ok(PauseWrite::AlreadyRequested(pause.clone()));
        }
        run.pause = Some(request.clone());
        wake::raise(self.wake.as_ref());
        Ok(PauseWrite::Requested)
    }

    fn clear_pause_request(&self, run_id: &str) -> Result<Option<PauseRequest>, EngineError> {
        let mut store = self.lock()?;
        let run = store
            .runs
            .get_mut(run_id)
            .ok_or_else(|| run_not_found(run_id))?;
        let pause = run.pause.take();
        if pause.is_some() {
            wake::raise(self.wake.as_ref());
        }
        Ok(pause)
    }

    fn pause_request(&self, run_id: &str) -> Result<Option<PauseRequest>, EngineError> {
        let store = self.lock()?;
        let Some(run) = store.runs.get(run_id) else {
            return Ok(None);
        };
        let mut pause = run.pause.clone();
        walk_ancestors(run_id, run.parent_workflow_run_id.clone(), |id| {
            let Some(ancestor) = store.runs.get(id) else {
                return Ok::<_, EngineError>(ControlFlow::Break(()));
            };
            pause = ancestor.pause.clone();
            Ok(ControlFlow::Continue(
                ancestor.parent_workflow_run_id.clone(),
            ))
        })?;
        Ok(pause)
    }

    fn records_waits(&self) -> bool {
        true
    }

    fn open_run_wait(&self, wait: NewRunWait) -> Result<Option<String>, EngineError> {
        let mut store = self.lock()?;
        if !store.runs.contains_key(&wait.run_id) {
            return Err(run_not_found(&wait.run_id));
        }
        let id = ulid::Ulid::new().to_string();
        store.waits.push(RunWaitRow {
            id: id.clone(),
            run_id: wait.run_id,
            step_id: wait.step_id,
            kind: wait.kind,
            detail: wait.detail,
            started_at: wait.started_at.to_rfc3339(),
            ended_at: None,
        });
        Ok(Some(id))
    }

    fn close_run_wait(&self, wait_id: &str, now: DateTime<Utc>) -> Result<bool, EngineError> {
        let mut store = self.lock()?;
        match store
            .waits
            .iter_mut()
            .find(|w| w.id == wait_id && w.ended_at.is_none())
        {
            Some(wait) => {
                wait.ended_at = Some(now.to_rfc3339());
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn run_waits(&self, run_ids: &[String]) -> Result<Vec<RunWaitRow>, EngineError> {
        let store = self.lock()?;
        let ids: std::collections::HashSet<&str> = run_ids.iter().map(String::as_str).collect();
        let mut rows: Vec<RunWaitRow> = store
            .waits
            .iter()
            .filter(|w| ids.contains(w.run_id.as_str()))
            .cloned()
            .collect();
        rows.sort_by(|a, b| {
            a.started_at
                .cmp(&b.started_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        Ok(rows)
    }

    fn reopen_ended_run_at(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
        now: DateTime<Utc>,
    ) -> Result<bool, EngineError> {
        self.lock()?
            .reopen_run(run_id, token, generation, Some(now))
    }
}

impl StepStore for InMemoryWorkflowPersistence {
    fn insert_step(&self, new_step: NewStep, now: DateTime<Utc>) -> Result<String, EngineError> {
        let id = ulid::Ulid::new().to_string();
        let now = now.to_rfc3339();
        let (status, started_at, retry_count) = if let Some(rc) = new_step.retry_count {
            (WorkflowStepStatus::Running, Some(now), rc)
        } else {
            (WorkflowStepStatus::Pending, None, 0)
        };
        let gate_cols = new_step.gate_columns();
        let (script_file, script_layer) = new_step
            .script
            .map_or((None, None), |s| (Some(s.file), Some(s.layer)));
        let expected_generation = new_step.generation;
        let step = WorkflowRunStep {
            id: id.clone(),
            workflow_run_id: new_step.workflow_run_id,
            step_name: new_step.step_name,
            role: new_step.role,
            can_commit: new_step.can_commit,
            condition_expr: None,
            status,
            child_run_id: None,
            position: new_step.position,
            started_at,
            ended_at: None,
            result_text: None,
            condition_met: None,
            iteration: new_step.iteration,
            parallel_group_id: None,
            context_out: None,
            markers_out: None,
            retry_count,
            gate_type: gate_cols.gate_type,
            gate_prompt: gate_cols.gate_prompt,
            gate_timeout: gate_cols.gate_timeout,
            gate_approved_by: None,
            gate_approved_at: None,
            gate_feedback: None,
            gate_options: gate_cols.gate_options,
            gate_selections: None,
            fan_out_total: None,
            fan_out_completed: 0,
            fan_out_failed: 0,
            fan_out_skipped: 0,
            structured_output: None,
            output_file: None,
            step_error: None,
            progress: None,
            last_output_at: None,
            script_file,
            script_layer,
            failure_cause: None,
        };
        // Check the generation and insert under one lock so a takeover cannot slip between.
        let mut store = self.lock()?;
        let run_generation = store
            .runs
            .get(&step.workflow_run_id)
            .ok_or_else(|| {
                EngineError::Persistence(format!("workflow run {} not found", step.workflow_run_id))
            })?
            .generation;
        if run_generation != expected_generation {
            return Err(lease_lost());
        }
        store.steps.insert(id.clone(), step);
        Ok(id)
    }

    fn update_step(
        &self,
        step_id: &str,
        update: StepUpdate,
        now: DateTime<Utc>,
    ) -> Result<(), EngineError> {
        let mut store = self.lock()?;

        // Check generation before touching the step.
        let run_id = store
            .steps
            .get(step_id)
            .ok_or_else(|| EngineError::Persistence(format!("step {step_id} not found")))?
            .workflow_run_id
            .clone();
        let run_generation = store.runs.get(&run_id).map(|r| r.generation).unwrap_or(0);
        if run_generation != update.generation {
            return Err(lease_lost());
        }

        let step = store
            .steps
            .get_mut(step_id)
            .expect("step existence verified above when reading workflow_run_id");
        let now = now.to_rfc3339();
        let is_starting = update.status == WorkflowStepStatus::Running
            || update.status == WorkflowStepStatus::Waiting;
        let is_terminal = update.status.is_terminal();
        step.status = update.status;
        // Keep an earlier link when the update has none, like SQLite's COALESCE.
        if update.child_run_id.is_some() {
            step.child_run_id = update.child_run_id;
        }
        if is_starting {
            step.started_at = Some(now);
            // A resumed step starts without the progress of its earlier attempt.
            step.progress = None;
            step.last_output_at = None;
            // ...and without the cause of its earlier failure, like SQLite.
            step.failure_cause = None;
        } else if is_terminal {
            step.ended_at = Some(now);
            step.result_text = update.result_text;
            step.context_out = update.context_out;
            step.markers_out = update.markers_out;
            if let Some(rc) = update.retry_count {
                step.retry_count = rc;
            }
            step.structured_output = update.structured_output;
            step.step_error = update.step_error;
            step.failure_cause = update.failure_cause;
            // Keep an earlier value when the update has none, like SQLite's COALESCE.
            if update.output_file.is_some() {
                step.output_file = update.output_file;
            }
        }
        Ok(())
    }

    fn get_steps(&self, run_id: &str) -> Result<Vec<WorkflowRunStep>, EngineError> {
        if self.fail_get_steps.load(Ordering::Relaxed) {
            return Err(EngineError::Workflow("injected get_steps failure".into()));
        }
        let store = self.lock()?;
        let mut steps: Vec<WorkflowRunStep> = store
            .steps
            .values()
            .filter(|s| s.workflow_run_id == run_id)
            .cloned()
            .collect();
        steps.sort_by_key(|s| s.position);
        Ok(steps)
    }

    fn get_steps_many(
        &self,
        run_ids: &[String],
    ) -> Result<HashMap<String, Vec<WorkflowRunStep>>, EngineError> {
        if self.fail_get_steps.load(Ordering::Relaxed) {
            return Err(EngineError::Workflow("injected get_steps failure".into()));
        }
        let store = self.lock()?;
        let mut out: HashMap<String, Vec<WorkflowRunStep>> =
            run_ids.iter().map(|id| (id.clone(), Vec::new())).collect();
        for step in store.steps.values() {
            if let Some(rows) = out.get_mut(&step.workflow_run_id) {
                rows.push(step.clone());
            }
        }
        for rows in out.values_mut() {
            rows.sort_by_key(|s| s.position);
        }
        Ok(out)
    }

    fn set_step_progress(
        &self,
        step_id: &str,
        update: StepProgressUpdate,
    ) -> Result<(), EngineError> {
        let mut store = self.lock()?;
        let run_id = store
            .steps
            .get(step_id)
            .ok_or_else(|| EngineError::Persistence(format!("step {step_id} not found")))?
            .workflow_run_id
            .clone();
        let run_generation = store.runs.get(&run_id).map(|r| r.generation).unwrap_or(0);
        if run_generation != update.generation {
            return Err(lease_lost());
        }
        let Some(step) = store.steps.get_mut(step_id) else {
            return Err(EngineError::Persistence(format!(
                "step {step_id} not found"
            )));
        };
        if step.status != WorkflowStepStatus::Running {
            return Ok(());
        }
        step.output_file = update.output_file;
        step.progress = update.progress;
        step.last_output_at = update.last_output_at.map(|t| t.to_rfc3339());
        Ok(())
    }

    fn record_step_usage(
        &self,
        run_id: &str,
        step_id: &str,
        attempt: u32,
        usage: &StepUsage,
        now: DateTime<Utc>,
    ) -> Result<(), EngineError> {
        let mut store = self.lock()?;
        if !store.runs.contains_key(run_id) {
            return Err(run_not_found(run_id));
        }
        store.usage.push(StepUsageRow {
            id: ulid::Ulid::new().to_string(),
            run_id: run_id.to_string(),
            step_id: step_id.to_string(),
            attempt,
            usage: usage.clone(),
            recorded_at: now.to_rfc3339(),
        });
        Ok(())
    }

    fn step_usage(&self, run_id: &str) -> Result<Vec<StepUsageRow>, EngineError> {
        let store = self.lock()?;
        let mut rows: Vec<StepUsageRow> = store
            .usage
            .iter()
            .filter(|row| row.run_id == run_id)
            .cloned()
            .collect();
        rows.sort_by(|a, b| {
            a.recorded_at
                .cmp(&b.recorded_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        Ok(rows)
    }

    fn run_usage(
        &self,
        run_id: &str,
        include_children: bool,
    ) -> Result<Option<UsageTotals>, EngineError> {
        let store = self.lock()?;
        let ids: std::collections::HashSet<String> = if include_children {
            walk_descendants(run_id, |level| {
                Ok(store
                    .runs
                    .values()
                    .filter(|r| {
                        r.parent_workflow_run_id
                            .as_ref()
                            .is_some_and(|parent| level.contains(parent))
                    })
                    .map(|r| r.id.clone())
                    .collect())
            })?
            .into_iter()
            .collect()
        } else {
            std::collections::HashSet::from([run_id.to_string()])
        };
        Ok(UsageTotals::from_rows(
            store
                .usage
                .iter()
                .filter(|row| ids.contains(&row.run_id))
                .map(|row| &row.usage),
        ))
    }
}

impl FanOutStore for InMemoryWorkflowPersistence {
    fn insert_fan_out_item(
        &self,
        step_run_id: &str,
        item_type: &str,
        item_id: &str,
        item_ref: &str,
        context: &std::collections::HashMap<String, String>,
    ) -> Result<String, EngineError> {
        let mut store = self.lock()?;
        let dedup_key = (item_type.to_string(), item_id.to_string());
        // Idempotent: O(1) lookup via nested index.
        if let Some(existing_id) = store
            .fan_out_index
            .get(step_run_id)
            .and_then(|m| m.get(&dedup_key))
        {
            return Ok(existing_id.clone());
        }
        let id = ulid::Ulid::new().to_string();
        store
            .fan_out_index
            .entry(step_run_id.to_string())
            .or_default()
            .insert(dedup_key, id.clone());
        store.fan_out_order.push(id.clone());
        store.fan_out_items.insert(
            id.clone(),
            FanOutItemRow {
                id: id.clone(),
                step_run_id: step_run_id.to_string(),
                item_type: item_type.to_string(),
                item_id: item_id.to_string(),
                item_ref: item_ref.to_string(),
                child_run_id: None,
                status: "pending".to_string(),
                dispatched_at: None,
                completed_at: None,
                context: context.clone(),
            },
        );
        Ok(id)
    }

    fn update_fan_out_item(
        &self,
        item_id: &str,
        update: FanOutItemUpdate,
        now: DateTime<Utc>,
    ) -> Result<(), EngineError> {
        let mut store = self.lock()?;
        let item = store
            .fan_out_items
            .get_mut(item_id)
            .ok_or_else(|| EngineError::Persistence(format!("fan-out item {item_id} not found")))?;
        let now = now.to_rfc3339();
        match update {
            FanOutItemUpdate::Running { child_run_id } => {
                item.status = "running".to_string();
                item.child_run_id = Some(child_run_id);
                item.dispatched_at = Some(now);
            }
            FanOutItemUpdate::Terminal { status } => {
                item.status = status.as_str().to_string();
                item.completed_at = Some(now);
            }
        }
        Ok(())
    }

    fn batch_update_fan_out_items(
        &self,
        updates: &[(String, FanOutItemUpdate)],
        now: DateTime<Utc>,
    ) -> Result<(), EngineError> {
        if updates.is_empty() {
            return Ok(());
        }
        let mut store = self.lock()?;
        let now = now.to_rfc3339();
        for (item_id, update) in updates {
            let item = store.fan_out_items.get_mut(item_id).ok_or_else(|| {
                EngineError::Persistence(format!("fan-out item {item_id} not found"))
            })?;
            match update {
                FanOutItemUpdate::Running { child_run_id } => {
                    item.status = "running".to_string();
                    item.child_run_id = Some(child_run_id.clone());
                    item.dispatched_at = Some(now.clone());
                }
                FanOutItemUpdate::Terminal { status } => {
                    item.status = status.as_str().to_string();
                    item.completed_at = Some(now.clone());
                }
            }
        }
        Ok(())
    }

    fn get_fan_out_items(
        &self,
        step_run_id: &str,
        status_filter: Option<FanOutItemStatus>,
    ) -> Result<Vec<FanOutItemRow>, EngineError> {
        if self.fail_get_fan_out_items.load(Ordering::Relaxed) {
            return Err(EngineError::Persistence(
                "injected get_fan_out_items failure".into(),
            ));
        }
        let store = self.lock()?;
        // Iterate in insertion order (mirrors SQLite rowid order) so callers get a
        // stable, deterministic sequence regardless of ULID timestamp collisions.
        let items: Vec<FanOutItemRow> = store
            .fan_out_order
            .iter()
            .filter_map(|id| store.fan_out_items.get(id))
            .filter(|i| {
                i.step_run_id == step_run_id
                    && status_filter
                        .as_ref()
                        .is_none_or(|s| i.status == s.as_str())
            })
            .cloned()
            .collect();
        Ok(items)
    }
}

impl InMemoryWorkflowPersistence {
    /// `acquire_lease` without the injected failures.
    fn take_lease(
        &self,
        run_id: &str,
        token: &str,
        ttl_seconds: i64,
        now: DateTime<Utc>,
    ) -> Result<Option<i64>, EngineError> {
        let lease_until = lease_expiry(run_id, ttl_seconds, now)?.to_rfc3339();
        let mut store = self.store.lock().map_err(|_| lock_err())?;

        // If the run doesn't exist, return None (no rows updated) — consistent with the SQLite
        // implementation which returns None when the UPDATE matches 0 rows.
        let Some(run) = store.runs.get_mut(run_id) else {
            return Ok(None);
        };

        let can_claim = run.owner_token.as_deref() == Some(token) || !lease_held(run, now);

        if !can_claim {
            return Ok(None);
        }

        // Only increment generation when ownership actually changes.
        if run.owner_token.as_deref() != Some(token) {
            run.generation += 1;
        }
        run.owner_token = Some(token.to_string());
        run.lease_until = Some(lease_until);
        Ok(Some(run.generation))
    }
}

impl LeaseStore for InMemoryWorkflowPersistence {
    fn acquire_lease(
        &self,
        run_id: &str,
        token: &str,
        ttl_seconds: i64,
        now: DateTime<Utc>,
    ) -> Result<Option<i64>, EngineError> {
        let fail_next = self
            .fail_next_acquire_leases
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok();
        if fail_next || self.fail_acquire_lease.load(Ordering::Relaxed) {
            self.failed_acquire_leases.fetch_add(1, Ordering::SeqCst);
            return Err(EngineError::Persistence(
                "simulated acquire_lease failure".to_string(),
            ));
        }
        self.take_lease(run_id, token, ttl_seconds, now)
    }

    fn release_lease(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
    ) -> Result<bool, EngineError> {
        let mut store = self.lock()?;
        let Some(run) = store.runs.get_mut(run_id) else {
            return Ok(false);
        };
        if !run_holds_fence(run, token, generation) {
            return Ok(false);
        }
        run.owner_token = None;
        run.lease_until = None;
        Ok(true)
    }

    fn is_run_cancelled(&self, run_id: &str) -> Result<bool, EngineError> {
        let store = self.lock()?;
        Ok(store
            .runs
            .get(run_id)
            .map(|r| {
                matches!(
                    r.status,
                    WorkflowRunStatus::Cancelling | WorkflowRunStatus::Cancelled
                )
            })
            .unwrap_or(false))
    }
}

/// The in-memory store has no persisted schema: it always holds the version this build
/// expects, and [`migrate`](SchemaStore::migrate) has nothing to do.
impl SchemaStore for InMemoryWorkflowPersistence {
    fn schema_version(&self) -> Result<SchemaVersions, EngineError> {
        Ok(SchemaVersions {
            expected: FLOW_SCHEMA_VERSION,
            stored: Some(FLOW_SCHEMA_VERSION),
        })
    }

    fn migrate(&self) -> Result<(), EngineError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::status::{WorkflowRunStatus, WorkflowStepStatus};
    use crate::test_helpers::run_status_contract::waiting_gate;
    use crate::traits::gate_approval_store::{GateAnswer, GateApprovalState};
    use crate::traits::persistence::{
        FanOutItemStatus, FanOutItemUpdate, NewRun, NewStep, StepUpdate,
    };

    fn make_new_run(name: &str) -> NewRun {
        NewRun {
            workflow_name: name.to_string(),
            parent_run_id: "parent-run".to_string(),
            dry_run: false,
            trigger: "test".to_string(),
            definition_snapshot: None,
            parent_workflow_run_id: None,
        }
    }

    fn make_new_step(run_id: &str, name: &str) -> NewStep {
        NewStep {
            generation: 0,
            workflow_run_id: run_id.to_string(),
            step_name: name.to_string(),
            role: "actor".to_string(),
            can_commit: false,
            position: 0,
            iteration: 0,
            retry_count: None,
            gate: None,
            script: None,
        }
    }

    #[test]
    fn test_create_and_get_run() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("my-workflow"), chrono::Utc::now())
            .unwrap();
        assert_eq!(run.workflow_name, "my-workflow");
        assert_eq!(run.status, WorkflowRunStatus::Pending);

        let got = p.get_run(&run.id).unwrap();
        assert!(got.is_some());
        assert_eq!(got.unwrap().id, run.id);
    }

    #[test]
    fn test_get_run_not_found_returns_none() {
        let p = InMemoryWorkflowPersistence::new();
        let got = p.get_run("nonexistent").unwrap();
        assert!(got.is_none());
    }

    #[test]
    fn test_list_active_runs_by_status() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        assert_eq!(
            p.update_run_status(
                &run.id,
                WorkflowRunStatus::Running,
                None,
                None,
                chrono::Utc::now()
            )
            .unwrap(),
            RunStatusWrite::Applied
        );

        let running = p.list_active_runs(&[WorkflowRunStatus::Running]).unwrap();
        assert_eq!(running.len(), 1);

        let pending = p.list_active_runs(&[WorkflowRunStatus::Pending]).unwrap();
        assert_eq!(pending.len(), 0);
    }

    #[test]
    fn test_update_run_status_waiting_rejected() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let err = p
            .update_run_status(
                &run.id,
                WorkflowRunStatus::Waiting,
                None,
                None,
                chrono::Utc::now(),
            )
            .unwrap_err();
        assert!(matches!(err, EngineError::Persistence(_)));
    }

    #[test]
    fn test_insert_pending_step() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let step_id = p
            .insert_step(make_new_step(&run.id, "step1"), chrono::Utc::now())
            .unwrap();
        assert!(!step_id.is_empty());

        let steps = p.get_steps(&run.id).unwrap();
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].step_name, "step1");
        assert_eq!(steps[0].status, WorkflowStepStatus::Pending);
        assert!(steps[0].started_at.is_none());
    }

    #[test]
    fn test_insert_running_step() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let step_id = p
            .insert_step(
                NewStep {
                    generation: 0,
                    workflow_run_id: run.id.clone(),
                    step_name: "step1".to_string(),
                    role: "actor".to_string(),
                    can_commit: false,
                    position: 0,
                    iteration: 0,
                    retry_count: Some(0),
                    gate: None,
                    script: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();

        let steps = p.get_steps(&run.id).unwrap();
        assert_eq!(steps[0].id, step_id);
        assert_eq!(steps[0].status, WorkflowStepStatus::Running);
        assert!(steps[0].started_at.is_some());
    }

    #[test]
    fn test_insert_gate_step_persists_metadata() {
        use crate::traits::persistence::{GateOption, GateStepInfo};
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let mut ns = make_new_step(&run.id, "g");
        ns.gate = Some(GateStepInfo {
            gate_type: "human".into(),
            prompt: Some("ok?".into()),
            timeout_secs: Some(30),
            options: vec![GateOption {
                value: "a".into(),
                label: "Alpha".into(),
            }],
        });
        p.insert_step(ns, chrono::Utc::now()).unwrap();
        let steps = p.get_steps(&run.id).unwrap();
        assert_eq!(steps[0].gate_type.as_deref(), Some("human"));
        assert_eq!(steps[0].gate_prompt.as_deref(), Some("ok?"));
        assert_eq!(steps[0].gate_timeout.as_deref(), Some("30s"));
        assert_eq!(
            steps[0].gate_options.as_deref(),
            Some(r#"[{"label":"Alpha","value":"a"}]"#)
        );
    }

    #[test]
    fn test_insert_gate_step_with_no_limit_has_no_gate_timeout() {
        use crate::traits::persistence::GateStepInfo;
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let mut ns = make_new_step(&run.id, "g");
        ns.gate = Some(GateStepInfo {
            gate_type: "human_approval".into(),
            prompt: None,
            timeout_secs: None,
            options: vec![],
        });
        p.insert_step(ns, chrono::Utc::now()).unwrap();
        let steps = p.get_steps(&run.id).unwrap();
        assert_eq!(steps[0].gate_type.as_deref(), Some("human_approval"));
        assert_eq!(steps[0].gate_timeout, None);
    }

    #[test]
    fn test_update_step_to_completed() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let step_id = p
            .insert_step(make_new_step(&run.id, "s"), chrono::Utc::now())
            .unwrap();

        p.update_step(
            &step_id,
            StepUpdate {
                generation: 0,
                status: WorkflowStepStatus::Completed,
                child_run_id: None,
                result_text: Some("done".to_string()),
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

        let steps = p.get_steps(&run.id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Completed);
        assert_eq!(steps[0].result_text.as_deref(), Some("done"));
        assert!(steps[0].ended_at.is_some());
    }

    #[test]
    fn terminal_update_records_output_file_and_none_keeps_it() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let step_id = p
            .insert_step(make_new_step(&run.id, "s"), chrono::Utc::now())
            .unwrap();
        p.update_step(
            &step_id,
            StepUpdate::completed(0, None, None, None, None, 0, None)
                .with_output_file(Some("/tmp/log".to_string())),
            chrono::Utc::now(),
        )
        .unwrap();
        let steps = p.get_steps(&run.id).unwrap();
        assert_eq!(steps[0].output_file.as_deref(), Some("/tmp/log"));

        // A later update without a path keeps the stored one, like COALESCE.
        p.update_step(
            &step_id,
            StepUpdate::completed(0, None, None, None, None, 0, None),
            chrono::Utc::now(),
        )
        .unwrap();
        let steps = p.get_steps(&run.id).unwrap();
        assert_eq!(steps[0].output_file.as_deref(), Some("/tmp/log"));
    }

    #[test]
    fn insert_step_returns_lease_lost_on_stale_generation() {
        use crate::cancellation_reason::CancellationReason;
        use crate::engine_error::EngineError;

        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        // Acquire lease -> generation becomes 1.
        p.acquire_lease(&run.id, "tok", 60, chrono::Utc::now())
            .unwrap();

        let result = p.insert_step(make_new_step(&run.id, "s"), chrono::Utc::now());
        assert!(
            matches!(
                result,
                Err(EngineError::Cancelled(CancellationReason::LeaseLost))
            ),
            "stale generation should return LeaseLost; got {result:?}"
        );
        assert!(p.get_steps(&run.id).unwrap().is_empty());

        p.insert_step(
            NewStep {
                generation: 1,
                ..make_new_step(&run.id, "s")
            },
            chrono::Utc::now(),
        )
        .unwrap();
        assert_eq!(p.get_steps(&run.id).unwrap().len(), 1);
    }

    #[test]
    fn insert_step_refused_after_lease_takeover() {
        use crate::cancellation_reason::CancellationReason;
        use crate::engine_error::EngineError;

        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let gen_a = p
            .acquire_lease(&run.id, "a", -1, chrono::Utc::now())
            .unwrap()
            .unwrap();
        // A's lease has expired; B takes over and the generation moves on.
        let gen_b = p
            .acquire_lease(&run.id, "b", 60, chrono::Utc::now())
            .unwrap()
            .unwrap();
        assert_ne!(gen_a, gen_b);

        let result = p.insert_step(
            NewStep {
                generation: gen_a,
                ..make_new_step(&run.id, "s")
            },
            chrono::Utc::now(),
        );
        assert!(matches!(
            result,
            Err(EngineError::Cancelled(CancellationReason::LeaseLost))
        ));
        assert!(p.get_steps(&run.id).unwrap().is_empty());
    }

    #[test]
    fn insert_step_unknown_run_is_a_persistence_error() {
        use crate::engine_error::EngineError;

        let p = InMemoryWorkflowPersistence::new();
        let result = p.insert_step(make_new_step("missing", "s"), chrono::Utc::now());
        assert!(
            matches!(result, Err(EngineError::Persistence(_))),
            "{result:?}"
        );
    }

    #[test]
    fn update_step_returns_lease_lost_on_stale_generation() {
        use crate::cancellation_reason::CancellationReason;
        use crate::engine_error::EngineError;

        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        // Acquire lease → generation becomes 1.
        p.acquire_lease(&run.id, "tok", 60, chrono::Utc::now())
            .unwrap();
        let step_id = p
            .insert_step(
                NewStep {
                    generation: 1,
                    ..make_new_step(&run.id, "s")
                },
                chrono::Utc::now(),
            )
            .unwrap();

        // Supply stale generation=0; DB has generation=1.
        let result = p.update_step(
            &step_id,
            StepUpdate {
                generation: 0,
                status: WorkflowStepStatus::Completed,
                child_run_id: None,
                result_text: None,
                context_out: None,
                markers_out: None,
                retry_count: None,
                structured_output: None,
                step_error: None,
                output_file: None,
                failure_cause: None,
            },
            chrono::Utc::now(),
        );
        assert!(
            matches!(
                result,
                Err(EngineError::Cancelled(CancellationReason::LeaseLost))
            ),
            "stale generation should return LeaseLost; got {result:?}"
        );

        // Correct generation passes.
        p.update_step(
            &step_id,
            StepUpdate {
                generation: 1,
                status: WorkflowStepStatus::Completed,
                child_run_id: None,
                result_text: None,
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

    #[test]
    fn test_fan_out_item_lifecycle() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let step_id = p
            .insert_step(make_new_step(&run.id, "foreach"), chrono::Utc::now())
            .unwrap();

        let item_id = p
            .insert_fan_out_item(&step_id, "ticket", "t-1", "ref-1", &Default::default())
            .unwrap();
        assert!(!item_id.is_empty());

        let all = p.get_fan_out_items(&step_id, None).unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].status, "pending");

        p.update_fan_out_item(
            &item_id,
            FanOutItemUpdate::Running {
                child_run_id: "child-run-1".to_string(),
            },
            chrono::Utc::now(),
        )
        .unwrap();
        let running = p
            .get_fan_out_items(&step_id, Some(FanOutItemStatus::Running))
            .unwrap();
        assert_eq!(running.len(), 1);
        assert_eq!(running[0].child_run_id.as_deref(), Some("child-run-1"));

        p.update_fan_out_item(
            &item_id,
            FanOutItemUpdate::Terminal {
                status: FanOutItemStatus::Completed,
            },
            chrono::Utc::now(),
        )
        .unwrap();
        let completed = p
            .get_fan_out_items(&step_id, Some(FanOutItemStatus::Completed))
            .unwrap();
        assert_eq!(completed.len(), 1);
        assert!(completed[0].completed_at.is_some());
    }

    #[test]
    fn test_fan_out_item_idempotent_insert() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let step_id = p
            .insert_step(make_new_step(&run.id, "s"), chrono::Utc::now())
            .unwrap();

        p.insert_fan_out_item(&step_id, "ticket", "t-1", "ref-1", &Default::default())
            .unwrap();
        p.insert_fan_out_item(&step_id, "ticket", "t-1", "ref-1", &Default::default())
            .unwrap();

        let items = p.get_fan_out_items(&step_id, None).unwrap();
        assert_eq!(items.len(), 1, "duplicate insert should be ignored");
    }

    #[test]
    fn test_fan_out_item_idempotent_respects_item_type() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let step_id = p
            .insert_step(make_new_step(&run.id, "s"), chrono::Utc::now())
            .unwrap();

        // same step_run_id + item_id, different item_type → two distinct items
        p.insert_fan_out_item(&step_id, "ticket", "t-1", "ref-1", &Default::default())
            .unwrap();
        p.insert_fan_out_item(&step_id, "worktree", "t-1", "ref-2", &Default::default())
            .unwrap();

        let items = p.get_fan_out_items(&step_id, None).unwrap();
        assert_eq!(
            items.len(),
            2,
            "different item_type should create distinct items"
        );

        // idempotency: re-inserting both should not change count
        p.insert_fan_out_item(&step_id, "ticket", "t-1", "ref-1", &Default::default())
            .unwrap();
        p.insert_fan_out_item(&step_id, "worktree", "t-1", "ref-2", &Default::default())
            .unwrap();

        let items = p.get_fan_out_items(&step_id, None).unwrap();
        assert_eq!(items.len(), 2, "re-inserts should be idempotent");
    }

    #[test]
    fn with_wake_raises_on_end_suspend_and_answers() {
        use runkon_pool::WakeSignal;
        let counter = Arc::new(WakeCounter::new());
        let p = InMemoryWorkflowPersistence::new().with_wake(counter.clone());
        crate::test_helpers::run_status_contract::raises_wake_on_end_suspend_and_answers(
            &p,
            &|| counter.wake_count().unwrap(),
        );
    }

    #[test]
    fn test_gate_pending_by_default() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let step_id = p
            .insert_step(make_new_step(&run.id, "gate"), chrono::Utc::now())
            .unwrap();

        let state = p.get_gate_approval(&step_id).unwrap();
        assert!(
            matches!(state, GateApprovalState::Pending),
            "newly inserted gate step must be Pending"
        );
    }

    #[test]
    fn test_gate_missing_step_is_pending() {
        let p = InMemoryWorkflowPersistence::new();
        let state = p.get_gate_approval("nonexistent-step").unwrap();
        assert!(matches!(state, GateApprovalState::Pending));
    }

    #[test]
    fn test_approve_gate() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let step_id = waiting_gate(&p, &run.id, 0);

        assert_eq!(
            p.approve_gate(
                &run.id,
                &step_id,
                "alice",
                Some("looks good"),
                None,
                chrono::Utc::now()
            )
            .unwrap(),
            GateAnswer::Recorded
        );

        let state = p.get_gate_approval(&step_id).unwrap();
        match state {
            GateApprovalState::Approved { feedback, .. } => {
                assert_eq!(feedback.as_deref(), Some("looks good"));
            }
            other => panic!("expected Approved, got {other:?}"),
        }
    }

    #[test]
    fn test_approve_gate_with_selections() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let step_id = waiting_gate(&p, &run.id, 0);

        let selections = vec!["option-a".to_string(), "option-b".to_string()];
        assert_eq!(
            p.approve_gate(
                &run.id,
                &step_id,
                "bob",
                None,
                Some(&selections),
                chrono::Utc::now()
            )
            .unwrap(),
            GateAnswer::Recorded
        );

        let state = p.get_gate_approval(&step_id).unwrap();
        match state {
            GateApprovalState::Approved {
                selections: Some(s),
                ..
            } => {
                assert_eq!(s, selections);
            }
            other => panic!("expected Approved with selections, got {other:?}"),
        }
    }

    #[test]
    fn test_reject_gate() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let step_id = waiting_gate(&p, &run.id, 0);

        assert_eq!(
            p.reject_gate(
                &run.id,
                &step_id,
                "carol",
                Some("not ready"),
                chrono::Utc::now()
            )
            .unwrap(),
            GateAnswer::Recorded
        );

        let state = p.get_gate_approval(&step_id).unwrap();
        match state {
            GateApprovalState::Rejected { feedback } => {
                assert_eq!(feedback.as_deref(), Some("not ready"));
            }
            other => panic!("expected Rejected, got {other:?}"),
        };

        let steps = p.get_steps(&run.id).unwrap();
        assert_eq!(steps[0].status, WorkflowStepStatus::Failed);
        assert_eq!(steps[0].gate_feedback.as_deref(), Some("not ready"));
    }

    #[test]
    fn test_is_run_cancelled_reflects_status() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();

        // Pending → not cancelled
        assert!(!p.is_run_cancelled(&run.id).unwrap());

        // Cancelling → cancelled
        assert_eq!(
            p.update_run_status(
                &run.id,
                WorkflowRunStatus::Cancelling,
                None,
                None,
                chrono::Utc::now()
            )
            .unwrap(),
            RunStatusWrite::Applied
        );
        assert!(p.is_run_cancelled(&run.id).unwrap());

        // Cancelled → cancelled
        assert_eq!(
            p.update_run_status(
                &run.id,
                WorkflowRunStatus::Cancelled,
                None,
                None,
                chrono::Utc::now()
            )
            .unwrap(),
            RunStatusWrite::Applied
        );
        assert!(p.is_run_cancelled(&run.id).unwrap());
    }

    #[test]
    fn test_is_run_cancelled_unknown_run_returns_false() {
        let p = InMemoryWorkflowPersistence::new();
        assert!(!p.is_run_cancelled("nonexistent").unwrap());
    }

    #[test]
    fn batch_update_fan_out_items_mixed_terminal_statuses() {
        use crate::traits::persistence::{FanOutItemStatus, FanOutItemUpdate};

        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let step_id = p
            .insert_step(make_new_step(&run.id, "foreach"), chrono::Utc::now())
            .unwrap();

        let id1 = p
            .insert_fan_out_item(&step_id, "ticket", "t-1", "ref-1", &Default::default())
            .unwrap();
        let id2 = p
            .insert_fan_out_item(&step_id, "ticket", "t-2", "ref-2", &Default::default())
            .unwrap();
        let id3 = p
            .insert_fan_out_item(&step_id, "ticket", "t-3", "ref-3", &Default::default())
            .unwrap();

        let updates = vec![
            (
                id1.clone(),
                FanOutItemUpdate::Terminal {
                    status: FanOutItemStatus::Completed,
                },
            ),
            (
                id2.clone(),
                FanOutItemUpdate::Terminal {
                    status: FanOutItemStatus::Failed,
                },
            ),
            (
                id3.clone(),
                FanOutItemUpdate::Terminal {
                    status: FanOutItemStatus::Skipped,
                },
            ),
        ];

        p.batch_update_fan_out_items(&updates, chrono::Utc::now())
            .unwrap();

        let items = p.get_fan_out_items(&step_id, None).unwrap();
        let get = |id: &str| items.iter().find(|i| i.id == id).unwrap().clone();

        let item1 = get(&id1);
        assert_eq!(item1.status, "completed");
        assert!(item1.completed_at.is_some(), "completed_at must be set");

        let item2 = get(&id2);
        assert_eq!(item2.status, "failed");
        assert!(item2.completed_at.is_some());

        let item3 = get(&id3);
        assert_eq!(item3.status, "skipped");
        assert!(item3.completed_at.is_some());
    }

    #[test]
    fn batch_update_fan_out_items_empty_is_noop() {
        use crate::traits::persistence::FanOutItemUpdate;

        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let step_id = p
            .insert_step(make_new_step(&run.id, "foreach"), chrono::Utc::now())
            .unwrap();
        let _id = p
            .insert_fan_out_item(&step_id, "ticket", "t-1", "ref-1", &Default::default())
            .unwrap();

        p.batch_update_fan_out_items(&[] as &[(String, FanOutItemUpdate)], chrono::Utc::now())
            .unwrap();

        let items = p.get_fan_out_items(&step_id, None).unwrap();
        assert_eq!(items[0].status, "pending", "empty batch must be a no-op");
    }

    #[test]
    fn batch_update_fan_out_items_running_variant() {
        use crate::traits::persistence::FanOutItemUpdate;

        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let step_id = p
            .insert_step(make_new_step(&run.id, "foreach"), chrono::Utc::now())
            .unwrap();
        let id1 = p
            .insert_fan_out_item(&step_id, "ticket", "t-1", "ref-1", &Default::default())
            .unwrap();

        let updates = vec![(
            id1.clone(),
            FanOutItemUpdate::Running {
                child_run_id: "run-child-abc".to_string(),
            },
        )];
        p.batch_update_fan_out_items(&updates, chrono::Utc::now())
            .unwrap();

        let items = p.get_fan_out_items(&step_id, None).unwrap();
        let item = items.iter().find(|i| i.id == id1).unwrap();
        assert_eq!(item.status, "running");
        assert_eq!(item.child_run_id.as_deref(), Some("run-child-abc"));
        assert!(item.dispatched_at.is_some(), "dispatched_at must be set");
        assert!(item.completed_at.is_none(), "completed_at must not be set");
    }

    #[test]
    fn batch_update_fan_out_items_missing_item_returns_error() {
        use crate::traits::persistence::{FanOutItemStatus, FanOutItemUpdate};

        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let _step_id = p
            .insert_step(make_new_step(&run.id, "foreach"), chrono::Utc::now())
            .unwrap();

        let updates = vec![(
            "does-not-exist".to_string(),
            FanOutItemUpdate::Terminal {
                status: FanOutItemStatus::Completed,
            },
        )];
        assert!(
            p.batch_update_fan_out_items(&updates, chrono::Utc::now())
                .is_err(),
            "should error for non-existent item"
        );
    }

    #[test]
    fn test_acquire_lease_nonexistent_run_returns_none() {
        let p = InMemoryWorkflowPersistence::new();
        let result = p.acquire_lease("does-not-exist", "token-abc", 30, chrono::Utc::now());
        assert_eq!(result.unwrap(), None);
    }

    #[test]
    fn test_acquire_lease_existing_run_returns_generation() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        let result = p
            .acquire_lease(&run.id, "token-abc", 30, chrono::Utc::now())
            .unwrap();
        assert_eq!(result, Some(1));
    }

    #[test]
    fn test_acquire_lease_same_token_is_idempotent() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        p.acquire_lease(&run.id, "token-abc", 30, chrono::Utc::now())
            .unwrap();
        // Same-token renewal must not increment generation.
        let result = p
            .acquire_lease(&run.id, "token-abc", 30, chrono::Utc::now())
            .unwrap();
        assert_eq!(result, Some(1));
    }

    #[test]
    fn test_acquire_lease_conflict_returns_none() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        p.acquire_lease(&run.id, "token-first", 3600, chrono::Utc::now())
            .unwrap();
        let result = p
            .acquire_lease(&run.id, "token-second", 30, chrono::Utc::now())
            .unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_acquire_lease_expired_lease_allows_new_token() {
        let p = InMemoryWorkflowPersistence::new();
        let run = p
            .create_run(make_new_run("test"), chrono::Utc::now())
            .unwrap();
        // Acquire with a negative TTL so the lease is already in the past.
        let gen1 = p
            .acquire_lease(&run.id, "token-first", -1, chrono::Utc::now())
            .unwrap();
        assert_eq!(gen1, Some(1));
        // A different token should be able to claim the expired lease.
        let gen2 = p
            .acquire_lease(&run.id, "token-second", 30, chrono::Utc::now())
            .unwrap();
        assert_eq!(gen2, Some(2));
    }

    crate::test_helpers::run_status_contract_tests!(
        InMemoryWorkflowPersistence::new(),
        |p: &InMemoryWorkflowPersistence, id: &str| p.clear_lease_owner(id, 0)
    );

    crate::test_helpers::step_progress_contract_tests!(InMemoryWorkflowPersistence::new());
}
