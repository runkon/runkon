pub mod call;
pub mod call_workflow;
pub mod control_flow;
pub mod foreach;
pub mod gate;
pub mod parallel;
pub mod script;
mod script_env;
mod script_events;
mod script_live;

use std::collections::HashMap;
use std::sync::Arc;

use crate::engine_error::EngineError;
use crate::types::StepFailureCause;

/// The rule that a step stopped at its agent's turn limit is retried once in a row: a
/// second such stop fails the step whatever retries are left, and any other failure starts
/// the count again. One owner for the `call` and `parallel` retry loops.
#[derive(Debug, Default)]
pub(super) struct TurnLimitStreak {
    prev_turn_limit: bool,
}

impl TurnLimitStreak {
    /// A streak whose previous attempt was, or wasn't, stopped at the turn limit.
    pub(super) fn new(prev_turn_limit: bool) -> Self {
        Self { prev_turn_limit }
    }

    /// Record the cause of the attempt that just failed. Returns `true` when this is the
    /// second turn-limit stop in a row, so the step must fail now; otherwise `false`.
    pub(super) fn observe(
        &mut self,
        label: &str,
        cause: Option<&StepFailureCause>,
        retries_left: u32,
    ) -> bool {
        let turn_limit = cause.is_some_and(StepFailureCause::is_turn_limit);
        if turn_limit && self.prev_turn_limit {
            tracing::warn!(
                "Step '{label}' stopped at its turn limit twice in a row; \
                 failing it with {retries_left} retries left unused",
            );
            return true;
        }
        self.prev_turn_limit = turn_limit;
        false
    }

    /// An attempt ended in some way other than a failure with a cause: the count starts
    /// again.
    pub(super) fn reset(&mut self) {
        self.prev_turn_limit = false;
    }
}

#[inline]
#[track_caller]
pub(super) fn p_err(e: impl std::fmt::Display) -> EngineError {
    let loc = std::panic::Location::caller();
    EngineError::Persistence(format!("{}:{} — {e}", loc.file(), loc.line()))
}

/// The reason a child run was cancelled, if it cancels the parent too: the user cancelled
/// the child, or an engine shutdown ended it.
///
/// `Err(Cancelled(..))` and a non-succeeded `Ok` result that carries a
/// `RunCancellationCause` (or, from a runner that drops extensions, a child token) count,
/// with a `UserRequested` or `EngineShutdown` reason. Failures and `Timeout` / `FailFast` /
/// `LeaseLost` cancellations return `None`.
pub(crate) fn child_cancel_to_propagate(
    outcome: &crate::engine_error::Result<crate::types::WorkflowResult>,
    child_token: &crate::cancellation::CancellationToken,
) -> Option<crate::cancellation_reason::CancellationReason> {
    use crate::cancellation_reason::CancellationReason;
    let propagates = |r: &CancellationReason| {
        matches!(
            r,
            CancellationReason::UserRequested(_) | CancellationReason::EngineShutdown
        )
    };
    match outcome {
        Err(EngineError::Cancelled(r)) => propagates(r).then(|| r.clone()),
        Err(_) => None,
        Ok(r) if r.all_succeeded => None,
        Ok(r) => match r
            .extensions
            .get::<crate::extensions::RunCancellationCause>()
        {
            Some(cause) => propagates(&cause.reason).then(|| cause.reason.clone()),
            None => child_token.reason().filter(propagates),
        },
    }
}

/// A step row's id and its name. Passed together to every helper that writes the row's
/// terminal status, so the `StepCompleted` event always names the row it was written for.
#[derive(Clone, Copy)]
pub(super) struct StepRef<'a> {
    pub id: &'a str,
    pub name: &'a str,
}

impl<'a> StepRef<'a> {
    pub(super) fn new(id: &'a str, name: &'a str) -> Self {
        Self { id, name }
    }
}

/// Mark a `call workflow` or `foreach` step row as cancelled. There is no Cancelled step
/// status, so the row is `Failed`, and it keeps no `step_error` (#218). Agent and script
/// attempts interrupted by a cancel use [`record_attempt_cancelled`] instead.
pub(super) fn record_step_cancelled(
    state: &crate::engine::ExecutionState,
    step: StepRef<'_>,
    result_text: String,
    child_run_id: Option<String>,
    retry_count: u32,
    context_out: Option<String>,
    structured_output: Option<String>,
) -> crate::engine_error::Result<()> {
    let generation = state.expect_lease_generation();
    finish_step(
        state,
        step,
        crate::traits::persistence::StepUpdate {
            child_run_id,
            result_text: Some(result_text),
            context_out,
            retry_count: Some(retry_count as i64),
            structured_output,
            ..crate::traits::persistence::StepUpdate::new(
                generation,
                crate::status::WorkflowStepStatus::Failed,
            )
        },
    )
}

/// Most ancestor runs [`run_cancelled_in_store`] walks: a guard against a malformed
/// `parent_workflow_run_id` chain, far deeper than any real nesting of child runs.
pub(super) const MAX_ANCESTOR_HOPS: u32 = 16;

/// Whether `run_id`, or one of its ancestors up to `max_hops` parent links away, is
/// cancelled (`cancelling` or `cancelled`) in the store. Reads the store directly, with no
/// throttle. A read error is logged and counts as not cancelled.
///
/// The ancestor walk catches a host that cancels only the root run in the store while a
/// child run is mid-attempt: the parent's engine thread is blocked waiting on the child
/// and hasn't passed the cancel down through the token chain yet.
pub(super) fn run_cancelled_in_store(
    persistence: &dyn crate::traits::persistence::WorkflowPersistence,
    run_id: &str,
    max_hops: u32,
) -> bool {
    let mut current = run_id.to_string();
    for hop in 0..=max_hops {
        match persistence.is_run_cancelled(&current) {
            Ok(true) => {
                if hop > 0 {
                    tracing::info!("run {run_id}: ancestor run {current} is cancelled");
                }
                return true;
            }
            Ok(false) => {}
            Err(e) => {
                tracing::warn!("run {run_id}: cancellation check failed for run {current}: {e}");
                return false;
            }
        }
        if hop == max_hops {
            break;
        }
        match persistence.get_run(&current) {
            Ok(Some(run)) => match run.parent_workflow_run_id {
                Some(parent) if !parent.is_empty() && parent != current => current = parent,
                _ => return false,
            },
            Ok(None) => return false,
            Err(e) => {
                tracing::warn!("run {run_id}: could not read run {current} for its parent: {e}");
                return false;
            }
        }
    }
    false
}

/// Why the run is cancelled, if it is: checked after every step attempt, before its row is
/// written and before a retry or `on_fail` starts.
///
/// Reads the in-memory token first, then the run (and its ancestors) in the store with no
/// throttle, so a host's cancel written to the store stops the retry at once instead of
/// after the 5-second poll. A cancel found in the store is set on the token too, so the
/// rest of the engine agrees, and reported as `UserRequested(None)`.
pub(super) fn run_cancel_reason(
    state: &crate::engine::ExecutionState,
) -> Option<crate::cancellation_reason::CancellationReason> {
    use crate::cancellation_reason::CancellationReason;
    if state.cancellation.is_cancelled() {
        return Some(
            state
                .cancellation
                .reason()
                .unwrap_or(CancellationReason::ParentCancelled),
        );
    }
    let reason = run_cancel_reason_in_store(state.persistence.as_ref(), &state.workflow_run_id)?;
    state.cancellation.cancel(reason.clone());
    Some(reason)
}

/// The store half of [`run_cancel_reason`], for callers with no `ExecutionState` (parallel
/// branch threads): `UserRequested(None)` when the run or an ancestor is cancelled.
pub(super) fn run_cancel_reason_in_store(
    persistence: &dyn crate::traits::persistence::WorkflowPersistence,
    run_id: &str,
) -> Option<crate::cancellation_reason::CancellationReason> {
    if !run_cancelled_in_store(persistence, run_id, MAX_ANCESTOR_HOPS) {
        return None;
    }
    tracing::info!("Workflow run {run_id} cancelled, stopping before the next attempt");
    Some(crate::cancellation_reason::CancellationReason::UserRequested(None))
}

/// How often [`wait_after_signal_end_in`] looks at the token, and the most it oversleeps.
const SIGNAL_END_SLICE: std::time::Duration = std::time::Duration::from_millis(50);

/// How often [`wait_after_signal_end_in`] reads the store's cancel.
const SIGNAL_END_STORE_POLL: std::time::Duration = std::time::Duration::from_secs(1);

/// Test-only waits after a signal end, by workflow run id, in place of
/// [`crate::constants::SIGNAL_END_WAIT`]. Keyed by run, so tests running at once don't
/// change each other's wait.
#[cfg(any(test, feature = "test-utils"))]
pub(crate) static SIGNAL_END_WAIT_OVERRIDES: std::sync::Mutex<
    Option<HashMap<String, std::time::Duration>>,
> = std::sync::Mutex::new(None);

/// How long to wait after a signal end in the run `run_id`.
fn signal_end_wait(run_id: &str) -> std::time::Duration {
    #[cfg(any(test, feature = "test-utils"))]
    {
        let overrides = SIGNAL_END_WAIT_OVERRIDES
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(wait) = overrides.as_ref().and_then(|m| m.get(run_id)) {
            return *wait;
        }
    }
    #[cfg(not(any(test, feature = "test-utils")))]
    let _ = run_id;
    crate::constants::SIGNAL_END_WAIT
}

/// Wait before recording a step whose process was ended by `signal` (#527): the shutdown
/// that sent it may stop the engine too, and an engine stopped in the wait has written
/// nothing, so the step stays `running` and the run is resumed from it.
///
/// The one gate every executor goes through, so the cancel rule is written once. It waits
/// only when the run isn't cancelled (`token`, which a lost lease cancels too, or the run
/// or an ancestor in the store): an engine's own cancel is recorded at once. Ends early on
/// a cancel during the wait, and a cancel found in the store is set on `token`; the caller
/// then checks the cancel as after any attempt. Writes nothing.
pub(super) fn wait_after_signal_end(
    token: &crate::cancellation::CancellationToken,
    persistence: &dyn crate::traits::persistence::WorkflowPersistence,
    run_id: &str,
    label: &str,
    signal: i32,
) {
    if token.is_cancelled() || run_cancelled_in_store(persistence, run_id, MAX_ANCESTOR_HOPS) {
        return;
    }
    let wait = signal_end_wait(run_id);
    tracing::info!(
        "{label} was ended by signal {signal}; waiting {}ms before recording it, \
         in case the engine is being stopped too",
        wait.as_millis()
    );
    let start = std::time::Instant::now();
    let mut last_store_check = start;
    loop {
        if token.is_cancelled() {
            return;
        }
        if last_store_check.elapsed() >= SIGNAL_END_STORE_POLL {
            last_store_check = std::time::Instant::now();
            if let Some(reason) = run_cancel_reason_in_store(persistence, run_id) {
                token.cancel(reason);
                return;
            }
        }
        let elapsed = start.elapsed();
        if elapsed >= wait {
            return;
        }
        std::thread::sleep((wait - elapsed).min(SIGNAL_END_SLICE));
    }
}

/// [`wait_after_signal_end`] for a step's dispatch `result`: waits if the step failed with
/// [`StepFailureCause::Signal`], and does nothing for any other result.
pub(super) fn wait_after_signal_end_of<T>(
    token: &crate::cancellation::CancellationToken,
    persistence: &dyn crate::traits::persistence::WorkflowPersistence,
    run_id: &str,
    label: &str,
    result: &crate::engine_error::Result<T>,
) {
    if let Some(&StepFailureCause::Signal { signal }) =
        result.as_ref().err().and_then(EngineError::failure_cause)
    {
        wait_after_signal_end(token, persistence, run_id, label, signal);
    }
}

/// The `result_text` of an attempt a run cancel ended: the attempt's own error, so a real
/// failure isn't lost, or a note that it finished after the cancel.
pub(super) fn cancelled_result_text<T>(result: &crate::engine_error::Result<T>) -> String {
    match result {
        Ok(_) => crate::constants::RESULT_CANCELLED_AFTER_ATTEMPT.to_string(),
        Err(EngineError::Cancelled(_)) => crate::constants::RESULT_EXECUTOR_SHUTDOWN.to_string(),
        Err(e) => e.to_string(),
    }
}

/// Log that a cancelled run gets no further attempt. `attempt` is the 0-based attempt that
/// just ended; `ended_with` is how it ended, when the caller has that at hand.
pub(super) fn log_cancel_not_retrying(
    label: &str,
    attempt: u32,
    max_attempts: u32,
    ended_with: Option<&str>,
) {
    tracing::info!(
        "{label} (attempt {}/{max_attempts}): run cancelled, not retrying{}",
        attempt + 1,
        ended_with
            .map(|e| format!("; attempt ended with: {e}"))
            .unwrap_or_default(),
    );
}

/// An attempt that ended under a cancelled run, as [`stop_attempt_for_cancel`] records it.
pub(super) struct CancelledAttempt {
    pub result_text: String,
    pub attempt: u32,
    pub max_attempts: u32,
    pub child_run_id: Option<String>,
    pub output_file: Option<String>,
}

/// Log and record an attempt of a cancelled run, then return the cancellation error that
/// ends the step. Only returns `Err`: `Cancelled(reason)`, or the failed row write.
pub(super) fn stop_attempt_for_cancel(
    state: &crate::engine::ExecutionState,
    step: StepRef<'_>,
    label: &str,
    ended: CancelledAttempt,
    reason: crate::cancellation_reason::CancellationReason,
) -> crate::engine_error::Result<()> {
    log_cancel_not_retrying(
        label,
        ended.attempt,
        ended.max_attempts,
        Some(&ended.result_text),
    );
    record_attempt_cancelled(
        state,
        step,
        ended.result_text,
        ended.attempt,
        ended.child_run_id,
        ended.output_file,
    )?;
    Err(EngineError::Cancelled(reason))
}

/// The update that marks a step row as ended by a run cancel: `Failed` with
/// `step_error = "cancelled"`, as gate rows of a cancelled run are.
pub(super) fn attempt_cancelled_update(
    generation: i64,
    result_text: String,
    retry_count: u32,
    child_run_id: Option<String>,
    output_file: Option<String>,
) -> crate::traits::persistence::StepUpdate {
    crate::traits::persistence::StepUpdate {
        child_run_id,
        result_text: Some(result_text),
        retry_count: Some(retry_count as i64),
        step_error: Some(crate::constants::STEP_ERROR_CANCELLED.to_string()),
        output_file,
        ..crate::traits::persistence::StepUpdate::new(
            generation,
            crate::status::WorkflowStepStatus::Failed,
        )
    }
}

/// Record an agent or script attempt that a run cancel interrupted, or that finished after
/// the cancel: the row is `Failed` with `step_error = "cancelled"`, so it doesn't read as a
/// real failure, and never `Completed`.
pub(super) fn record_attempt_cancelled(
    state: &crate::engine::ExecutionState,
    step: StepRef<'_>,
    result_text: String,
    retry_count: u32,
    child_run_id: Option<String>,
    output_file: Option<String>,
) -> crate::engine_error::Result<()> {
    finish_step(
        state,
        step,
        attempt_cancelled_update(
            state.expect_lease_generation(),
            result_text,
            retry_count,
            child_run_id,
            output_file,
        ),
    )
}

/// Emit the step events for a row whose `status` was just written. `StepStarted` goes out
/// when `started` is true; `StepCompleted` goes out when `status` is terminal. This is the one
/// place that decides which events a status write produces.
pub(super) fn emit_step_lifecycle(
    state: &crate::engine::ExecutionState,
    step_name: &str,
    status: crate::status::WorkflowStepStatus,
    started: bool,
) {
    if started {
        emit_step_started(state, step_name);
    }
    if status.is_terminal() {
        emit_step_completed(state, step_name, status);
    }
}

/// Emit `StepStarted` for a step row just written.
fn emit_step_started(state: &crate::engine::ExecutionState, step_name: &str) {
    crate::engine::emit_event(
        state,
        crate::events::EngineEvent::StepStarted {
            step_name: step_name.to_string(),
        },
    );
}

/// Emit `StepCompleted` for a step whose terminal `status` was just written.
fn emit_step_completed(
    state: &crate::engine::ExecutionState,
    step_name: &str,
    status: crate::status::WorkflowStepStatus,
) {
    crate::engine::emit_event(
        state,
        crate::events::EngineEvent::StepCompleted {
            step_name: step_name.to_string(),
            succeeded: status == crate::status::WorkflowStepStatus::Completed,
            status,
        },
    );
}

/// Apply `update` to a step row and, when the write succeeds and `update.status` is
/// terminal, emit `StepCompleted` for the step. Every executor writes a step's terminal
/// status through this (the gate approve/reject paths reach it through `approve_gate` and
/// `reject_gate` and call [`emit_step_lifecycle`] themselves), so each `StepStarted` gets
/// its `StepCompleted`.
pub(super) fn finish_step(
    state: &crate::engine::ExecutionState,
    step: StepRef<'_>,
    update: crate::traits::persistence::StepUpdate,
) -> crate::engine_error::Result<()> {
    let status = update.status.clone();
    state
        .persistence
        .update_step(step.id, update, chrono::Utc::now())?;
    emit_step_lifecycle(state, step.name, status, false);
    Ok(())
}

/// Write a non-terminal status (`running` or `waiting`) on a step row, keeping its other
/// fields; `child_run_id` is kept when `None`. Emits no event: a row reopened on resume
/// already emitted its `StepStarted`.
pub(super) fn set_step_status(
    state: &crate::engine::ExecutionState,
    step_id: &str,
    status: crate::status::WorkflowStepStatus,
    child_run_id: Option<String>,
) -> crate::engine_error::Result<()> {
    state.persistence.update_step(
        step_id,
        crate::traits::persistence::StepUpdate {
            child_run_id,
            ..crate::traits::persistence::StepUpdate::new(state.expect_lease_generation(), status)
        },
        chrono::Utc::now(),
    )
}

/// A step whose child run suspended on a pool: leave its row `waiting` (with the child's
/// run id, when known) so a resumed run reuses it, and return the suspension that unwinds
/// this run too. A suspension is never a failure, a retry or an `on_fail`.
pub(super) fn suspend_step(
    state: &crate::engine::ExecutionState,
    step_id: &str,
    child_run_id: Option<String>,
    suspension: crate::types::RunSuspension,
) -> crate::engine_error::Result<()> {
    set_step_status(
        state,
        step_id,
        crate::status::WorkflowStepStatus::Waiting,
        child_run_id,
    )?;
    Err(EngineError::Suspended(suspension))
}

/// A child run's outcome, with both shapes of a suspension (an `Ok` result whose
/// `suspended` is set, and `Err(Suspended)`) folded into one `Err`: the child's run id,
/// when the outcome carries one, and the suspension. Any other outcome is the `Ok` value.
pub(super) fn child_suspension(
    res: crate::engine_error::Result<crate::types::WorkflowResult>,
) -> std::result::Result<
    crate::engine_error::Result<crate::types::WorkflowResult>,
    Box<(Option<String>, crate::types::RunSuspension)>,
> {
    match res {
        Ok(crate::types::WorkflowResult {
            suspended: Some(suspension),
            workflow_run_id,
            ..
        }) => Err(Box::new((Some(workflow_run_id), suspension))),
        Err(EngineError::Suspended(suspension)) => Err(Box::new((None, suspension))),
        other => Ok(other),
    }
}

/// The waiting row a resumed `call workflow` or `foreach` reuses: peek it before the skip
/// check claims the occurrence. Returns `(row id, child_run_id)`.
pub(super) fn peek_waiting_row(
    state: &crate::engine::ExecutionState,
    step_key: &str,
    iteration: u32,
) -> Option<(String, Option<String>)> {
    state
        .resume_ctx
        .as_ref()?
        .next_waiting(step_key, iteration)
        .map(|row| (row.id.clone(), row.child_run_id.clone()))
}

/// Insert a workflow step record and emit `StepStarted`. Returns the new step_id.
///
/// `retry_count` semantics: `Some(n)` → status='running' + started_at=now (set by DB);
/// `None` → status='pending'.
pub(super) fn insert_step_record(
    state: &crate::engine::ExecutionState,
    step_name: &str,
    role: &str,
    pos: i64,
    iteration: u32,
    retry_count: Option<i64>,
) -> crate::engine_error::Result<String> {
    insert_step_record_with_script(state, step_name, role, pos, iteration, retry_count, None)
}

/// [`insert_step_record`] for a script step's attempt, recording the file it runs and
/// its layer on the row.
fn insert_step_record_with_script(
    state: &crate::engine::ExecutionState,
    step_name: &str,
    role: &str,
    pos: i64,
    iteration: u32,
    retry_count: Option<i64>,
    script: Option<crate::traits::persistence::ScriptSource>,
) -> crate::engine_error::Result<String> {
    let step_id = insert_step_inner(
        state,
        step_name,
        role,
        pos,
        iteration,
        retry_count,
        None,
        script,
    )?;
    // A step on an external pool waits on its outside source from here.
    crate::pools::open_external_wait(state, &step_id);
    emit_step_started(state, step_name);
    Ok(step_id)
}

#[allow(clippy::too_many_arguments)]
fn insert_step_inner(
    state: &crate::engine::ExecutionState,
    step_name: &str,
    role: &str,
    pos: i64,
    iteration: u32,
    retry_count: Option<i64>,
    gate: Option<crate::traits::persistence::GateStepInfo>,
    script: Option<crate::traits::persistence::ScriptSource>,
) -> crate::engine_error::Result<String> {
    use crate::traits::persistence::NewStep;
    state
        .persistence
        .insert_step(
            NewStep {
                generation: state.expect_lease_generation(),
                workflow_run_id: state.workflow_run_id.clone(),
                step_name: step_name.to_string(),
                role: role.to_string(),
                can_commit: false,
                position: pos,
                iteration: iteration as i64,
                retry_count,
                gate,
                script,
            },
            chrono::Utc::now(),
        )
        // Keep a lost lease as a cancellation; wrapping it would turn it into a step failure.
        .map_err(|e| match e {
            EngineError::Cancelled(_) => e,
            other => p_err(other),
        })
}

/// Ask the executor that runs `step_id` to stop, on a thread of its own so that a slow
/// [`ActionExecutor::cancel`](crate::traits::action_executor::ActionExecutor::cancel) holds
/// nothing up. A failure is logged.
pub(crate) fn cancel_step_executor(
    registry: &std::sync::Arc<crate::traits::action_executor::ActionRegistry>,
    executor_label: String,
    step_id: String,
) {
    let registry = std::sync::Arc::clone(registry);
    std::thread::spawn(move || {
        if let Err(e) = registry.cancel(&executor_label, &step_id) {
            tracing::warn!("cancel of '{executor_label}' step '{step_id}' failed: {e}");
        }
    });
}

/// Everything needed to insert a step and immediately apply a non-Running status.
pub(super) struct StepSpec<'a> {
    pub step_name: &'a str,
    pub role: &'a str,
    pub pos: i64,
    pub iteration: u32,
    pub retry_count: Option<i64>,
    pub status: crate::status::WorkflowStepStatus,
    pub result_text: Option<String>,
    /// Gate metadata, written in the same insert as the row (human gates only).
    pub gate: Option<crate::traits::persistence::GateStepInfo>,
}

/// Insert a step then immediately apply a non-Running status update.
///
/// Used for terminal/transitional statuses set at insert time:
/// gate dry-run (Completed), gate waiting (Waiting), parallel conditional-skip (Skipped),
/// missing `optional = true` call target (Skipped).
/// Returns the new step_id.
///
/// Events: a `Skipped` step did not run and emits nothing; a `Waiting` step emits
/// `StepStarted` (its `StepCompleted` comes when it is answered); any other terminal
/// status emits `StepStarted` then `StepCompleted`.
pub(super) fn insert_step_with_status(
    state: &crate::engine::ExecutionState,
    spec: StepSpec<'_>,
) -> crate::engine_error::Result<String> {
    let StepSpec {
        step_name,
        role,
        pos,
        iteration,
        retry_count,
        status,
        result_text,
        gate,
    } = spec;
    use crate::traits::persistence::StepUpdate;
    let step_id = insert_step_inner(
        state,
        step_name,
        role,
        pos,
        iteration,
        retry_count,
        gate,
        None,
    )?;
    if status != crate::status::WorkflowStepStatus::Skipped {
        crate::pools::open_external_wait(state, &step_id);
    }
    let generation = state.expect_lease_generation();
    state.persistence.update_step(
        &step_id,
        StepUpdate {
            result_text,
            retry_count,
            ..StepUpdate::new(generation, status.clone())
        },
        chrono::Utc::now(),
    )?;
    if status != crate::status::WorkflowStepStatus::Skipped {
        emit_step_lifecycle(state, step_name, status, true);
    }
    Ok(step_id)
}

/// Identity of a step row: the fields every optional-call record repeats.
#[derive(Clone, Copy)]
pub(super) struct StepIdent<'a> {
    pub step_name: &'a str,
    pub role: &'a str,
    pub pos: i64,
    pub iteration: u32,
}

/// What an `optional = true` call does after its existence check.
pub(super) enum OptionalGate {
    /// The target exists: run the call as usual.
    Proceed,
    /// The target is missing and a `skipped` row is recorded: the call is done.
    Skipped,
    /// The existence check errored and a failed row is recorded. The caller routes the
    /// message through its own `on_fail` handling.
    CheckFailed(String),
}

/// Resolve the existence-check result of an `optional = true` call.
///
/// A missing target records a `skipped` row (no child run, no markers and no
/// `step_results` entry, like a parallel call whose `if` is false). A check error is not
/// "missing": it records a failed row and returns the message. `what` is `"workflow"` or
/// `"agent"`; `target` is the name used in messages.
pub(super) fn resolve_optional_gate<E: std::fmt::Display>(
    state: &crate::engine::ExecutionState,
    ident: StepIdent<'_>,
    what: &str,
    target: &str,
    exists: std::result::Result<bool, E>,
) -> crate::engine_error::Result<OptionalGate> {
    match exists {
        Ok(true) => Ok(OptionalGate::Proceed),
        Ok(false) => {
            tracing::info!(
                "Step '{}': skipped, optional {what} '{target}' not found",
                ident.step_name
            );
            insert_step_with_status(
                state,
                StepSpec {
                    step_name: ident.step_name,
                    role: ident.role,
                    pos: ident.pos,
                    iteration: ident.iteration,
                    retry_count: None,
                    status: crate::status::WorkflowStepStatus::Skipped,
                    result_text: Some(format!("skipped: optional {what} '{target}' not found")),
                    gate: None,
                },
            )?;
            Ok(OptionalGate::Skipped)
        }
        Err(e) => {
            let msg = format!("optional {what} '{target}': existence check failed: {e}");
            let step_id = insert_step_record(
                state,
                ident.step_name,
                ident.role,
                ident.pos,
                ident.iteration,
                Some(0),
            )?;
            finish_step(
                state,
                StepRef {
                    id: &step_id,
                    name: ident.step_name,
                },
                crate::traits::persistence::StepUpdate::failed(
                    state.expect_lease_generation(),
                    &msg,
                    0,
                ),
            )?;
            Ok(OptionalGate::CheckFailed(msg))
        }
    }
}

/// Plugin dirs for a call node: the run-wide extras plus the node's own, without duplicates.
pub(super) fn merged_plugin_dirs(
    state: &crate::engine::ExecutionState,
    node_dirs: &[String],
) -> Vec<String> {
    let mut dirs = state.extra_plugin_dirs.clone();
    for dir in node_dirs {
        if !dirs.contains(dir) {
            dirs.push(dir.clone());
        }
    }
    dirs
}

/// Insert a step record (emitting `StepStarted`), after a StepRetrying event when
/// `attempt > 0`.
/// Returns the new step_id.
pub(super) fn begin_retry_attempt(
    state: &mut crate::engine::ExecutionState,
    step_name: &str,
    role: &str,
    pos: i64,
    iteration: u32,
    attempt: u32,
) -> crate::engine_error::Result<String> {
    begin_retry_attempt_with_script(state, step_name, role, pos, iteration, attempt, None)
}

/// [`begin_retry_attempt`] for a script step, recording the file the attempt runs and
/// its layer on the attempt's row.
pub(super) fn begin_retry_attempt_with_script(
    state: &mut crate::engine::ExecutionState,
    step_name: &str,
    role: &str,
    pos: i64,
    iteration: u32,
    attempt: u32,
    script: Option<crate::traits::persistence::ScriptSource>,
) -> crate::engine_error::Result<String> {
    use crate::engine::emit_event;
    use crate::events::EngineEvent;
    if attempt > 0 {
        emit_event(
            state,
            EngineEvent::StepRetrying {
                step_name: step_name.to_string(),
                attempt,
            },
        );
    }
    insert_step_record_with_script(
        state,
        step_name,
        role,
        pos,
        iteration,
        Some(attempt as i64),
        script,
    )
}

/// Build the inputs map (`Arc<HashMap<String, String>>`) from the current execution state.
///
/// Serializes `state.contexts` into a flat variable map once so callers do not
/// duplicate the `build_variable_map` → collect pattern.
pub(super) fn build_inputs_map(
    state: &crate::engine::ExecutionState,
) -> Arc<HashMap<String, String>> {
    let var_map = crate::prompt_builder::build_variable_map(state);
    Arc::new(
        var_map
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
    )
}

/// Construct a `StepInfo` from shared state fields.
///
/// Centralises the repeated initialisation in `call.rs` and `parallel.rs`.
pub(super) fn build_step_info(
    state: &crate::engine::ExecutionState,
    step_id: &str,
) -> crate::traits::action_executor::StepInfo {
    crate::traits::action_executor::StepInfo {
        step_id: step_id.to_string(),
        step_timeout: state.exec_config.step_timeout,
    }
}

/// Persist a successfully completed step through [`finish_step`].
///
/// Wraps the `StepUpdate::completed(...)` pattern used in `call.rs`, `parallel.rs`,
/// and `call_workflow.rs`. Propagates `Cancelled(LeaseLost)` without wrapping.
#[allow(clippy::too_many_arguments)]
pub(super) fn persist_completed_step(
    state: &crate::engine::ExecutionState,
    step: StepRef<'_>,
    child_run_id: Option<String>,
    result_text: Option<String>,
    context_out: Option<String>,
    markers_out: Option<String>,
    attempt: u32,
    structured_output: Option<String>,
    output_file: Option<String>,
) -> crate::engine_error::Result<()> {
    use crate::traits::persistence::StepUpdate;
    let generation = state.expect_lease_generation();
    finish_step(
        state,
        step,
        StepUpdate::completed(
            generation,
            child_run_id,
            result_text,
            context_out,
            markers_out,
            attempt,
            structured_output,
        )
        .with_output_file(output_file),
    )
}

/// Build [`ActionParams`] from the fields that are identical in `call.rs` and `parallel.rs`.
#[allow(clippy::too_many_arguments)]
pub(super) fn build_action_params(
    name: &str,
    inputs: Arc<HashMap<String, String>>,
    snippets: Vec<String>,
    dry_run: bool,
    gate_feedback: Option<String>,
    schema: Option<crate::output_schema::OutputSchema>,
    retries_remaining: u32,
    retry_error: Option<String>,
    model: Option<String>,
    as_identity: Option<String>,
    plugin_dirs: Vec<String>,
    max_turns: Option<u32>,
    prior_attempt: Option<crate::extensions::PriorStepAttempt>,
) -> crate::traits::action_executor::ActionParams {
    let mut extensions = crate::extensions::Extensions::default();
    if let Some(prior) = prior_attempt {
        extensions.insert(prior);
    }
    if let Some(s) = schema {
        extensions.insert(s);
    }
    if let Some(mt) = max_turns {
        extensions.insert(crate::extensions::ClaudeActionParams {
            max_turns: Some(mt),
        });
    }
    crate::traits::action_executor::ActionParams {
        name: name.to_string(),
        inputs,
        retries_remaining,
        retry_error,
        snippets,
        dry_run,
        gate_feedback,
        extensions,
        model,
        as_identity,
        plugin_dirs,
    }
}

/// Return the `OUTPUT_WARNING` text when the step requires an output block and the
/// executor reported that it is missing, so the caller can fail the attempt with it.
pub(super) fn missing_required_output(
    output: &crate::traits::action_executor::ActionOutput,
    required: bool,
) -> Option<String> {
    if !required {
        return None;
    }
    output
        .metadata
        .get(crate::constants::metadata_keys::OUTPUT_WARNING)
        .cloned()
}

/// Persist a completed agent step from its [`ActionOutput`]. `agent_label` is the step's
/// name, used for the `StepCompleted` event.
///
/// If the executor set [`metadata_keys::OUTPUT_WARNING`] (for example, the agent
/// ended without a `<<<FLOW_OUTPUT>>>` block, so its markers are empty), the
/// warning is logged and stored as the step's `step_error`: the step still
/// completes, but the run shows why its markers are missing. This warning-only path
/// applies only to steps that don't require output; callers fail such a step first
/// (see [`missing_required_output`]).
///
/// [`metadata_keys::OUTPUT_WARNING`]: crate::constants::metadata_keys::OUTPUT_WARNING
pub(super) fn persist_completed_action_step(
    state: &crate::engine::ExecutionState,
    step_id: &str,
    agent_label: &str,
    output: &crate::traits::action_executor::ActionOutput,
    context: String,
    markers_json: String,
    attempt: u32,
) -> crate::engine_error::Result<()> {
    use crate::traits::persistence::StepUpdate;
    let warning = output
        .metadata
        .get(crate::constants::metadata_keys::OUTPUT_WARNING)
        .cloned();
    if let Some(ref w) = warning {
        tracing::warn!(step = %agent_label, "agent '{agent_label}': {w}");
    }
    let mut update = StepUpdate::completed(
        state.expect_lease_generation(),
        output.child_run_id.clone(),
        output.result_text.clone(),
        Some(context),
        Some(markers_json),
        attempt,
        output.structured_output.clone(),
    );
    update.step_error = warning;
    finish_step(
        state,
        StepRef {
            id: step_id,
            name: agent_label,
        },
        update,
    )?;
    record_attempt_usage(state, step_id, agent_label, attempt, output);
    Ok(())
}

/// The tokens and cost in an agent attempt's metadata, or `None` when it reports
/// neither: a model alone, `num_turns` or `duration_ms` (which script steps set) is not
/// usage.
fn usage_from_metadata(
    metadata: &std::collections::HashMap<String, String>,
) -> Option<crate::types::StepUsage> {
    use crate::constants::metadata_keys;
    use crate::engine::{parse_metric_f64, parse_metric_i64};
    let usage = crate::types::StepUsage {
        model: metadata.get(metadata_keys::MODEL).cloned(),
        input_tokens: parse_metric_i64(metadata, metadata_keys::INPUT_TOKENS),
        output_tokens: parse_metric_i64(metadata, metadata_keys::OUTPUT_TOKENS),
        cache_read_tokens: parse_metric_i64(metadata, metadata_keys::CACHE_READ_INPUT_TOKENS),
        cache_write_tokens: parse_metric_i64(metadata, metadata_keys::CACHE_CREATION_INPUT_TOKENS),
        cost_usd: parse_metric_f64(metadata, metadata_keys::COST_USD),
    };
    usage.has_values().then_some(usage)
}

/// Store the tokens and cost of a completed agent attempt, after its terminal update.
/// Usage is reporting data: a failed write is logged and never fails the step or the run.
///
/// Only [`persist_completed_action_step`] calls this, so a `call workflow` step (whose
/// metadata rolls up its child run's metrics, which the child's own steps record) never
/// writes a row, and failed attempts, scripts and gates write none.
fn record_attempt_usage(
    state: &crate::engine::ExecutionState,
    step_id: &str,
    agent_label: &str,
    attempt: u32,
    output: &crate::traits::action_executor::ActionOutput,
) {
    let Some(usage) = usage_from_metadata(&output.metadata) else {
        return;
    };
    if let Err(e) = state.persistence.record_step_usage(
        &state.workflow_run_id,
        step_id,
        attempt,
        &usage,
        chrono::Utc::now(),
    ) {
        tracing::warn!(
            run_id = %state.workflow_run_id,
            step = %agent_label,
            step_id,
            error = %e,
            "agent '{agent_label}': failed to record the step's usage: {e}"
        );
    }
}

/// Persist a completed step and record its success result in one call.
/// Centralises the `persist_completed_step` + `record_step_success` pair used
/// by `call.rs` after a successful agent dispatch.
#[allow(clippy::too_many_arguments)]
pub(super) fn record_dispatch_success(
    state: &mut crate::engine::ExecutionState,
    step_id: &str,
    step_key: &str,
    agent_label: &str,
    output: &crate::traits::action_executor::ActionOutput,
    iteration: u32,
    attempt: u32,
    output_file: Option<String>,
) -> crate::engine_error::Result<()> {
    let markers_json = crate::helpers::serialize_or_empty_array(
        &output.markers,
        &format!("agent '{agent_label}'"),
    );
    let context = output.context.clone().unwrap_or_default();
    persist_completed_action_step(
        state,
        step_id,
        agent_label,
        output,
        context.clone(),
        markers_json,
        attempt,
    )?;
    crate::engine::record_step_success(
        state,
        step_key.to_string(),
        crate::types::StepSuccess::from_action_output(
            output,
            agent_label.to_string(),
            context,
            iteration,
            output_file,
        ),
    );
    Ok(())
}

/// Returns `true` and performs skip cleanup if the step has already completed.
/// Callers should `return Ok(())` (or `continue`) immediately when this returns `true`.
///
/// Claims the step's next recorded occurrence, so call it exactly once per run of the step.
pub(super) fn skip_if_already_completed(
    state: &mut crate::engine::ExecutionState,
    step_key: &str,
    iteration: u32,
    label: &str,
) -> bool {
    let Some(row) = claim_completed_logged(state, step_key, iteration, label) else {
        return false;
    };
    crate::engine::restore_step_row(state, &row, step_key, iteration);
    true
}

/// Shared skip check: claims the next occurrence and, if it already completed,
/// logs and returns its row.
fn claim_completed_logged(
    state: &mut crate::engine::ExecutionState,
    step_key: &str,
    iteration: u32,
    label: &str,
) -> Option<crate::types::WorkflowRunStep> {
    let row = crate::engine::claim_completed_step(state, step_key, iteration);
    if row.is_some() {
        tracing::info!(
            "Skipping completed step '{}' (iteration {})",
            label,
            iteration
        );
    }
    row
}

/// Like [`skip_if_already_completed`], but with a custom `restore` for steps
/// (such as `call workflow`) that restore more than their own row. `restore`
/// receives the claimed row. A failed restore is returned as an error rather
/// than skipping silently.
pub(super) fn skip_if_already_completed_with(
    state: &mut crate::engine::ExecutionState,
    step_key: &str,
    iteration: u32,
    label: &str,
    restore: impl FnOnce(
        &mut crate::engine::ExecutionState,
        &crate::types::WorkflowRunStep,
    ) -> crate::engine_error::Result<()>,
) -> crate::engine_error::Result<bool> {
    let Some(row) = claim_completed_logged(state, step_key, iteration, label) else {
        return Ok(false);
    };
    restore(state, &row)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::extensions::ClaudeActionParams;
    use crate::traits::action_executor::ActionParams;
    use crate::traits::persistence::prelude::*;
    use crate::traits::persistence::RunStatusWrite;

    #[test]
    fn usage_is_read_only_when_a_token_or_cost_metric_is_reported() {
        use crate::constants::metadata_keys;
        let meta = |pairs: &[(&str, &str)]| -> std::collections::HashMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        assert_eq!(usage_from_metadata(&meta(&[])), None);
        assert_eq!(
            usage_from_metadata(&meta(&[
                (metadata_keys::MODEL, "m"),
                (metadata_keys::NUM_TURNS, "3"),
                (metadata_keys::DURATION_MS, "10"),
            ])),
            None
        );
        assert_eq!(
            usage_from_metadata(&meta(&[(metadata_keys::INPUT_TOKENS, "not a number")])),
            None
        );
        let usage = usage_from_metadata(&meta(&[
            (metadata_keys::MODEL, "m"),
            (metadata_keys::INPUT_TOKENS, "10"),
            (metadata_keys::OUTPUT_TOKENS, "20"),
            (metadata_keys::CACHE_READ_INPUT_TOKENS, "30"),
            (metadata_keys::CACHE_CREATION_INPUT_TOKENS, "40"),
        ]))
        .expect("tokens are usage");
        assert_eq!(
            usage,
            crate::types::StepUsage {
                model: Some("m".to_string()),
                input_tokens: Some(10),
                output_tokens: Some(20),
                cache_read_tokens: Some(30),
                cache_write_tokens: Some(40),
                cost_usd: None,
            }
        );
        let usage = usage_from_metadata(&meta(&[(metadata_keys::COST_USD, "0.25")]))
            .expect("a cost alone is usage");
        assert_eq!(usage.cost_usd, Some(0.25));
        assert_eq!(usage.model, None);
    }

    #[test]
    fn missing_required_output_returns_the_warning_only_when_required() {
        let mut output = crate::traits::action_executor::ActionOutput::default();
        assert_eq!(missing_required_output(&output, true), None);
        output.metadata.insert(
            crate::constants::metadata_keys::OUTPUT_WARNING.to_string(),
            "no block".to_string(),
        );
        assert_eq!(
            missing_required_output(&output, true).as_deref(),
            Some("no block")
        );
        assert_eq!(missing_required_output(&output, false), None);
    }

    #[test]
    fn cancelled_result_text_keeps_the_error_or_says_how_the_attempt_ended() {
        use crate::cancellation_reason::CancellationReason;
        let text = |r: crate::engine_error::Result<()>| cancelled_result_text(&r);
        assert_eq!(
            text(Ok(())),
            crate::constants::RESULT_CANCELLED_AFTER_ATTEMPT
        );
        assert_eq!(
            text(Err(EngineError::Cancelled(
                CancellationReason::EngineShutdown
            ))),
            crate::constants::RESULT_EXECUTOR_SHUTDOWN
        );
        let err = EngineError::Workflow("agent killed".into());
        let expected = err.to_string();
        assert_eq!(text(Err(err)), expected);
    }

    #[test]
    fn explicit_require_output_wins_over_the_schema_default() {
        use crate::dsl::effective_require_output as eff;
        assert!(eff(None, true));
        assert!(!eff(None, false));
        assert!(!eff(Some(false), true));
        assert!(eff(Some(true), false));
    }

    #[test]
    fn insert_step_record_surfaces_lease_lost_without_writing_a_row() {
        use crate::cancellation_reason::CancellationReason;
        use crate::engine_error::EngineError;
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::persistence::NewRun;

        let persistence = Arc::new(InMemoryWorkflowPersistence::new());
        let run = persistence
            .create_run(
                NewRun {
                    workflow_name: "wf".to_string(),
                    parent_run_id: "parent".to_string(),
                    dry_run: false,
                    trigger: "test".to_string(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        // Another engine took the lease over: the generation is now 2.
        persistence
            .acquire_lease(&run.id, "a", -1, chrono::Utc::now())
            .unwrap();
        persistence
            .acquire_lease(&run.id, "b", 60, chrono::Utc::now())
            .unwrap();

        let mut state =
            crate::test_helpers::make_test_execution_state(persistence.clone(), run.id.clone());
        state.lease_generation = Some(1);

        let result = insert_step_record(&state, "s", "actor", 0, 0, None);
        assert!(
            matches!(
                result,
                Err(EngineError::Cancelled(CancellationReason::LeaseLost))
            ),
            "expected an unwrapped LeaseLost; got {result:?}"
        );
        assert!(persistence.get_steps(&run.id).unwrap().is_empty());
    }

    fn make_inputs() -> Arc<HashMap<String, String>> {
        Arc::new(HashMap::new())
    }

    fn make_test_params(max_turns: Option<u32>) -> ActionParams {
        build_action_params(
            "test",
            make_inputs(),
            vec![],
            false,
            None,
            None,
            0,
            None,
            None,
            None,
            vec![],
            max_turns,
            None,
        )
    }

    #[test]
    fn build_action_params_inserts_claude_action_params_when_max_turns_some() {
        let params = make_test_params(Some(50));
        let cap = params
            .extensions
            .get::<ClaudeActionParams>()
            .expect("ClaudeActionParams should be present");
        assert_eq!(cap.max_turns, Some(50));
    }

    fn result_with(
        all_succeeded: bool,
        cause: Option<crate::cancellation_reason::CancellationReason>,
    ) -> crate::types::WorkflowResult {
        let mut extensions = crate::extensions::Extensions::default();
        if let Some(reason) = cause {
            extensions.insert(crate::extensions::RunCancellationCause { reason });
        }
        crate::types::WorkflowResult {
            workflow_run_id: "r".to_string(),
            workflow_name: "w".to_string(),
            all_succeeded,
            total_duration_ms: 0,
            extensions,
            suspended: None,
        }
    }

    #[test]
    fn child_user_cancel_classifies_outcomes() {
        use crate::cancellation::CancellationToken;
        use crate::cancellation_reason::CancellationReason as R;
        let user = R::UserRequested(Some("stop".to_string()));

        let tok = CancellationToken::new();
        assert_eq!(
            child_cancel_to_propagate(&Ok(result_with(false, Some(user.clone()))), &tok),
            Some(user.clone())
        );
        assert_eq!(
            child_cancel_to_propagate(&Err(EngineError::Cancelled(user.clone())), &tok),
            Some(user.clone())
        );
        assert_eq!(
            child_cancel_to_propagate(&Err(EngineError::Cancelled(R::Timeout)), &tok),
            None
        );
        assert_eq!(
            child_cancel_to_propagate(&Ok(result_with(false, Some(R::Timeout))), &tok),
            None
        );
        assert_eq!(
            child_cancel_to_propagate(&Ok(result_with(false, None)), &tok),
            None
        );
        assert_eq!(
            child_cancel_to_propagate(&Ok(result_with(true, Some(user.clone()))), &tok),
            None
        );

        // Runner that drops extensions: fall back to the child token's reason.
        tok.cancel(user.clone());
        assert_eq!(
            child_cancel_to_propagate(&Ok(result_with(false, None)), &tok),
            Some(user)
        );

        // An engine shutdown goes up to the parent in each of the same ways.
        let tok = CancellationToken::new();
        assert_eq!(
            child_cancel_to_propagate(&Ok(result_with(false, Some(R::EngineShutdown))), &tok),
            Some(R::EngineShutdown)
        );
        assert_eq!(
            child_cancel_to_propagate(&Err(EngineError::Cancelled(R::EngineShutdown)), &tok),
            Some(R::EngineShutdown)
        );
        assert_eq!(
            child_cancel_to_propagate(&Ok(result_with(true, Some(R::EngineShutdown))), &tok),
            None
        );
        tok.cancel(R::EngineShutdown);
        assert_eq!(
            child_cancel_to_propagate(&Ok(result_with(false, None)), &tok),
            Some(R::EngineShutdown)
        );
    }

    fn create_test_run(
        p: &dyn crate::traits::persistence::WorkflowPersistence,
        parent: Option<String>,
    ) -> String {
        p.create_run(
            crate::traits::persistence::NewRun {
                workflow_name: "wf".to_string(),
                parent_run_id: String::new(),
                dry_run: false,
                trigger: "test".to_string(),
                definition_snapshot: None,
                parent_workflow_run_id: parent,
            },
            chrono::Utc::now(),
        )
        .unwrap()
        .id
    }

    #[test]
    fn run_cancel_reason_is_none_for_a_running_run() {
        let cp = Arc::new(crate::test_helpers::CountingPersistence::new());
        let run_id = create_test_run(cp.as_ref(), None);
        let state = crate::test_helpers::make_test_execution_state(cp, run_id);
        assert_eq!(run_cancel_reason(&state), None);
        assert!(!state.cancellation.is_cancelled());
    }

    #[test]
    fn run_cancel_reason_returns_the_token_reason() {
        use crate::cancellation_reason::CancellationReason as R;
        let cp = Arc::new(crate::test_helpers::CountingPersistence::new());
        let run_id = create_test_run(cp.as_ref(), None);
        let state = crate::test_helpers::make_test_execution_state(cp, run_id);
        state.cancellation.cancel(R::EngineShutdown);
        assert_eq!(run_cancel_reason(&state), Some(R::EngineShutdown));
    }

    #[test]
    fn run_cancel_reason_reads_a_cancel_from_the_store_and_sets_the_token() {
        use crate::cancellation_reason::CancellationReason as R;
        let cp = Arc::new(crate::test_helpers::CountingPersistence::new());
        let run_id = create_test_run(cp.as_ref(), None);
        let state = crate::test_helpers::make_test_execution_state(cp.clone(), run_id);
        cp.set_cancelled(true);
        assert_eq!(run_cancel_reason(&state), Some(R::UserRequested(None)));
        assert_eq!(state.cancellation.reason(), Some(R::UserRequested(None)));
    }

    #[test]
    fn run_cancel_reason_sees_a_cancelled_ancestor() {
        use crate::cancellation_reason::CancellationReason as R;
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::status::WorkflowRunStatus;
        let p = Arc::new(InMemoryWorkflowPersistence::new());
        let root = create_test_run(p.as_ref(), None);
        let middle = create_test_run(p.as_ref(), Some(root.clone()));
        let leaf = create_test_run(p.as_ref(), Some(middle));
        let state = crate::test_helpers::make_test_execution_state(p.clone(), leaf);
        assert_eq!(run_cancel_reason(&state), None);
        let write = p
            .update_run_status(
                &root,
                WorkflowRunStatus::Cancelling,
                None,
                None,
                chrono::Utc::now(),
            )
            .unwrap();
        assert_eq!(write, RunStatusWrite::Applied);
        assert_eq!(run_cancel_reason(&state), Some(R::UserRequested(None)));
        assert!(state.cancellation.is_cancelled());
    }

    #[test]
    fn run_cancel_reason_ignores_an_ancestor_past_max_hops() {
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::status::WorkflowRunStatus;
        let p = InMemoryWorkflowPersistence::new();
        let root = create_test_run(&p, None);
        let child = create_test_run(&p, Some(root.clone()));
        let write = p
            .update_run_status(
                &root,
                WorkflowRunStatus::Cancelling,
                None,
                None,
                chrono::Utc::now(),
            )
            .unwrap();
        assert_eq!(write, RunStatusWrite::Applied);
        assert!(!run_cancelled_in_store(&p, &child, 0));
        assert!(run_cancelled_in_store(&p, &child, 1));
    }

    #[test]
    fn run_cancel_reason_treats_a_store_error_as_not_cancelled() {
        let cp = Arc::new(crate::test_helpers::CountingPersistence::new());
        let run_id = create_test_run(cp.as_ref(), None);
        let state = crate::test_helpers::make_test_execution_state(cp.clone(), run_id);
        cp.set_cancelled(true);
        cp.set_cancel_reads_failing(true);
        assert_eq!(run_cancel_reason(&state), None);
        assert!(!state.cancellation.is_cancelled());
    }

    #[test]
    fn build_action_params_no_claude_action_params_when_max_turns_none() {
        let params = make_test_params(None);
        assert!(params.extensions.get::<ClaudeActionParams>().is_none());
    }

    #[test]
    fn turn_limit_streak_stops_on_the_second_stop_in_a_row() {
        let stop = StepFailureCause::TurnLimit { turns: 3, limit: 3 };
        let mut streak = TurnLimitStreak::default();
        assert!(!streak.observe("s", Some(&stop), 2));
        assert!(streak.observe("s", Some(&stop), 1));
    }

    #[test]
    fn turn_limit_streak_starts_again_after_another_failure_or_a_reset() {
        let stop = StepFailureCause::TurnLimit { turns: 3, limit: 3 };
        let mut streak = TurnLimitStreak::default();
        assert!(!streak.observe("s", Some(&stop), 2));
        assert!(!streak.observe("s", None, 1));
        assert!(!streak.observe("s", Some(&stop), 0));
        streak.reset();
        assert!(!streak.observe("s", Some(&stop), 0));
        assert!(TurnLimitStreak::new(true).observe("s", Some(&stop), 0));
    }

    #[test]
    fn an_engine_error_gives_its_failure_cause_only_for_step_failed() {
        let cause = StepFailureCause::TurnLimit { turns: 2, limit: 2 };
        let failed = EngineError::StepFailed {
            message: "m".into(),
            cause: cause.clone(),
        };
        assert_eq!(failed.failure_cause(), Some(&cause));
        assert_eq!(EngineError::Workflow("m".into()).failure_cause(), None);
    }
}
