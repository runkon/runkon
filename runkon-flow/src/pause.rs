//! Pausing a run tree at its next step, and pausing at once a tree no engine holds.
//!
//! A person asks for a pause with
//! [`RunStore::request_pause`](crate::traits::persistence::RunStore::request_pause) on the
//! root of a run tree. The request holds for every run of the tree. The engine reads it at
//! each step boundary, at each poll of a waiting gate, before a retry and between the
//! branches of `parallel` and the items of `foreach`. It never stops a step that is
//! running. When it sees the request it starts nothing more and unwinds with
//! [`EngineError::Suspended`] of kind [`SuspensionKind::Paused`]: the run is left
//! `waiting` on [`WaitingOn::Paused`], its places and lease are given back, and
//! `EngineEvent::RunPaused` is emitted. The `always` block is never paused: once the body
//! has ended the run ends, and its terminal status write clears the request.
//!
//! A tree no engine holds (suspended on a pool, waiting at a gate with no engine, or whose
//! engine died) is paused by [`pause_now`].
//!
//! `FlowEngine::resume` of a paused root clears the request and goes on from the step it
//! paused before; finished steps aren't run again, and a gate it waited at reuses its row,
//! so an answer given while it was paused is honoured.

use chrono::{DateTime, Utc};
use runkon_pool::{Fenced, Holder, PoolStore};

use crate::engine::ExecutionState;
use crate::engine_error::{EngineError, Result};
use crate::status::WorkflowRunStatus;
use crate::traits::persistence::{walk_descendants, WorkflowPersistence};
use crate::types::{PauseRequest, RunSuspension, SuspensionKind, WaitingOn, WorkflowRun};

/// The lease [`pause_now`] holds on a run while it pauses it, in seconds.
const PAUSE_LEASE_SECS: i64 = 30;

/// The pause check at a boundary before `step`: `Err(Suspended)` of the pause kind when a
/// pause was asked for the run's tree. Not throttled, so a pause never lets the next step
/// start. Does nothing in the `always` block (and in a child run started from it). A failed
/// read is logged and read as no request, as the cancel check does.
pub(crate) fn check_pause(state: &mut ExecutionState, step: &str) -> Result<()> {
    if state.pools.never_suspend() {
        return Ok(());
    }
    let before = format!("step '{step}'");
    match read_pause(state.persistence.as_ref(), &state.workflow_run_id, &before) {
        Some(pause) => Err(crate::pools::pause_suspension(state, step, &pause)),
        None => Ok(()),
    }
}

/// [`check_pause`] for a loop that has work running side by side (`parallel`, `foreach`):
/// the pause suspension to return once the running work has finished, or `None`.
pub(crate) fn pause_seen(state: &mut ExecutionState, step: &str) -> Option<RunSuspension> {
    match check_pause(state, step) {
        Err(EngineError::Suspended(s)) => Some(s),
        _ => None,
    }
}

/// The pause a pool suspension becomes when the run's tree has a pause request: the same
/// run and step, of the pause kind. The run then leaves the pool's line, so a paused run
/// waits in no pool's line. `None` when the suspension is a pause already, or there is no
/// request.
pub(crate) fn pause_instead(
    state: &mut ExecutionState,
    suspension: &RunSuspension,
) -> Option<RunSuspension> {
    if suspension.is_paused() || state.pools.never_suspend() {
        return None;
    }
    let pause = match state.persistence.pause_request(&state.workflow_run_id) {
        Ok(pause) => pause?,
        Err(e) => {
            tracing::warn!(
                "run {}: could not check for a pause before suspending: {e}",
                state.workflow_run_id
            );
            return None;
        }
    };
    crate::pools::leave_line(state, suspension);
    tracing::info!(
        "run {}: paused by {} while it waited for a place at step '{}'",
        state.workflow_run_id,
        pause.by,
        suspension.step
    );
    Some(RunSuspension {
        run_id: suspension.run_id.clone(),
        kind: SuspensionKind::Paused {
            by: pause.by,
            reason: pause.reason,
        },
        step: suspension.step.clone(),
        since: chrono::Utc::now().to_rfc3339(),
    })
}

/// Pause at once the runs of the tree under `root` that no engine holds, when the root has
/// a pause request. Returns whether the root is paused afterwards (`waiting` on
/// [`WaitingOn::Paused`]); `false` with no request, or when an engine holds a run of the
/// tree and pauses it itself at its next boundary.
///
/// Each run of the tree that is `running`, `needs_resume` or `waiting` on a wait of its own,
/// leaf first, is
/// taken with a lease of its own, which fails while an engine holds the run. A run whose
/// lease ran out (its engine died) is taken too, and the bump of its generation fences off
/// the dead engine. The run then leaves the line of the pool it waited for and gives back
/// any place granted to it (with `pools`), is set `waiting` on [`WaitingOn::Paused`] before
/// the step it waited at (for a run whose engine died, the last step it recorded), and its
/// lease is released. A run that shows a descendant's wait is left to the ancestor-wait
/// recompute of the store, which shows the descendant's pause on it. A gate's waiting row
/// is left as it is, so the gate can still be answered.
///
/// No engine runs, so no engine event is emitted.
pub fn pause_now(
    runs: &dyn WorkflowPersistence,
    pools: Option<&dyn PoolStore>,
    root: &str,
    now: DateTime<Utc>,
) -> Result<bool> {
    let Some(pause) = runs.pause_request(root)? else {
        return Ok(false);
    };
    let tree = walk_descendants(root, |level| {
        Ok(runs
            .child_runs(level)?
            .into_iter()
            .filter(|r| !r.status.is_terminal())
            .map(|r| r.id)
            .collect())
    })?;
    for run_id in tree.iter().rev() {
        let Some(run) = runs.get_run(run_id)? else {
            continue;
        };
        if !matches!(
            run.status,
            WorkflowRunStatus::Running
                | WorkflowRunStatus::Waiting
                | WorkflowRunStatus::NeedsResume
        ) {
            continue;
        }
        match &run.waiting_on {
            Some(w) if w.is_paused() || w.run_id() != run.id => continue,
            _ => {}
        }
        let token = ulid::Ulid::new().to_string();
        let Some(generation) = runs.acquire_lease(run_id, &token, PAUSE_LEASE_SECS, now)? else {
            continue;
        };
        let step = paused_step(runs, &run)?;
        if let Some(pools) = pools {
            leave_pools(pools, &run, now);
        }
        let wait = WaitingOn::Paused {
            run_id: run.id.clone(),
            by: pause.by.clone(),
            reason: pause.reason.clone(),
            step,
            since: now.to_rfc3339(),
        };
        let set = set_paused(runs, &run, &token, generation, &wait, now);
        if let Err(e) = runs.release_lease(run_id, &token, generation) {
            tracing::warn!("pause: could not release the lease taken on run {run_id}: {e}");
        }
        if !set? {
            tracing::debug!("pause: run {run_id} changed while it was paused; left as it is");
        }
    }
    Ok(runs.get_run(root)?.is_some_and(|r| r.is_paused()))
}

/// For something that resumes a tree by itself: when `root` has a pause request, pause its
/// tree now ([`pause_now`]) and return `true`, so the caller doesn't resume it, paused yet
/// or not (a run of it an engine holds pauses itself). `false` with no request.
pub fn pause_instead_of_resume(
    runs: &dyn WorkflowPersistence,
    pools: Option<&dyn PoolStore>,
    root: &str,
    now: DateTime<Utc>,
) -> Result<bool> {
    if runs.pause_request(root)?.is_none() {
        return Ok(false);
    }
    pause_now(runs, pools, root, now)?;
    Ok(true)
}

/// The pause request on `run_id`'s tree, read before `before`. A failed read is logged and
/// read as no request, as the cancel check does.
pub(crate) fn read_pause(
    persistence: &dyn WorkflowPersistence,
    run_id: &str,
    before: &str,
) -> Option<PauseRequest> {
    match persistence.pause_request(run_id) {
        Ok(pause) => pause,
        Err(e) => {
            tracing::warn!("run {run_id}: could not check for a pause before {before}: {e}");
            None
        }
    }
}

/// Set `run`, whose lease `token` holds at `generation`, `waiting` on `wait`. A run marked
/// `needs_resume` (its engine died) is set `running` first, as its resume would, since only
/// a `pending`, `running` or `waiting` run can be set waiting. Returns whether it changed.
fn set_paused(
    runs: &dyn WorkflowPersistence,
    run: &WorkflowRun,
    token: &str,
    generation: i64,
    wait: &WaitingOn,
    now: DateTime<Utc>,
) -> Result<bool> {
    if run.status == WorkflowRunStatus::NeedsResume {
        let write = runs.update_run_status_fenced(
            &run.id,
            token,
            generation,
            WorkflowRunStatus::Running,
            None,
            None,
            now,
        )?;
        if write != crate::traits::persistence::RunStatusWrite::Applied {
            return Ok(false);
        }
    }
    runs.set_run_waiting(&run.id, token, generation, wait)
}

/// The step a run no engine holds pauses before: the step of its own wait, or, for a run
/// whose engine died, the last step it recorded.
fn paused_step(runs: &dyn WorkflowPersistence, run: &WorkflowRun) -> Result<String> {
    Ok(match &run.waiting_on {
        Some(WaitingOn::Resource { step, .. } | WaitingOn::Paused { step, .. }) => step.clone(),
        Some(WaitingOn::Person(g) | WaitingOn::Automatic(g)) => g.gate_name.clone(),
        None => runs
            .get_steps(&run.id)?
            .into_iter()
            .max_by(|a, b| (&a.started_at, &a.id).cmp(&(&b.started_at, &b.id)))
            .map(|s| s.step_name)
            .unwrap_or_else(|| {
                tracing::warn!("pause: run {} has no recorded step to pause before", run.id);
                String::new()
            }),
    })
}

/// Take `run` out of every pool's line and give back every place granted to it: a paused
/// run waits for no place and holds none. Errors are logged: a waiter row or a place left
/// behind expires with its lease.
fn leave_pools(pools: &dyn PoolStore, run: &WorkflowRun, now: DateTime<Utc>) {
    let statuses = match pools.status(now) {
        Ok(statuses) => statuses,
        Err(e) => {
            tracing::warn!("pause: could not read the pools for run {}: {e}", run.id);
            return;
        }
    };
    let holder = Holder::run(run.id.clone(), "");
    for status in statuses {
        if status.waiters.iter().any(|w| w.holder.same_as(&holder)) {
            if let Err(e) = pools.cancel_wait(&status.pool, &holder) {
                tracing::warn!(
                    "pause: run {} could not leave the waiters of pool {}: {e}",
                    run.id,
                    status.pool
                );
            }
        }
        for place in status.places.iter().filter(|p| p.holder.same_as(&holder)) {
            match pools.release(place) {
                Ok(Fenced::Applied(())) | Ok(Fenced::Stale) => {}
                Err(e) => tracing::warn!(
                    "pause: could not give back run {}'s place in pool {}: {e}",
                    run.id,
                    status.pool
                ),
            }
        }
    }
}
