//! Whether a queue is busy: for a host that waits for a paused queue to go idle before it
//! does something exclusive.

use chrono::{DateTime, Utc};
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::traits::persistence::WorkflowPersistence;
use runkon_flow::types::WorkflowRun;

use super::{flow_err, lease_ran_out, phase_run};
use crate::error::QueueError;
use crate::store::QueueStore;

/// Whether any item of `queue` that isn't done has a phase run in `runs` that is working
/// at `now`: `pending`, `running` or `cancelling`, or dead and waiting for a resume
/// (`needs_resume`, or an engine whose lease ran out).
///
/// A run waiting at a gate or suspended for a pool place doesn't count: it waits, it
/// doesn't work, so a host waiting for "idle" can go on while it waits. A run that can't
/// be found doesn't count either. It needs no live runner, so a process with no runner
/// in it (a release script) can ask; [`Runner::busy`](crate::Runner::busy) asks it of
/// the runner's stores.
pub fn queue_busy(
    queue: &dyn QueueStore,
    runs: &dyn WorkflowPersistence,
    now: DateTime<Utc>,
) -> Result<bool, QueueError> {
    for item in queue.list()? {
        if item.is_done() {
            continue;
        }
        let Some(run_id) = phase_run(&item) else {
            continue;
        };
        if let Some(run) = runs.get_run(run_id).map_err(flow_err)? {
            if is_working(&run, now) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Whether `run` works at `now`, as [`queue_busy`] counts it.
fn is_working(run: &WorkflowRun, now: DateTime<Utc>) -> bool {
    match run.status {
        WorkflowRunStatus::Pending
        | WorkflowRunStatus::Running
        | WorkflowRunStatus::Cancelling
        | WorkflowRunStatus::NeedsResume => true,
        // At a gate or suspended for a pool: waiting, unless its engine died holding it.
        WorkflowRunStatus::Waiting => run.owner_token.is_some() && lease_ran_out(run, now),
        WorkflowRunStatus::Completed
        | WorkflowRunStatus::Failed
        | WorkflowRunStatus::Cancelled
        | WorkflowRunStatus::Stopped => false,
    }
}
