//! Whether a queue is busy: for a host that waits for a paused queue to go idle before it
//! does something exclusive.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::traits::persistence::WorkflowPersistence;
use runkon_flow::types::WorkflowRun;

use super::{flow_err, lease_ran_out, phase_run};
use crate::error::QueueError;
use crate::item::StoredItem;
use crate::store::QueueStore;

/// Whether any item of `queue` that isn't done has a phase run in `runs` that is working
/// at `now`: `pending`, `running` or `cancelling`, or dead and waiting for a resume
/// (`needs_resume`, or an engine whose lease ran out).
///
/// A run waiting at a gate or suspended for a pool place doesn't count: it waits, it
/// doesn't work, so a host waiting for "idle" can go on while it waits. Under a pause that
/// lets started runs go on ([`PauseAllow::started_runs`](crate::PauseAllow::started_runs)),
/// the runner may resume a suspended run later, so "not busy" doesn't mean the queue stays
/// idle: to rely on that, pause with [`PauseAllow::Nothing`](crate::PauseAllow::Nothing). A run
/// that can't be found doesn't count either. It needs no live runner, so a process with no
/// runner in it (a release script) can ask; [`Runner::busy`](crate::Runner::busy) asks it
/// of the runner's stores.
pub fn queue_busy(
    queue: &dyn QueueStore,
    runs: &dyn WorkflowPersistence,
    now: DateTime<Utc>,
) -> Result<bool, QueueError> {
    queue_busy_in(&queue.list_open()?, runs, now)
}

/// [`queue_busy`] over `items` the caller has already read with
/// [`QueueStore::list_open`], for a caller that needs the items for something else too and
/// so reads them once.
///
/// It reads `runs` once with `list_active_runs`, plus one `get_run` for each item's run
/// that the list left out: a run that ended before the runner moved its item on, or one
/// past a backend's cap on the list.
pub fn queue_busy_in(
    items: &[StoredItem],
    runs: &dyn WorkflowPersistence,
    now: DateTime<Utc>,
) -> Result<bool, QueueError> {
    let run_ids: Vec<&str> = items.iter().filter_map(phase_run).collect();
    if run_ids.is_empty() {
        return Ok(false);
    }
    // One read for every run that could be working.
    let listed = runs
        .list_active_runs(&[
            WorkflowRunStatus::Pending,
            WorkflowRunStatus::Running,
            WorkflowRunStatus::Cancelling,
            WorkflowRunStatus::NeedsResume,
            WorkflowRunStatus::Waiting,
        ])
        .map_err(flow_err)?;
    any_working(
        &run_ids,
        &listed,
        |id| runs.get_run(id).map_err(flow_err),
        now,
    )
}

/// Whether any of `run_ids` works at `now`. A run in `listed` is judged from there; one
/// that isn't is read with `lookup`, since a backend may cap its list (the SQLite one
/// does) and a working run left out of it must still count.
fn any_working(
    run_ids: &[&str],
    listed: &[WorkflowRun],
    mut lookup: impl FnMut(&str) -> Result<Option<WorkflowRun>, QueueError>,
    now: DateTime<Utc>,
) -> Result<bool, QueueError> {
    let listed: HashMap<&str, &WorkflowRun> =
        listed.iter().map(|run| (run.id.as_str(), run)).collect();
    let mut unlisted = Vec::new();
    for &run_id in run_ids {
        match listed.get(run_id) {
            Some(run) if is_working(run, now) => return Ok(true),
            Some(_) => {}
            None => unlisted.push(run_id),
        }
    }
    for run_id in unlisted {
        if lookup(run_id)?.is_some_and(|run| is_working(&run, now)) {
            return Ok(true);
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

#[cfg(test)]
mod tests {
    use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
    use runkon_flow::traits::persistence::{NewRun, RunStore};

    use super::*;

    fn pending_run() -> WorkflowRun {
        InMemoryWorkflowPersistence::new()
            .create_run(
                NewRun {
                    workflow_name: "w".into(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "cli".into(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                Utc::now(),
            )
            .expect("create")
    }

    #[test]
    fn a_working_run_the_list_left_out_still_counts() {
        let run = pending_run();
        let busy = any_working(
            &[run.id.as_str()],
            &[],
            |_| Ok(Some(run.clone())),
            Utc::now(),
        );
        assert!(busy.unwrap());
    }

    #[test]
    fn listed_runs_are_not_looked_up() {
        let mut run = pending_run();
        let lookup =
            |id: &str| -> Result<Option<WorkflowRun>, QueueError> { panic!("looked up {id}") };
        let id = run.id.clone();
        let busy = any_working(&[&id], std::slice::from_ref(&run), lookup, Utc::now());
        assert!(busy.unwrap());
        run.status = WorkflowRunStatus::Waiting;
        let busy = any_working(&[&id], &[run], lookup, Utc::now());
        assert!(!busy.unwrap());
    }
}
