//! Finishing a `cancelling` run that no engine holds: ending the runs under it, then the
//! run itself, and giving back their pool places and places in line.
//!
//! The [queue runner](crate::runner) does this at each poll for every `cancelling` run, and
//! a host's own cancel (runkon-ops' `RunOps::cancel`) does it when no runner is live. Both
//! go through [`RunEnder`], so they end runs the same way: by taking the run's lease, so of
//! the ender and an engine about to take the run, only one wins.
//!
//! A run held by a live engine is left alone: its engine sees `cancelling` at its next step
//! boundary or gate poll and ends the run itself. A queued item's own place
//! ([`Holder::QueueItem`]) isn't given back here; the runner gives it back when it next
//! sees the run ended.
//!
//! ```
//! use chrono::Utc;
//! use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
//! use runkon_flow::status::WorkflowRunStatus;
//! use runkon_flow::traits::persistence::{NewRun, RunStore};
//! use runkon_pool::InMemoryPoolStore;
//! use runkon_queue::cancel::{is_held, RunEnder};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let runs = InMemoryWorkflowPersistence::new();
//! let pools = InMemoryPoolStore::new(vec![])?;
//! let now = Utc::now();
//! let new = NewRun {
//!     workflow_name: "build".into(),
//!     parent_run_id: String::new(),
//!     dry_run: false,
//!     trigger: "manual".into(),
//!     definition_snapshot: None,
//!     parent_workflow_run_id: None,
//! };
//! let run = runs.create_run(new, now)?;
//! runs.update_run_status(&run.id, WorkflowRunStatus::Cancelling, None, Some("not needed"), now)?;
//!
//! let run = runs.get_run(&run.id)?.expect("just made");
//! assert!(!is_held(&run, now));
//! let finished = RunEnder::new(&runs, &pools).finish_cancelled(&run, now)?;
//! assert!(finished.ended);
//! assert_eq!(runs.get_run(&run.id)?.expect("kept").status, WorkflowRunStatus::Cancelled);
//! # Ok(())
//! # }
//! ```

use std::collections::hash_map::Entry;
use std::collections::HashMap;

use chrono::{DateTime, Utc};
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::traits::persistence::{RunStatusWrite, WorkflowPersistence};
use runkon_flow::types::{RunSummary, WorkflowRun};
use runkon_pool::{Holder, Place, PoolStatus, PoolStore};

use crate::error::QueueError;

/// The lease an ender takes on a run while it ends it, in seconds.
const END_LEASE_SECS: i64 = 30;

/// The statuses of a run that hasn't ended and isn't being cancelled.
pub(crate) const LIVE_STATUSES: [WorkflowRunStatus; 4] = [
    WorkflowRunStatus::Pending,
    WorkflowRunStatus::Running,
    WorkflowRunStatus::Waiting,
    WorkflowRunStatus::NeedsResume,
];

/// The statuses of a run that hasn't ended: those of a live run, and `cancelling`.
pub const UNENDED_STATUSES: [WorkflowRunStatus; 5] = {
    let [a, b, c, d] = LIVE_STATUSES;
    [a, b, c, d, WorkflowRunStatus::Cancelling]
};

/// What [`RunEnder::finish_cancelled`] did.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CancelFinished {
    /// Whether the run itself was ended as `cancelled`. `false` when an engine took it, or
    /// it left `cancelling`, meanwhile.
    pub ended: bool,
    /// The runs under it that were ended, at any depth.
    pub nested: Vec<String>,
}

/// Never: for an ender that started no runs itself.
fn never_started(_: &str, _: DateTime<Utc>) -> bool {
    false
}

/// Ends runs that no engine holds, over a workflow store and the pool store the engines
/// use. See the [module docs](self).
pub struct RunEnder<'a> {
    runs: &'a dyn WorkflowPersistence,
    pools: &'a dyn PoolStore,
    recently_started: &'a dyn Fn(&str, DateTime<Utc>) -> bool,
}

impl std::fmt::Debug for RunEnder<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunEnder").finish_non_exhaustive()
    }
}

impl<'a> RunEnder<'a> {
    /// An ender over `runs` and `pools`, for a caller that started no runs itself.
    pub fn new(runs: &'a dyn WorkflowPersistence, pools: &'a dyn PoolStore) -> Self {
        Self {
            runs,
            pools,
            recently_started: &never_started,
        }
    }

    /// Say which runs the caller started so recently that their engine may not have taken
    /// them yet: `recently_started(run_id, now)`. A `needs_resume` run it names is not
    /// taken for dead. The queue runner passes its own memory; others need not.
    pub fn with_recently_started(
        mut self,
        recently_started: &'a dyn Fn(&str, DateTime<Utc>) -> bool,
    ) -> Self {
        self.recently_started = recently_started;
        self
    }

    /// Cancel the runs under `run`, a `cancelling` one, that no engine holds, then `run`
    /// itself, and give back their pool places and places in line. In that order: a caller
    /// that stops or fails half way leaves `run` still `cancelling`, for the next one to
    /// finish. The run's error stays the reason the cancel gave.
    ///
    /// `run` is ended only if no engine holds it and it is still `cancelling` once the
    /// ender has its lease. A nested run a live engine holds is left alone.
    pub fn finish_cancelled(
        &self,
        run: &WorkflowRun,
        now: DateTime<Utc>,
    ) -> Result<CancelFinished, QueueError> {
        let runs = self
            .runs
            .list_active_runs(&LIVE_STATUSES)
            .map_err(flow_err)?;
        let listed: HashMap<&str, &WorkflowRun> = runs.iter().map(|r| (r.id.as_str(), r)).collect();
        let statuses = self.pools.status(now).map_err(pool_err)?;
        let why = format!("its parent run {} was cancelled", run.id);
        let mut finished = CancelFinished::default();
        // The ancestors read from the store, once each for all the nested runs.
        let mut read = HashMap::new();
        for nested in runs.iter().filter(|r| self.is_abandoned(r, now)) {
            if self.is_under(nested, &run.id, &listed, &mut read)?
                && self.end_run(
                    &nested.id,
                    WorkflowRunStatus::Cancelled,
                    &why,
                    &LIVE_STATUSES,
                    &statuses,
                    now,
                )?
            {
                finished.nested.push(nested.id.clone());
            }
        }
        let why = run
            .error
            .as_deref()
            .unwrap_or("the run was cancelled, and no engine was left to finish it");
        finished.ended = self.end_run(
            &run.id,
            WorkflowRunStatus::Cancelled,
            why,
            &[WorkflowRunStatus::Cancelling],
            &statuses,
            now,
        )?;
        Ok(finished)
    }

    /// Whether nothing goes on with `run`, one that hasn't ended, unless its root is
    /// resumed: its engine died, or it has none (suspended, or not started yet).
    pub(crate) fn is_abandoned(&self, run: &WorkflowRun, now: DateTime<Utc>) -> bool {
        match run.status {
            WorkflowRunStatus::NeedsResume => self.is_dead(run, now),
            _ => !is_held(run, now),
        }
    }

    /// Whether the engine of `run`, one that hasn't ended, died.
    pub(crate) fn is_dead(&self, run: &WorkflowRun, now: DateTime<Utc>) -> bool {
        match run.status {
            // Left by a runner or by the host: resumable once no engine holds it, unless
            // the caller just resumed it and its new engine hasn't taken it yet.
            WorkflowRunStatus::NeedsResume => {
                !is_held(run, now) && !(self.recently_started)(&run.id, now)
            }
            // A run with an owner whose lease ran out: its engine died. (A suspended
            // run, or one not started yet, has no owner.)
            _ => run.owner_token.is_some() && lease_ran_out(run, now),
        }
    }

    /// Whether `run` is nested in `ancestor`, at any depth, reading only the runs between
    /// them that aren't in `listed`, and keeping them in `read`.
    pub(crate) fn is_under(
        &self,
        run: &WorkflowRun,
        ancestor: &str,
        listed: &HashMap<&str, &WorkflowRun>,
        read: &mut HashMap<String, Option<WorkflowRun>>,
    ) -> Result<bool, QueueError> {
        let mut under = false;
        walk_up(
            run,
            listed,
            read,
            |id| self.runs.get_run(id).map_err(flow_err),
            |id| {
                under = id == ancestor;
                under
            },
        )?;
        Ok(under)
    }

    /// End `run_id` with `status` and the error `why`, if no engine holds it and it is
    /// still in one of the statuses `from`, and return whether it was. Then give back the
    /// places it holds and take it out of every line, as `statuses` shows them; a failure
    /// there is logged.
    pub(crate) fn end_run(
        &self,
        run_id: &str,
        status: WorkflowRunStatus,
        why: &str,
        from: &[WorkflowRunStatus],
        statuses: &[PoolStatus],
        now: DateTime<Utc>,
    ) -> Result<bool, QueueError> {
        let may_end = |run: &WorkflowRun| from.contains(&run.status);
        if !self.end_unheld(run_id, status.clone(), why, may_end, now)? {
            tracing::debug!("run {run_id} was taken or ended meanwhile; left alone");
            return Ok(false);
        }
        tracing::warn!("ended run {run_id} as {status}: {why}");
        let is_run =
            |holder: &Holder| matches!(holder, Holder::Run { run_id: id, .. } if id == run_id);
        for pool in statuses {
            for place in pool.places.iter().filter(|p| is_run(&p.holder)) {
                if let Err(e) = self.release_place(place) {
                    tracing::warn!(
                        "could not give back run {run_id}'s place in pool {}: {e}",
                        pool.pool
                    );
                }
            }
            for waiter in pool.waiters.iter().filter(|w| is_run(&w.holder)) {
                if let Err(e) = self.pools.cancel_wait(&pool.pool, &waiter.holder) {
                    tracing::warn!(
                        "could not take run {run_id} out of line for pool {}: {e}",
                        pool.pool
                    );
                }
            }
        }
        Ok(true)
    }

    /// End `run_id` with `status` and the error `why` if no engine holds it and `may_end`
    /// still says so, and return whether it was. The ender takes the run's lease to do so:
    /// of the ender and an engine about to take the run, or still renewing it, only one
    /// can.
    pub(crate) fn end_unheld(
        &self,
        run_id: &str,
        status: WorkflowRunStatus,
        why: &str,
        may_end: impl Fn(&WorkflowRun) -> bool,
        now: DateTime<Utc>,
    ) -> Result<bool, QueueError> {
        let runs = self.runs;
        let token = ulid::Ulid::new().to_string();
        let Some(generation) = runs
            .acquire_lease(run_id, &token, END_LEASE_SECS, now)
            .map_err(flow_err)?
        else {
            return Ok(false);
        };
        // Read under the lease: an engine may have run it and let go before.
        let ended = runs.get_run(run_id).map_err(flow_err).and_then(|run| {
            if !run.is_some_and(|run| may_end(&run)) {
                return Ok(false);
            }
            let written = runs
                .update_run_status_fenced(run_id, &token, generation, status, None, Some(why), now)
                .map_err(flow_err)?;
            Ok(written == RunStatusWrite::Applied)
        });
        // On an error too: a lease left to run out would make the run look like a dead one.
        if let Err(e) = runs.release_lease(run_id, &token, generation) {
            tracing::warn!("could not release the lease of run {run_id}: {e}");
        }
        ended
    }

    /// Give back `place`; one already gone is fine.
    fn release_place(&self, place: &Place) -> Result<(), QueueError> {
        if self.pools.release(place).map_err(pool_err)?.is_stale() {
            tracing::debug!("a place in pool {} was already gone", place.pool);
        }
        Ok(())
    }
}

/// Whether an engine holds `run`: it has an owner whose lease hasn't run out. One whose
/// lease can't be read counts as held.
pub fn is_held(run: &WorkflowRun, now: DateTime<Utc>) -> bool {
    held(run.owner_token.as_deref(), || lease_ran_out(run, now))
}

/// The root of `run`'s run tree, through `parent_workflow_run_id`: an ancestor that is
/// missing is the root, and a run with no parent is its own root.
pub fn root_of(runs: &dyn WorkflowPersistence, run: &WorkflowRun) -> Result<String, QueueError> {
    root_among(run, &HashMap::new(), &mut HashMap::new(), |id| {
        runs.get_run(id).map_err(flow_err)
    })
}

/// Whether an engine holds the listed `run`, as [`is_held`] says of a run.
pub fn is_summary_held(run: &RunSummary, now: DateTime<Utc>) -> bool {
    held(run.owner_token.as_deref(), || {
        ran_out(run.lease_expired(now), &run.id, run.lease_until.as_deref())
    })
}

/// The rule of a held run: it has an owner, and the owner's lease hasn't run out.
fn held(owner_token: Option<&str>, lease_ran_out: impl FnOnce() -> bool) -> bool {
    owner_token.is_some() && !lease_ran_out()
}

/// Each of `listed` with the root of its run tree, as [`root_of`] finds it. An ancestor
/// that isn't in `listed` is read once, however many of the runs are under it.
pub fn roots_of(
    runs: &dyn WorkflowPersistence,
    listed: Vec<WorkflowRun>,
) -> Result<Vec<(WorkflowRun, String)>, QueueError> {
    let roots = {
        let by_id: HashMap<&str, &WorkflowRun> =
            listed.iter().map(|r| (r.id.as_str(), r)).collect();
        let mut read = HashMap::new();
        listed
            .iter()
            .map(|run| {
                root_among(run, &by_id, &mut read, |id| {
                    runs.get_run(id).map_err(flow_err)
                })
            })
            .collect::<Result<Vec<_>, _>>()?
    };
    Ok(listed.into_iter().zip(roots).collect())
}

/// The root of `run`'s run tree: an ancestor that is missing is the root. Ancestors are
/// read as [`walk_up`] reads them.
pub(crate) fn root_among(
    run: &WorkflowRun,
    listed: &HashMap<&str, &WorkflowRun>,
    read: &mut HashMap<String, Option<WorkflowRun>>,
    lookup: impl FnMut(&str) -> Result<Option<WorkflowRun>, QueueError>,
) -> Result<String, QueueError> {
    walk_up(run, listed, read, lookup, |_| false)
}

/// Go up from `run` through its ancestors, nearest first, until `stop` accepts one or
/// there are no more, and return the last one reached (`run` itself when it has no
/// parent). An ancestor that isn't in `listed` is read with `lookup` and kept in `read`,
/// so it is read once for all the walks that share `read`. The one `stop` accepts isn't
/// read.
pub(crate) fn walk_up(
    run: &WorkflowRun,
    listed: &HashMap<&str, &WorkflowRun>,
    read: &mut HashMap<String, Option<WorkflowRun>>,
    mut lookup: impl FnMut(&str) -> Result<Option<WorkflowRun>, QueueError>,
    mut stop: impl FnMut(&str) -> bool,
) -> Result<String, QueueError> {
    let mut top = run.id.clone();
    let mut parent = parent_of(run).map(str::to_string);
    // A bound, in case a store holds a cycle.
    for _ in 0..64 {
        let Some(id) = parent else {
            break;
        };
        if stop(&id) {
            return Ok(id);
        }
        let found = match listed.get(id.as_str()) {
            Some(run) => Some(*run),
            None => match read.entry(id.clone()) {
                Entry::Occupied(known) => known.into_mut().as_ref(),
                Entry::Vacant(unknown) => {
                    let run = lookup(&id)?;
                    unknown.insert(run).as_ref()
                }
            },
        };
        parent = found.and_then(parent_of).map(str::to_string);
        top = id;
    }
    Ok(top)
}

/// The parent of `run`, if it has one (a parent naming the run itself doesn't count).
pub(crate) fn parent_of(run: &WorkflowRun) -> Option<&str> {
    run.parent_workflow_run_id
        .as_deref()
        .filter(|parent| !parent.is_empty() && *parent != run.id)
}

/// Whether `run`'s lease ran out before `now`. A run with no lease counts as expired; one
/// whose lease can't be read does not, so a live run is never taken for dead.
pub(crate) fn lease_ran_out(run: &WorkflowRun, now: DateTime<Utc>) -> bool {
    ran_out(run.lease_expired(now), &run.id, run.lease_until.as_deref())
}

/// `expired`, or `false` with a warning when the lease of run `id` can't be read.
fn ran_out(expired: Option<bool>, id: &str, lease_until: Option<&str>) -> bool {
    expired.unwrap_or_else(|| {
        tracing::warn!("can't read run {id}'s lease {lease_until:?}; treating it as live");
        false
    })
}

/// A workflow store error as a queue error.
pub(crate) fn flow_err(e: runkon_flow::engine_error::EngineError) -> QueueError {
    QueueError::backend(format!("workflow store: {e}"))
}

/// A pool store error as a queue error.
pub(crate) fn pool_err(e: runkon_pool::PoolError) -> QueueError {
    QueueError::backend_source("pool store", e)
}

#[cfg(test)]
mod tests {
    use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
    use runkon_flow::traits::persistence::{NewRun, RunStore};

    use super::*;

    #[test]
    fn each_listed_run_has_its_root_through_ancestors_not_listed() {
        let runs = InMemoryWorkflowPersistence::new();
        let now = Utc::now();
        let make = |parent: Option<&str>| {
            let new = NewRun {
                workflow_name: "build".into(),
                parent_run_id: String::new(),
                dry_run: false,
                trigger: "manual".into(),
                definition_snapshot: None,
                parent_workflow_run_id: parent.map(str::to_string),
            };
            let id = runs.create_run(new, now).expect("create_run").id;
            runs.get_run(&id).expect("get_run").expect("the run")
        };
        let root = make(None);
        let middle = make(Some(&root.id));
        let leaves = vec![make(Some(&middle.id)), make(Some(&middle.id))];
        let other = make(None);
        let listed = [leaves, vec![other.clone()]].concat();

        let found = roots_of(&runs, listed).expect("roots");
        let found: Vec<&str> = found.iter().map(|(_, root)| root.as_str()).collect();
        assert_eq!(
            found,
            [root.id.as_str(), root.id.as_str(), other.id.as_str()]
        );
    }
}
