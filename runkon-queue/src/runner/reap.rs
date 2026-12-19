//! Step 1 of a poll: reap expired places, expired claims and dead runs.
//!
//! A dead run is resumed through the root of its run tree, unless that root has ended: then
//! the dead run is ended too, and so are the suspended and pending runs under such a root,
//! also when no run of the tree is dead. The tree is resumed once the leases of all its runs
//! have run out, or at most one lease after its first dead run was found. A `cancelling` run
//! that no engine holds is finished as `cancelled`.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::types::{WaitingOn, WorkflowRun};
use runkon_pool::{Holder, PoolKey, PoolStatus};
use serde::de::DeserializeOwned;

use super::renew::Reapable;
use super::{
    flow_err, is_waiting, item_of_root, lease_ran_out, own_resource_wait, parent_of, pool_err,
    PollReport, Runner,
};
use crate::claim::ClaimEnd;
use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::host::{QueueHost, ResumeReason, RunResume};
use crate::item::StoredItem;
use crate::park::ParkReason;
use crate::phase::PhaseDef;
use crate::runner_store::GateDeath;

/// The statuses a run whose engine died may be resumed from. `Cancelling` isn't one: such a
/// run is finished instead ([`finish_cancelling`](Runner::finish_cancelling)).
const LIVE_STATUSES: [WorkflowRunStatus; 4] = [
    WorkflowRunStatus::Pending,
    WorkflowRunStatus::Running,
    WorkflowRunStatus::Waiting,
    WorkflowRunStatus::NeedsResume,
];

/// The runs of one run tree that haven't ended.
#[derive(Default)]
struct RunTree {
    /// The runs whose engine died.
    dead: Vec<WorkflowRun>,
    /// The others, without those being cancelled.
    live: Vec<WorkflowRun>,
    /// Whether an engine still holds a `cancelling` run of the tree.
    cancelling_held: bool,
    /// The root, as read while the runs were grouped. `None` when it was among the listed
    /// runs, so hasn't ended, or is missing.
    root: Option<WorkflowRun>,
}

impl RunTree {
    /// Whether the tree waits at a gate for a person: every run waits, and at least one of
    /// them for a person. A `pending` or `running` run means a step was running, also when
    /// the root shows the wait of another child; a `needs_resume` one means the last resume
    /// didn't bring the whole tree back.
    ///
    /// Judged from the runs, not from `running` step rows: a parent's workflow step is
    /// `running` while its child waits, and a step an earlier death interrupted keeps its
    /// `running` row after the resume.
    fn waits_for_person(&self) -> bool {
        let runs = || self.dead.iter().chain(&self.live);
        runs().all(|run| run.status == WorkflowRunStatus::Waiting) && runs().any(shows_person_wait)
    }

    /// When the last lease still held on one of the live runs runs out, if one is held.
    fn leased_until(&self) -> Option<DateTime<Utc>> {
        self.live
            .iter()
            .filter(|run| run.owner_token.is_some())
            .filter_map(|run| WorkflowRun::parse_stored_time(run.lease_until.as_deref()?))
            .max()
    }

    /// Whether an engine holds any run of the tree that isn't dead.
    fn is_held(&self, now: DateTime<Utc>) -> bool {
        self.cancelling_held || self.live.iter().any(|run| is_held(run, now))
    }
}

/// What the root of a run tree allows for the runs under it that no engine holds.
enum DeadRoot {
    /// It goes on, or is missing: the tree is resumed through it.
    Resume,
    /// Its tree is left alone at this poll.
    Leave,
    /// It ended, so nothing under it goes on.
    Ended(Box<WorkflowRun>),
}

/// Whether an engine holds `run`. One whose lease can't be read counts as held.
pub(super) fn is_held(run: &WorkflowRun, now: DateTime<Utc>) -> bool {
    run.owner_token.is_some() && !lease_ran_out(run, now)
}

/// Whether `run` shows a wait for a person, its own or a descendant's.
fn shows_person_wait(run: &WorkflowRun) -> bool {
    run.waiting_on.as_ref().is_some_and(WaitingOn::is_person)
}

/// The root of `run`'s run tree: an ancestor that is missing is the root. Ancestors are read
/// as [`walk_up`] reads them.
pub(super) fn root_among(
    run: &WorkflowRun,
    listed: &HashMap<&str, &WorkflowRun>,
    read: &mut HashMap<String, Option<WorkflowRun>>,
    lookup: impl FnMut(&str) -> Result<Option<WorkflowRun>, QueueError>,
) -> Result<String, QueueError> {
    walk_up(run, listed, read, lookup, |_| false)
}

/// Go up from `run` through its ancestors, nearest first, until `stop` accepts one or there
/// are no more, and return the last one reached (`run` itself when it has no parent). An
/// ancestor that isn't in `listed` is read with `lookup` and kept in `read`, so it is read
/// once for all the walks that share `read`. The one `stop` accepts isn't read.
fn walk_up(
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

impl<P, H> Runner<P, H>
where
    P: DeserializeOwned,
    H: QueueHost<P>,
{
    /// Reap expired places, expired claims and dead runs. Each failure is logged. Places or
    /// claims that `reapable`, from [`renew_live`](Self::renew_live), holds back stay for a
    /// later poll.
    pub(super) fn reap(&self, now: DateTime<Utc>, reapable: Reapable, report: &mut PollReport) {
        if reapable.places {
            self.reap_places(now, report);
        }
        if let Err(e) = self.rejoin_orphans(now) {
            tracing::warn!("runner: could not look for runs out of line: {e}");
        }
        if reapable.claims {
            self.reap_claims(now, report);
        }
        // First, so a tree whose root is being cancelled isn't looked at as a dead one.
        if let Err(e) = self.finish_cancelling(now) {
            tracing::warn!("runner: could not look for runs being cancelled: {e}");
        }
        if let Err(e) = self.reap_dead_runs(now, report) {
            tracing::warn!("runner: could not look for dead runs: {e}");
        }
    }

    fn reap_places(&self, now: DateTime<Utc>, report: &mut PollReport) {
        match self.stores.pools.reap_expired(now) {
            Ok(places) => {
                for place in places {
                    report.reaped_places += 1;
                    tracing::info!(
                        "runner: reaped {} {:?}'s place in pool {} (its lease ran out)",
                        place.holder.kind(),
                        place.holder.id(),
                        place.pool
                    );
                }
            }
            Err(e) => tracing::warn!("runner: could not reap expired places: {e}"),
        }
    }

    fn reap_claims(&self, now: DateTime<Utc>, report: &mut PollReport) {
        match self.stores.queue.reap_expired_claims(now) {
            Ok(ended) => {
                for claim in ended {
                    report.reaped_claims += 1;
                    self.notify(claim.events());
                }
            }
            Err(e) => tracing::warn!("runner: could not reap expired claims: {e}"),
        }
    }

    /// Put back in line every suspended run that no engine holds and that has neither a
    /// place nor a waiter row: its granted place ran out before it took it, putting it
    /// back failed, or a pause took it out of line. Without this nothing would ever resume
    /// it. A run the pause still holds stays out of line. One that waits for the place its
    /// item gave back at a gate isn't in line itself: `line_up_answered` sees to its item.
    fn rejoin_orphans(&self, now: DateTime<Utc>) -> Result<(), QueueError> {
        let waiting = self
            .stores
            .runs
            .list_active_runs(&[WorkflowRunStatus::Waiting])
            .map_err(flow_err)?;
        let unowned: Vec<_> = waiting
            .iter()
            .filter(|run| run.owner_token.is_none())
            .filter_map(own_resource_wait)
            .collect();
        if unowned.is_empty() {
            return Ok(());
        }
        let Some((items, statuses)) = self.snapshot(now) else {
            return Ok(());
        };
        for (run_id, pool, step) in unowned {
            let holder = Holder::run(run_id.clone(), step);
            let holds_place = statuses
                .iter()
                .filter(|s| s.pool == pool)
                .flat_map(|s| s.places.iter())
                .any(|p| p.holder.same_as(&holder));
            if holds_place || is_waiting(&statuses, &pool, &holder) {
                continue;
            }
            if let Err(e) = self.rejoin(&run_id, &pool, holder, &items, now) {
                tracing::warn!("runner: could not put run {run_id} back in line for {pool}: {e}");
            }
        }
        Ok(())
    }

    fn rejoin(
        &self,
        run_id: &str,
        pool: &PoolKey,
        holder: Holder,
        items: &[StoredItem],
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        let item = item_of_root(items, &self.root_of(run_id)?);
        if item.is_some_and(|item| item.gate_pool() == Some(pool)) {
            return Ok(());
        }
        if self.pause_holds_run(item, now)? {
            return Ok(());
        }
        // Its grant needs the host's answer: the run stays out of line until there is one,
        // rather than join and leave at every poll.
        self.run_agent_pool(item)?;
        let priority = item.map_or(0, |i| i.position);
        if self
            .stores
            .pools
            .join(pool, &holder, priority, now)
            .map_err(pool_err)?
        {
            self.notify(vec![QueueEvent::PoolWaiting {
                pool: pool.clone(),
                holder,
                item: item.map(|i| i.id),
            }]);
        }
        Ok(())
    }

    /// Finish every `cancelling` run that no engine holds: its engine died, or it had none.
    /// One with a live engine is left to finish by itself. A failure on one run is logged.
    fn finish_cancelling(&self, now: DateTime<Utc>) -> Result<(), QueueError> {
        let cancelling = self
            .stores
            .runs
            .list_active_runs(&[WorkflowRunStatus::Cancelling])
            .map_err(flow_err)?;
        for run in cancelling.iter().filter(|run| !is_held(run, now)) {
            if let Err(e) = self.finish_cancelled(run, now) {
                tracing::warn!("runner: could not finish cancelling run {}: {e}", run.id);
            }
        }
        Ok(())
    }

    /// Cancel the runs under `run` that no engine holds, then `run` itself. In that order: a
    /// runner that stops or fails half way finds `run` still `cancelling` at its next poll.
    fn finish_cancelled(&self, run: &WorkflowRun, now: DateTime<Utc>) -> Result<(), QueueError> {
        let runs = self
            .stores
            .runs
            .list_active_runs(&LIVE_STATUSES)
            .map_err(flow_err)?;
        let listed: HashMap<&str, &WorkflowRun> = runs.iter().map(|r| (r.id.as_str(), r)).collect();
        let statuses = self.stores.pools.status(now).map_err(pool_err)?;
        let why = format!("its parent run {} was cancelled", run.id);
        for nested in runs.iter().filter(|r| self.is_abandoned(r, now)) {
            if self.is_under(nested, &run.id, &listed)? {
                self.end_run(
                    &nested.id,
                    WorkflowRunStatus::Cancelled,
                    &why,
                    &LIVE_STATUSES,
                    &statuses,
                    now,
                )?;
            }
        }
        let why = run
            .error
            .as_deref()
            .unwrap_or("the run was cancelled, and no engine was left to finish it");
        self.end_run(
            &run.id,
            WorkflowRunStatus::Cancelled,
            why,
            &[WorkflowRunStatus::Cancelling],
            &statuses,
            now,
        )
    }

    /// Whether nothing goes on with `run`, one that hasn't ended, unless its root is resumed:
    /// its engine died, or it has none (suspended, or not started yet).
    fn is_abandoned(&self, run: &WorkflowRun, now: DateTime<Utc>) -> bool {
        match run.status {
            WorkflowRunStatus::NeedsResume => self.is_dead(run, now),
            _ => !is_held(run, now),
        }
    }

    /// Whether `run` is a nested run that nothing goes on with once its root has ended. A
    /// `pending` one younger than `start_grace` isn't: its engine may be about to take it.
    /// One whose age can't be read counts as old.
    fn is_left_over(&self, run: &WorkflowRun, now: DateTime<Utc>) -> bool {
        if parent_of(run).is_none() || !self.is_abandoned(run, now) {
            return false;
        }
        if run.status != WorkflowRunStatus::Pending {
            return true;
        }
        let young = WorkflowRun::parse_stored_time(&run.started_at)
            .is_some_and(|t| now - t < self.config.start_grace);
        !young && !self.recently_started(&run.id, now)
    }

    /// Whether `run` is nested in `ancestor`, at any depth, reading only the runs between
    /// them that aren't in `listed`.
    fn is_under(
        &self,
        run: &WorkflowRun,
        ancestor: &str,
        listed: &HashMap<&str, &WorkflowRun>,
    ) -> Result<bool, QueueError> {
        let mut under = false;
        walk_up(
            run,
            listed,
            &mut HashMap::new(),
            |id| self.get_run(id),
            |id| {
                under = id == ancestor;
                under
            },
        )?;
        Ok(under)
    }

    /// End `run_id` with `status` and the error `why`, if no engine holds it and it is still
    /// in one of the statuses `from`. Then give back the places it holds and take it out of
    /// every line, as `statuses` shows them; a failure there is logged.
    fn end_run(
        &self,
        run_id: &str,
        status: WorkflowRunStatus,
        why: &str,
        from: &[WorkflowRunStatus],
        statuses: &[PoolStatus],
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        let may_end = |run: &WorkflowRun| from.contains(&run.status);
        if !self.end_unheld(run_id, status.clone(), why, may_end, now)? {
            tracing::debug!("runner: run {run_id} was taken or ended meanwhile; left alone");
            return Ok(());
        }
        tracing::warn!("runner: ended run {run_id} as {status}: {why}");
        let is_run =
            |holder: &Holder| matches!(holder, Holder::Run { run_id: id, .. } if id == run_id);
        for pool in statuses {
            for place in pool.places.iter().filter(|p| is_run(&p.holder)) {
                if let Err(e) = self.release_place(Some(place)) {
                    tracing::warn!(
                        "runner: could not give back run {run_id}'s place in pool {}: {e}",
                        pool.pool
                    );
                }
            }
            for waiter in pool.waiters.iter().filter(|w| is_run(&w.holder)) {
                if let Err(e) = self.stores.pools.cancel_wait(&pool.pool, &waiter.holder) {
                    tracing::warn!(
                        "runner: could not take run {run_id} out of line for pool {}: {e}",
                        pool.pool
                    );
                }
            }
        }
        Ok(())
    }

    /// Find the runs whose engine died, mark them `needs_resume`, and resume each run
    /// tree's root, up to `max_resumes` times. When the root has ended, the runs under it
    /// that no engine holds are ended instead, also in a tree with no dead run.
    fn reap_dead_runs(
        &self,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<(), QueueError> {
        // By the root of their run tree: one resume per tree.
        let (live, dead): (BTreeMap<String, RunTree>, BTreeMap<String, RunTree>) = self
            .run_trees(now)?
            .into_iter()
            .partition(|(_, tree)| tree.dead.is_empty());
        self.memory()
            .lease_waits
            .retain(|root, _| dead.contains_key(root));
        for (root, mut tree) in live {
            if self.lease_lost() {
                return Ok(());
            }
            match self.end_left_over(&mut tree, now) {
                Ok(false) => {}
                Ok(true) => continue,
                Err(e) => {
                    tracing::warn!("runner: could not end the runs left under {root}: {e}");
                    continue;
                }
            }
            if tree.waits_for_person() {
                if let Err(e) = self.back_at_gate(&root, now) {
                    tracing::warn!("runner: could not note that run {root} is at its gate: {e}");
                }
            }
        }
        if dead.is_empty() {
            return Ok(());
        }
        let items = self.stores.queue.list_open()?;
        for (root, tree) in dead {
            if self.lease_lost() {
                return Ok(());
            }
            match self.dead_root(&root, now) {
                Ok(DeadRoot::Resume) => {}
                Ok(DeadRoot::Leave) => continue,
                Ok(DeadRoot::Ended(run)) => {
                    if let Err(e) = self.end_dead_tree(&run, &tree, now) {
                        tracing::warn!("runner: could not end the dead runs under {root}: {e}");
                    }
                    continue;
                }
                Err(e) => {
                    tracing::warn!("runner: could not read the root {root} of a dead run: {e}");
                    continue;
                }
            }
            if self.waits_for_leases(&root, &tree, now) {
                continue;
            }
            let item = item_of_root(&items, &root);
            if let Err(e) = self.handle_dead_tree(&root, &tree, item, now, report) {
                tracing::warn!("runner: could not resume dead run {root}: {e}");
            }
        }
        Ok(())
    }

    /// What to do with a dead run tree, by the status of its root now.
    fn dead_root(&self, root: &str, now: DateTime<Utc>) -> Result<DeadRoot, QueueError> {
        Ok(match self.get_run(root)? {
            Some(run) => self.judge_root(run, now),
            None => DeadRoot::Resume,
        })
    }

    /// What the root `run`, as just read, allows for the runs under it.
    fn judge_root(&self, run: WorkflowRun, now: DateTime<Utc>) -> DeadRoot {
        if run.status == WorkflowRunStatus::Cancelling {
            // Its engine finishes it, or `finish_cancelling` does at a later poll.
            DeadRoot::Leave
        } else if !run.status.is_terminal() {
            DeadRoot::Resume
        } else if self.reopening(&run.id, now) || is_held(&run, now) {
            // A person's retry is bringing it back, or its engine is just letting go.
            DeadRoot::Leave
        } else {
            DeadRoot::Ended(Box::new(run))
        }
    }

    /// End the dead runs of a tree whose `root` has ended, and, once no engine holds any run
    /// of the tree, its suspended and pending ones, which only the root could bring back.
    fn end_dead_tree(
        &self,
        root: &WorkflowRun,
        tree: &RunTree,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        let held = tree.is_held(now);
        let others = tree
            .live
            .iter()
            .filter(|run| !held && self.is_abandoned(run, now));
        let runs: Vec<&WorkflowRun> = tree.dead.iter().chain(others).collect();
        self.end_under(root, &runs, now)
    }

    /// End the suspended and pending runs of a tree with no dead run, when its root has ended
    /// and no engine holds any run of the tree. Returns whether there were any to end. Judged
    /// by the root as read when the runs were grouped, so it costs no other read.
    fn end_left_over(&self, tree: &mut RunTree, now: DateTime<Utc>) -> Result<bool, QueueError> {
        if tree.is_held(now) {
            return Ok(false);
        }
        let Some(root) = tree.root.take() else {
            return Ok(false);
        };
        let DeadRoot::Ended(root) = self.judge_root(root, now) else {
            return Ok(false);
        };
        let runs: Vec<&WorkflowRun> = tree
            .live
            .iter()
            .filter(|run| self.is_left_over(run, now))
            .collect();
        self.end_under(&root, &runs, now)?;
        Ok(!runs.is_empty())
    }

    /// End `runs`, nested in `root`, which has ended, and give back their places and places
    /// in line. No resume is counted and the item isn't touched. A failure on one run is
    /// logged.
    fn end_under(
        &self,
        root: &WorkflowRun,
        runs: &[&WorkflowRun],
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        if runs.is_empty() {
            return Ok(());
        }
        // Under a root a person may still resume, a run stays resumable with it.
        let status = if root.status.is_resumable() {
            WorkflowRunStatus::Failed
        } else {
            WorkflowRunStatus::Cancelled
        };
        let why = format!("its parent run {} had ended ({})", root.id, root.status);
        let statuses = self.stores.pools.status(now).map_err(pool_err)?;
        for run in runs {
            if let Err(e) = self.end_run(
                &run.id,
                status.clone(),
                &why,
                &LIVE_STATUSES,
                &statuses,
                now,
            ) {
                tracing::warn!("runner: could not end run {}: {e}", run.id);
            }
        }
        Ok(())
    }

    /// The runs that haven't ended, by the root of their run tree. Empty, without looking
    /// for roots, when no run is dead, waits for a person or would be left over under an
    /// ended root: there is nothing to do then. An ancestor that isn't among the listed runs
    /// is read once.
    fn run_trees(&self, now: DateTime<Utc>) -> Result<BTreeMap<String, RunTree>, QueueError> {
        let mut statuses = LIVE_STATUSES.to_vec();
        // Only to see which trees an engine still holds, and to find roots through them.
        statuses.push(WorkflowRunStatus::Cancelling);
        let (cancelling, runs): (Vec<WorkflowRun>, Vec<WorkflowRun>) = self
            .stores
            .runs
            .list_active_runs(&statuses)
            .map_err(flow_err)?
            .into_iter()
            .partition(|run| run.status == WorkflowRunStatus::Cancelling);
        let runs: Vec<(WorkflowRun, bool)> = runs
            .into_iter()
            .map(|run| {
                let dead = self.is_dead(&run, now);
                (run, dead)
            })
            .collect();
        let mut trees: BTreeMap<String, RunTree> = BTreeMap::new();
        if !runs
            .iter()
            .any(|(run, dead)| *dead || shows_person_wait(run) || self.is_left_over(run, now))
        {
            return Ok(trees);
        }
        let listed: HashMap<&str, &WorkflowRun> = runs
            .iter()
            .map(|(run, _)| run)
            .chain(&cancelling)
            .map(|run| (run.id.as_str(), run))
            .collect();
        let mut read = HashMap::new();
        let mut root_of =
            |run: &WorkflowRun| root_among(run, &listed, &mut read, |id| self.get_run(id));
        let roots = runs
            .iter()
            .map(|(run, _)| root_of(run))
            .collect::<Result<Vec<_>, _>>()?;
        let cancelling_held = cancelling
            .iter()
            .filter(|run| is_held(run, now))
            .map(root_of)
            .collect::<Result<Vec<_>, _>>()?;
        for ((run, dead), root) in runs.into_iter().zip(roots) {
            let tree = trees.entry(root).or_default();
            if dead {
                tree.dead.push(run);
            } else {
                tree.live.push(run);
            }
        }
        for root in cancelling_held {
            trees.entry(root).or_default().cancelling_held = true;
        }
        for (root, tree) in &mut trees {
            tree.root = read.remove(root).flatten();
        }
        Ok(trees)
    }

    /// Whether the engine of `run`, one that hasn't ended, died.
    fn is_dead(&self, run: &WorkflowRun, now: DateTime<Utc>) -> bool {
        match run.status {
            // Left by this runner or another one, or by the host: resumable once no
            // engine holds it, unless this runner just resumed it and its new engine
            // hasn't taken it yet.
            WorkflowRunStatus::NeedsResume => {
                !is_held(run, now) && !self.recently_started(&run.id, now)
            }
            // A run with an owner whose lease ran out: its engine died. (A suspended
            // run, or one not started yet, has no owner.)
            _ => run.owner_token.is_some() && lease_ran_out(run, now),
        }
    }

    /// A live tree waits at a gate for a person: if it was resumed after a death at one,
    /// that resume brought it back, so it stays uncounted whatever happens next.
    fn back_at_gate(&self, root: &str, now: DateTime<Utc>) -> Result<(), QueueError> {
        if self.stores.runner.gate_death(root)? == Some(GateDeath::Resumed) {
            self.stores.runner.set_gate_death(root, None, now)?;
        }
        Ok(())
    }

    /// Whether to leave a dead tree alone at this poll: another of its runs still has a live
    /// lease. The runs of one process renew their leases at different times, so after it dies
    /// they run out at different polls. Handling the first one alone would resume a root that
    /// still looks held, and count one death twice, or have the parent start a nested run
    /// over that still looks alive.
    ///
    /// Bounded by the leases seen first, in case the other process is alive and renews. The
    /// bound is kept until the tree is resumed ([`handle_dead_tree`](Self::handle_dead_tree))
    /// or no longer dead, so a resume that isn't admitted yet doesn't start another wait.
    fn waits_for_leases(&self, root: &str, tree: &RunTree, now: DateTime<Utc>) -> bool {
        let Some(until) = tree.leased_until() else {
            return false;
        };
        let mut memory = self.memory();
        let bound = *memory.lease_waits.entry(root.to_string()).or_insert(until);
        now <= bound
    }

    /// Mark the tree's dead runs `needs_resume` and resume its root, or give it up when it
    /// used up `max_resumes`.
    ///
    /// A death at a gate for a person isn't counted when the tree is resumed, but at the
    /// next death that finds it never got back to one ([`GateDeath`]).
    ///
    /// A runner that lost its lease counts and resumes nothing: the error says so.
    fn handle_dead_tree(
        &self,
        root: &str,
        tree: &RunTree,
        item: Option<&StoredItem>,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<(), QueueError> {
        let dead = &tree.dead;
        let runner = &self.stores.runner;
        // Stored before any run is marked: marking a run clears its wait and its ancestors'.
        // A stored `Waiting` is kept whatever the runs show now: this death was judged
        // already, by a poll that stopped part way or whose resume wasn't admitted.
        let mut gate_death = runner.gate_death(root)?;
        if gate_death != Some(GateDeath::Waiting) && tree.waits_for_person() {
            runner.set_gate_death(root, Some(GateDeath::Waiting), now)?;
            gate_death = Some(GateDeath::Waiting);
        }

        for run in dead {
            if run.status != WorkflowRunStatus::NeedsResume {
                tracing::warn!(
                    "runner: run {}'s engine died (its lease ran out); marking it needs_resume",
                    run.id
                );
                let _ = self
                    .stores
                    .runs
                    .update_run_status(&run.id, WorkflowRunStatus::NeedsResume, None, None, now)
                    .map_err(flow_err)?;
            }
        }

        // The last resume wasn't counted, and didn't bring the tree back to a gate: count it
        // now, which also clears the gate death.
        if gate_death == Some(GateDeath::Resumed) {
            runner.record_resume(root, now)?;
        }
        let at_gate = gate_death == Some(GateDeath::Waiting);

        let def = match item {
            Some(item) => self.phase_def_of(item)?,
            None => None,
        };

        let resumes = runner.run_resumes(root)?;
        if !at_gate && resumes >= self.config.max_resumes {
            return self.give_up(root, dead, item.zip(def), resumes, now, report);
        }

        // After the cap, so an error from the host can't keep a run from being given up, and
        // before the resume is counted, so it uses none up.
        let agent_pool = match item.zip(def.as_ref()) {
            Some((item, def)) => self.item_agent_pool(item, def)?,
            None => None,
        };
        // Admission: a dead run of an agent-running phase resumes only when its pool
        // admits it; it stays `needs_resume` until then.
        if let Some(pool) = &agent_pool {
            if !self.admit_resume(item, root, pool, now)? {
                return Ok(());
            }
        }

        // The host's answers may have taken long.
        self.check_lease()?;

        // Before the resume, so a runner that stops in between can't resume for free again
        // and again.
        if at_gate {
            runner.set_gate_death(root, Some(GateDeath::Resumed), now)?;
            tracing::info!(
                "runner: resuming run {root}, whose engine died while it waited for a person \
                 (not counted if it gets back to a gate; {resumes} of at most {} resumes \
                 counted)",
                self.config.max_resumes
            );
        } else {
            let count = runner.record_resume(root, now)?;
            tracing::info!(
                "runner: resuming run {root} after its engine died (resume {count} of at most {})",
                self.config.max_resumes
            );
        }
        let resume = RunResume::new(
            ResumeReason::Died,
            item.map_or(0, |i| i.position),
            Self::passed_agent_pool(def.as_ref(), agent_pool),
            item.and_then(StoredItem::gate_place),
        );
        self.mark_started(root, now);
        for run in dead {
            self.mark_started(&run.id, now);
        }
        // The next death gets a wait of its own.
        self.memory().lease_waits.remove(root);
        if let Err(e) = self.host.resume_run(root, &resume) {
            let why = format!("resuming run {root} failed: {e}");
            if let Err(lost) = self.check_lease() {
                tracing::warn!("runner: {why}");
                return Err(lost);
            }
            // Kept on the dead runs, so the park reason can say why resuming gave up.
            for run in dead {
                let _ = self
                    .stores
                    .runs
                    .update_run_status(
                        &run.id,
                        WorkflowRunStatus::NeedsResume,
                        None,
                        Some(&why),
                        now,
                    )
                    .map_err(flow_err)?;
            }
            return Err(e);
        }
        report.resumed_dead.push(root.to_string());
        self.notify(vec![QueueEvent::RunResumed {
            run_id: root.to_string(),
            reason: ResumeReason::Died,
            item: item.map(|i| i.id),
        }]);
        Ok(())
    }

    /// The run tree died more often than `max_resumes`: park its item with
    /// [`ParkReason::RunDied`], then fail it. In that order: a failed run is not looked at
    /// again, so failing it first would lose a park that didn't apply.
    fn give_up(
        &self,
        root: &str,
        dead: &[WorkflowRun],
        item: Option<(&StoredItem, PhaseDef)>,
        resumes: u32,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<(), QueueError> {
        // Only a failed resume leaves an error on a `needs_resume` run.
        let last_error = dead
            .iter()
            .filter(|run| run.status == WorkflowRunStatus::NeedsResume)
            .find_map(|run| run.error.clone());
        let mut message = format!(
            "the run's engine died after {resumes} resume(s); the queue runner stopped \
             resuming it"
        );
        if let Some(error) = &last_error {
            message = format!("{message} (last error: {error})");
        }
        tracing::warn!("runner: run {root}: {message}");

        if let Some((item, def)) = item {
            let reason = ParkReason::RunDied {
                phase: def.name.clone(),
                run_id: root.to_string(),
                resumes,
                last_error,
            };
            let parked = if item.is_parked() {
                item.clone()
            } else {
                match self.update_item(item, now, |it| it.park(reason.clone(), now))? {
                    Some(parked) => parked,
                    // Not applied: the runs stay live, so the next poll tries again.
                    None => return Ok(()),
                }
            };
            if !def.runs_agents {
                let statuses = self.stores.pools.status(now).map_err(pool_err)?;
                self.release_place(self.held_place(item, &def, &statuses).as_ref())?;
                self.leave_gate_line(item)?;
            }
            let why = message.clone();
            self.end_claim(parked.claim.as_ref(), ClaimEnd::Failed { why }, now)?;
        }

        let mut ids: Vec<&str> = dead.iter().map(|r| r.id.as_str()).collect();
        if !ids.contains(&root) {
            ids.push(root);
        }
        for id in ids {
            let _ = self
                .stores
                .runs
                .update_run_status(id, WorkflowRunStatus::Failed, None, Some(&message), now)
                .map_err(flow_err)?;
        }
        report.failed_dead.push(root.to_string());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
    use runkon_flow::traits::persistence::{NewRun, RunStore};

    use super::*;

    fn run_under(parent: Option<&str>) -> WorkflowRun {
        InMemoryWorkflowPersistence::new()
            .create_run(
                NewRun {
                    workflow_name: "w".into(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "cli".into(),
                    definition_snapshot: None,
                    parent_workflow_run_id: parent.map(str::to_string),
                },
                Utc::now(),
            )
            .expect("create")
    }

    /// The root of each of `listed`, and the ids read to find them, from `stored`.
    fn roots(listed: &[&WorkflowRun], stored: &[&WorkflowRun]) -> (Vec<String>, Vec<String>) {
        let by_id: HashMap<&str, &WorkflowRun> =
            listed.iter().map(|run| (run.id.as_str(), *run)).collect();
        let mut read = HashMap::new();
        let mut looked_up = Vec::new();
        let roots = listed
            .iter()
            .map(|run| {
                root_among(run, &by_id, &mut read, |id| {
                    looked_up.push(id.to_string());
                    let run = stored.iter().find(|run| run.id == id);
                    Ok(run.map(|run| (*run).clone()))
                })
                .expect("a root")
            })
            .collect();
        (roots, looked_up)
    }

    #[test]
    fn a_listed_root_is_not_looked_up() {
        let root = run_under(None);
        let child = run_under(Some(&root.id));
        let grandchild = run_under(Some(&child.id));
        let (found, looked_up) = roots(&[&root, &child, &grandchild], &[]);
        assert_eq!(found, vec![root.id.clone(); 3]);
        assert!(looked_up.is_empty());
    }

    #[test]
    fn an_unlisted_ancestor_is_looked_up_once_for_all_runs_under_it() {
        let root = run_under(None);
        let ended = run_under(Some(&root.id));
        let a = run_under(Some(&root.id));
        let b = run_under(Some(&ended.id));
        let c = run_under(Some(&ended.id));
        let (found, looked_up) = roots(&[&a, &b, &c], &[&root, &ended]);
        assert_eq!(found, vec![root.id.clone(); 3]);
        assert_eq!(looked_up, [root.id.clone(), ended.id.clone()]);
    }

    #[test]
    fn a_missing_parent_is_the_root_and_is_looked_up_once() {
        let a = run_under(Some("gone"));
        let b = run_under(Some("gone"));
        let (found, looked_up) = roots(&[&a, &b], &[]);
        assert_eq!(found, ["gone", "gone"]);
        assert_eq!(looked_up, ["gone"]);
    }
}
