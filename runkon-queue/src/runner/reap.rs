//! Step 1 of a poll: reap expired places, expired claims and dead runs.

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::types::{WaitingOn, WorkflowRun};
use runkon_pool::{Holder, PoolKey};
use serde::de::DeserializeOwned;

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

/// The statuses a run whose engine died may be found in.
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
    /// The others.
    live: Vec<WorkflowRun>,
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
}

/// Whether `run` shows a wait for a person, its own or a descendant's.
fn shows_person_wait(run: &WorkflowRun) -> bool {
    run.waiting_on.as_ref().is_some_and(WaitingOn::is_person)
}

impl<P, H> Runner<P, H>
where
    P: DeserializeOwned,
    H: QueueHost<P>,
{
    /// Reap expired places, expired claims and dead runs. Each failure is logged. `renewed`
    /// says whether [`renew_live`](Self::renew_live) went through the live items; when it
    /// couldn't, places and claims stay for a later poll, since a live item may hold them.
    pub(super) fn reap(&self, now: DateTime<Utc>, renewed: bool, report: &mut PollReport) {
        if renewed {
            self.reap_places(now, report);
        }
        if let Err(e) = self.rejoin_orphans(now) {
            tracing::warn!("runner: could not look for runs out of line: {e}");
        }
        if renewed {
            self.reap_claims(now, report);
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
    /// it. A run the pause still holds stays out of line.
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
        let Some((items, statuses)) = self.snapshot() else {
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

    /// Find the runs whose engine died, mark them `needs_resume`, and resume each run
    /// tree's root, up to `max_resumes` times.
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
        for (root, tree) in &live {
            if tree.waits_for_person() {
                if let Err(e) = self.back_at_gate(root, now) {
                    tracing::warn!("runner: could not note that run {root} is at its gate: {e}");
                }
            }
        }
        if dead.is_empty() {
            return Ok(());
        }
        let items = self.stores.queue.list_open()?;
        for (root, tree) in dead {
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

    /// The runs that haven't ended, by the root of their run tree. Empty, without looking
    /// for roots, when no run is dead or waits for a person: there is nothing to do then.
    fn run_trees(&self, now: DateTime<Utc>) -> Result<BTreeMap<String, RunTree>, QueueError> {
        let runs: Vec<(WorkflowRun, bool)> = self
            .stores
            .runs
            .list_active_runs(&LIVE_STATUSES)
            .map_err(flow_err)?
            .into_iter()
            .map(|run| {
                let dead = self.is_dead(&run, now);
                (run, dead)
            })
            .collect();
        let mut trees: BTreeMap<String, RunTree> = BTreeMap::new();
        if !runs
            .iter()
            .any(|(run, dead)| *dead || shows_person_wait(run))
        {
            return Ok(trees);
        }
        let listed: HashMap<&str, &WorkflowRun> =
            runs.iter().map(|(run, _)| (run.id.as_str(), run)).collect();
        let roots = runs
            .iter()
            .map(|(run, _)| self.root_among(run, &listed))
            .collect::<Result<Vec<_>, _>>()?;
        for ((run, dead), root) in runs.into_iter().zip(roots) {
            let tree = trees.entry(root).or_default();
            if dead {
                tree.dead.push(run);
            } else {
                tree.live.push(run);
            }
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
                (run.owner_token.is_none() || lease_ran_out(run, now))
                    && !self.recently_started(&run.id, now)
            }
            // A run with an owner whose lease ran out: its engine died. (A suspended
            // run, or one not started yet, has no owner.)
            _ => run.owner_token.is_some() && lease_ran_out(run, now),
        }
    }

    /// [`root_of`](Self::root_of) `run`, reading only the ancestors that aren't in `listed`.
    fn root_among(
        &self,
        run: &WorkflowRun,
        listed: &HashMap<&str, &WorkflowRun>,
    ) -> Result<String, QueueError> {
        let mut run = run;
        // A bound, in case a store holds a cycle.
        for _ in 0..64 {
            let Some(parent) = parent_of(run) else {
                break;
            };
            match listed.get(parent) {
                Some(parent) => run = parent,
                None => return self.root_of(parent),
            }
        }
        Ok(run.id.clone())
    }

    /// A live tree waits at a gate for a person: if it was resumed after a death at one,
    /// that resume brought it back, so it stays uncounted whatever happens next.
    fn back_at_gate(&self, root: &str, now: DateTime<Utc>) -> Result<(), QueueError> {
        if self.stores.runner.gate_death(root)? == Some(GateDeath::Resumed) {
            self.stores.runner.set_gate_death(root, None, now)?;
        }
        Ok(())
    }

    /// Whether to leave a dead tree alone at this poll: it waits for a person, and another
    /// of its runs still has a live lease. The runs of one process renew their leases at
    /// different times, so after it dies they run out at different polls; handling the first
    /// one alone would resume a tree that can't be resumed yet, and count that as a failure.
    /// Bounded by the leases seen first, in case the other process is alive and renews.
    fn waits_for_leases(&self, root: &str, tree: &RunTree, now: DateTime<Utc>) -> bool {
        let leased_until = tree.leased_until().filter(|_| tree.waits_for_person());
        let mut memory = self.memory();
        if let Some(until) = leased_until {
            let bound = *memory.lease_waits.entry(root.to_string()).or_insert(until);
            if now <= bound {
                return true;
            }
        }
        memory.lease_waits.remove(root);
        false
    }

    /// Mark the tree's dead runs `needs_resume` and resume its root, or give it up when it
    /// used up `max_resumes`.
    ///
    /// A death at a gate for a person isn't counted when the tree is resumed, but at the
    /// next death that finds it never got back to one ([`GateDeath`]).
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
            agent_pool,
        );
        self.mark_started(root, now);
        for run in dead {
            self.mark_started(&run.id, now);
        }
        if let Err(e) = self.host.resume_run(root, &resume) {
            // Kept on the dead runs, so the park reason can say why resuming gave up.
            let why = format!("resuming run {root} failed: {e}");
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
                let statuses = self.stores.pools.status().map_err(pool_err)?;
                self.release_place(self.held_place(item, &def, &statuses).as_ref())?;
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
