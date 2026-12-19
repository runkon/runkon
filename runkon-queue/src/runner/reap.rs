//! Step 1 of a poll: reap expired places, expired claims and dead runs.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::types::WorkflowRun;
use runkon_pool::{Holder, PoolKey};
use serde::de::DeserializeOwned;

use super::{
    flow_err, is_waiting, item_of_root, lease_ran_out, own_resource_wait, pool_err, PollReport,
    Runner,
};
use crate::claim::ClaimEnd;
use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::host::{QueueHost, ResumeReason, RunResume};
use crate::item::StoredItem;
use crate::park::ParkReason;
use crate::phase::PhaseDef;

/// The statuses a run whose engine died may be found in.
const LIVE_STATUSES: [WorkflowRunStatus; 4] = [
    WorkflowRunStatus::Pending,
    WorkflowRunStatus::Running,
    WorkflowRunStatus::Waiting,
    WorkflowRunStatus::NeedsResume,
];

impl<P, H> Runner<P, H>
where
    P: DeserializeOwned,
    H: QueueHost<P>,
{
    /// Reap expired places, expired claims and dead runs. Each failure is logged.
    pub(super) fn reap(&self, now: DateTime<Utc>, report: &mut PollReport) {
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

        if let Err(e) = self.rejoin_orphans(now) {
            tracing::warn!("runner: could not look for runs out of line: {e}");
        }

        match self.stores.queue.reap_expired_claims(now) {
            Ok(ended) => {
                for claim in ended {
                    report.reaped_claims += 1;
                    self.notify(claim.events());
                }
            }
            Err(e) => tracing::warn!("runner: could not reap expired claims: {e}"),
        }

        if let Err(e) = self.reap_dead_runs(now, report) {
            tracing::warn!("runner: could not look for dead runs: {e}");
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
        let runs = self
            .stores
            .runs
            .list_active_runs(&LIVE_STATUSES)
            .map_err(flow_err)?;
        // Dead runs by the root of their run tree: one resume per tree.
        let mut trees: BTreeMap<String, Vec<WorkflowRun>> = BTreeMap::new();
        for run in runs {
            let dead = match run.status {
                // Left by this runner or another one, or by the host: resumable once no
                // engine holds it, unless this runner just resumed it and its new engine
                // hasn't taken it yet.
                WorkflowRunStatus::NeedsResume => {
                    (run.owner_token.is_none() || lease_ran_out(&run, now))
                        && !self.recently_started(&run.id, now)
                }
                // A run with an owner whose lease ran out: its engine died. (A suspended
                // run, or one not started yet, has no owner.)
                _ => run.owner_token.is_some() && lease_ran_out(&run, now),
            };
            if dead {
                let root = self.root_of(&run.id)?;
                trees.entry(root).or_default().push(run);
            }
        }
        if trees.is_empty() {
            return Ok(());
        }
        let items = self.stores.queue.list_open()?;
        for (root, dead) in trees {
            let item = item_of_root(&items, &root);
            if let Err(e) = self.handle_dead_tree(&root, &dead, item, now, report) {
                tracing::warn!("runner: could not resume dead run {root}: {e}");
            }
        }
        Ok(())
    }

    fn handle_dead_tree(
        &self,
        root: &str,
        dead: &[WorkflowRun],
        item: Option<&StoredItem>,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<(), QueueError> {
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

        let def = match item {
            Some(item) => self.phase_def_of(item)?,
            None => None,
        };

        let resumes = self.stores.runner.run_resumes(root)?;
        if resumes >= self.config.max_resumes {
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

        let count = self.stores.runner.record_resume(root, now)?;
        let resume = RunResume::new(
            ResumeReason::Died,
            item.map_or(0, |i| i.position),
            agent_pool,
        );
        tracing::info!(
            "runner: resuming run {root} after its engine died (resume {count} of at most {})",
            self.config.max_resumes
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
