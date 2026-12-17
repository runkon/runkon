//! Step 1 of a poll: reap expired places, expired claims and dead runs.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::types::WorkflowRun;
use runkon_pool::{Holder, Place};
use serde::de::DeserializeOwned;

use super::{
    flow_err, item_place, lease_ran_out, own_resource_wait, pool_err, PollReport, Runner,
};
use crate::claim::ClaimEnd;
use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::host::{Admission, QueueHost, ResumeReason, RunResume};
use crate::item::StoredItem;
use crate::park::ParkReason;
use crate::state::PhaseState;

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
                    if let Err(e) = self.rejoin_suspended(&place, now) {
                        tracing::warn!(
                            "runner: could not put run {} back in line for pool {}: {e}",
                            place.holder.id(),
                            place.pool
                        );
                    }
                }
            }
            Err(e) => tracing::warn!("runner: could not reap expired places: {e}"),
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

    /// A place granted to a suspended run ran out before the run took it (its resume never
    /// started): put the run back in line, so it is granted again.
    fn rejoin_suspended(&self, place: &Place, now: DateTime<Utc>) -> Result<(), QueueError> {
        let Holder::Run { run_id, .. } = &place.holder else {
            return Ok(());
        };
        let Some(run) = self.get_run(run_id)? else {
            return Ok(());
        };
        let Some((_, pool, step)) = own_resource_wait(&run) else {
            return Ok(());
        };
        if pool != place.pool || (run.owner_token.is_some() && !lease_ran_out(&run, now)) {
            return Ok(());
        }
        let root = self.root_of(run_id)?;
        let item = self.item_of_root(&root)?;
        let priority = item.as_ref().map_or(0, |i| i.position);
        let holder = Holder::run(run_id.clone(), step);
        if self
            .stores
            .pools
            .join(&pool, &holder, priority, now)
            .map_err(pool_err)?
        {
            self.notify(vec![QueueEvent::PoolWaiting {
                pool,
                holder,
                item: item.map(|i| i.id),
            }]);
        }
        Ok(())
    }

    /// Find the runs whose engine died, mark them `needs_resume`, and resume each run
    /// tree's root, up to `max_resumes` times.
    fn reap_dead_runs(&self, now: DateTime<Utc>, report: &mut PollReport) -> Result<(), QueueError> {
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
        for (root, dead) in trees {
            if let Err(e) = self.handle_dead_tree(&root, &dead, now, report) {
                tracing::warn!("runner: could not resume dead run {root}: {e}");
            }
        }
        Ok(())
    }

    fn handle_dead_tree(
        &self,
        root: &str,
        dead: &[WorkflowRun],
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
                    .update_run_status(
                        &run.id,
                        WorkflowRunStatus::NeedsResume,
                        None,
                        None,
                        now,
                    )
                    .map_err(flow_err)?;
            }
        }

        let item = self.item_of_root(root)?;
        let def = match &item {
            Some(item) => match &item.phase {
                PhaseState::InPhase { name, .. } => Some(self.phase_def(name)?),
                _ => None,
            },
            None => None,
        };
        let agent_pool = def
            .as_ref()
            .filter(|d| d.runs_agents)
            .map(|d| d.pool.clone());

        let resumes = self.stores.runner.run_resumes(root)?;
        if resumes >= self.config.max_resumes {
            return self.give_up(root, dead, item, def.map(|d| d.name), resumes, now, report);
        }

        // Admission: a dead run of an agent-running phase resumes only when its pool isn't
        // held; it stays `needs_resume` until then.
        if let Some(pool) = &agent_pool {
            if self.hold_active(pool, now) {
                return Ok(());
            }
            if let Some(item) = &item {
                if let Admission::Held { until, reason } =
                    self.host.admit(&self.decode(item)?, pool, now)?
                {
                    self.set_hold(pool, until, reason);
                    return Ok(());
                }
            }
        }

        let count = self.stores.runner.record_resume(root, now)?;
        let resume = RunResume {
            reason: ResumeReason::Died,
            pool_priority: item.as_ref().map_or(0, |i| i.position),
            agent_pool,
            start_place: None,
        };
        tracing::info!(
            "runner: resuming run {root} after its engine died (resume {count} of at most {})",
            self.config.max_resumes
        );
        self.mark_started(root, now);
        for run in dead {
            self.mark_started(&run.id, now);
        }
        self.host.resume_run(root, &resume)?;
        report.resumed_dead.push(root.to_string());
        self.notify(vec![QueueEvent::RunResumed {
            run_id: root.to_string(),
            reason: ResumeReason::Died,
            item: item.map(|i| i.id),
        }]);
        Ok(())
    }

    /// The run tree died more often than `max_resumes`: fail it, and park its item with
    /// [`ParkReason::RunDied`].
    #[allow(clippy::too_many_arguments)]
    fn give_up(
        &self,
        root: &str,
        dead: &[WorkflowRun],
        item: Option<StoredItem>,
        phase: Option<crate::phase::PhaseName>,
        resumes: u32,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<(), QueueError> {
        let message = format!(
            "the run's engine died after {resumes} resume(s); the queue runner stopped \
             resuming it"
        );
        tracing::warn!("runner: run {root}: {message}");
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

        let (Some(item), Some(phase)) = (item, phase) else {
            return Ok(());
        };
        let def = self.phase_def(&phase)?;
        let reason = ParkReason::RunDied {
            phase,
            run_id: root.to_string(),
            resumes,
        };
        let parked = self.update_item(&item, now, |it| it.park(reason.clone(), now))?;
        if !def.runs_agents {
            let statuses = self.stores.pools.status().map_err(pool_err)?;
            if let Some(place) = item_place(&statuses, &def.pool, &item.id) {
                let _ = self.stores.pools.release(&place).map_err(pool_err)?;
            }
        }
        if let Some(claim) = parked.as_ref().and_then(|i| i.claim.clone()) {
            if let Some(ended) = self
                .stores
                .queue
                .end_claim(&claim, ClaimEnd::Failed { why: message }, now)?
                .applied()
            {
                self.notify(ended.events());
            }
        }
        Ok(())
    }
}
