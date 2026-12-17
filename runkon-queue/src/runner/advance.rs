//! Step 3 of a poll: move items whose phase run ended, report suspensions, renew what
//! running phases hold, and say when the queue is empty.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::types::{WaitingOn, WorkflowRun};
use runkon_pool::{Holder, Place, PoolStatus};
use serde::de::DeserializeOwned;

use super::{flow_err, flow_time, item_place, pool_err, PollReport, Runner};
use crate::claim::ClaimEnd;
use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::host::{QueueHost, RunStart};
use crate::item::StoredItem;
use crate::park::ParkReason;
use crate::phase::PhaseDef;
use crate::state::{PhaseState, PhaseStep};

impl<P, H> Runner<P, H>
where
    P: DeserializeOwned,
    H: QueueHost<P>,
{
    /// Move every item whose phase run ended, report new suspensions, and fire
    /// `queue.empty` once nothing is left. Each failure is logged.
    pub(super) fn advance(&self, now: DateTime<Utc>, report: &mut PollReport) {
        let (items, statuses) = match (self.stores.queue.list(), self.stores.pools.status()) {
            (Ok(items), Ok(statuses)) => (items, statuses),
            (Err(e), _) => {
                tracing::warn!("runner: could not list the queue: {e}");
                return;
            }
            (_, Err(e)) => {
                tracing::warn!("runner: could not read the pools: {e}");
                return;
            }
        };
        for item in items {
            let id = item.id;
            if let Err(e) = self.advance_item(item, &statuses, now, report) {
                tracing::warn!("runner: could not move item {id} on: {e}");
            }
        }
        if let Err(e) = self.report_suspensions() {
            tracing::warn!("runner: could not read the runs that wait for pools: {e}");
        }
        if let Err(e) = self.check_empty() {
            tracing::warn!("runner: could not check whether the queue is empty: {e}");
        }
    }

    fn advance_item(
        &self,
        item: StoredItem,
        statuses: &[PoolStatus],
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<(), QueueError> {
        if item.is_done() || item.is_parked() {
            return Ok(());
        }
        let PhaseState::InPhase {
            name,
            step: step @ (PhaseStep::Running | PhaseStep::Gated { .. }),
            run_id: Some(run_id),
            ..
        } = &item.phase
        else {
            return Ok(());
        };
        let gated = matches!(step, PhaseStep::Gated { .. });
        let run_id = run_id.clone();
        let def = self.phase_def(name)?;
        // A phase that runs agents handed its place to its run; any other keeps it.
        let place = if def.runs_agents {
            None
        } else {
            item_place(statuses, &def.pool, &item.id)
        };

        let Some(run) = self.get_run(&run_id)? else {
            let why = format!("run {run_id} is missing");
            return self.phase_failed(&item, place, why, now, report);
        };
        match run.status {
            WorkflowRunStatus::Completed => {
                return self.phase_completed(&item, place, &run_id, now, report);
            }
            // A run a person's retry resumes is failed or stopped until its new engine
            // reopens it.
            WorkflowRunStatus::Failed | WorkflowRunStatus::Stopped
                if self.reopening(&run_id, now) => {}
            WorkflowRunStatus::Failed | WorkflowRunStatus::Cancelled => {
                let why = run
                    .error
                    .clone()
                    .unwrap_or_else(|| format!("the run {}", run.status));
                return self.phase_failed(&item, place, why, now, report);
            }
            WorkflowRunStatus::Stopped => {
                return self.phase_stopped(&item, &def, place, &run, now);
            }
            WorkflowRunStatus::Waiting => match &run.waiting_on {
                Some(WaitingOn::Person(gate) | WaitingOn::Automatic(gate)) if !gated => {
                    let gate = gate.clone();
                    self.update_item(&item, now, |it| {
                        it.phase_gated(Some(gate.clone()), now)
                    })?;
                }
                // Suspensions are reported for every run, in `report_suspensions`.
                _ => {}
            },
            WorkflowRunStatus::Running
            | WorkflowRunStatus::NeedsResume
            | WorkflowRunStatus::Cancelling => {
                if gated {
                    self.update_item(&item, now, |it| it.phase_resumed(now))?;
                }
            }
            WorkflowRunStatus::Pending => {
                self.restart_if_stuck(&item, &def, &run, statuses, now)?;
            }
        }

        // The phase goes on: keep its claim and the item's place alive.
        if let Some(claim) = &item.claim {
            if self
                .stores
                .queue
                .renew_claim(claim, self.config.claim_lease, now)?
                .is_stale()
            {
                tracing::warn!("runner: item {}'s claim was gone when renewed", item.id);
            }
        }
        if let Some(place) = &place {
            if self
                .stores
                .pools
                .renew(place, self.config.place_lease, now)
                .map_err(pool_err)?
                .is_stale()
            {
                tracing::warn!(
                    "runner: item {}'s place in pool {} was gone",
                    item.id,
                    place.pool
                );
            }
        }
        Ok(())
    }

    /// The phase's run completed: the phase is done and the item moves to its next phase
    /// (or is done); its place and claim are given back.
    fn phase_completed(
        &self,
        item: &StoredItem,
        place: Option<Place>,
        run_id: &str,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<(), QueueError> {
        self.update_item(item, now, |it| {
            let mut events = it.phase_done(now)?;
            events.extend(it.advance(now)?);
            Ok(events)
        })?;
        self.release_place(place)?;
        self.end_claim(item, ClaimEnd::Succeeded, now)?;
        self.stores.runner.clear_resumes(run_id)?;
        report.advanced += 1;
        Ok(())
    }

    /// The phase's run failed or was cancelled: an attempt. At the item's cap the store
    /// parks it; below, the phase waits to run again.
    fn phase_failed(
        &self,
        item: &StoredItem,
        place: Option<Place>,
        why: String,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<(), QueueError> {
        tracing::info!("runner: item {}'s phase run failed: {why}", item.id);
        self.release_place(place)?;
        self.end_claim(item, ClaimEnd::Failed { why }, now)?;
        if let Some(fresh) = self.stores.queue.get(&item.id)? {
            if !fresh.is_parked() && !fresh.is_done() {
                self.update_item(&fresh, now, |it| it.phase_retry(now))?;
            }
        }
        report.advanced += 1;
        Ok(())
    }

    /// A step stopped the phase's run on purpose: a person decides what next.
    fn phase_stopped(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        place: Option<Place>,
        run: &WorkflowRun,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        let reason = ParkReason::NeedsPerson {
            phase: Some(def.name.clone()),
            run_id: Some(run.id.clone()),
            kind: "stopped".to_string(),
            message: run
                .error
                .clone()
                .unwrap_or_else(|| "the run stopped".to_string()),
        };
        self.update_item(item, now, |it| it.park(reason.clone(), now))?;
        self.release_place(place)?;
        // A stop is not a failure: no attempt.
        self.end_claim(item, ClaimEnd::Succeeded, now)
    }

    /// A run the runner started is still `pending` with no engine after `start_grace`
    /// (its start was lost, or the runner crashed before starting it): start it again.
    fn restart_if_stuck(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        run: &WorkflowRun,
        statuses: &[PoolStatus],
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        if run.owner_token.is_some() || self.recently_started(&run.id, now) {
            return Ok(());
        }
        let started = flow_time(&run.started_at);
        if !self.memory().started_at.contains_key(&run.id)
            && started.is_some_and(|t| now - t < self.config.start_grace)
        {
            return Ok(());
        }
        let decoded = self.decode(item)?;
        let extra = self.host.prepare(&decoded, def)?;
        let mut launch = self.host.launch(&decoded, def)?;
        launch.inputs.extend(extra);
        let start = RunStart {
            launch,
            start_place: if def.runs_agents {
                item_place(statuses, &def.pool, &item.id)
            } else {
                None
            },
            agent_pool: def.runs_agents.then(|| def.pool.clone()),
            pool_priority: item.position,
        };
        tracing::info!("runner: run {} is still pending; starting it again", run.id);
        self.mark_started(&run.id, now);
        self.host.start_run(&decoded, def, &run.id, &start)
    }

    /// Report each run that newly suspended on a full pool, once per suspension.
    fn report_suspensions(&self) -> Result<(), QueueError> {
        let runs = self
            .stores
            .runs
            .list_active_runs(&[WorkflowRunStatus::Waiting])
            .map_err(flow_err)?;
        let mut now_waiting = HashSet::new();
        for run in &runs {
            let Some((run_id, pool, step)) = super::own_resource_wait(run) else {
                continue;
            };
            let key = (run_id.clone(), pool.to_string(), step.clone());
            now_waiting.insert(key.clone());
            if !self.memory().suspended_seen.insert(key) {
                continue;
            }
            let root = self.root_of(&run_id)?;
            let item = self.item_of_root(&root)?.map(|i| i.id);
            self.notify(vec![
                QueueEvent::RunSuspended {
                    run_id: run_id.clone(),
                    pool: pool.clone(),
                    step: step.clone(),
                    item,
                },
                QueueEvent::PoolWaiting {
                    pool,
                    holder: Holder::run(run_id, step),
                    item,
                },
            ]);
        }
        self.memory()
            .suspended_seen
            .retain(|key| now_waiting.contains(key));
        Ok(())
    }

    /// Fire `queue.empty` once when every item is done or parked, and again only after
    /// something was left in between.
    fn check_empty(&self) -> Result<(), QueueError> {
        let nothing_left = self
            .stores
            .queue
            .list()?
            .iter()
            .all(|item| item.is_done() || item.is_parked());
        let fire = {
            let mut memory = self.memory();
            let fire = nothing_left && !memory.empty_fired;
            memory.empty_fired = nothing_left;
            fire
        };
        if fire {
            self.notify(vec![QueueEvent::Empty]);
        }
        Ok(())
    }

    fn release_place(&self, place: Option<Place>) -> Result<(), QueueError> {
        if let Some(place) = place {
            if self
                .stores
                .pools
                .release(&place)
                .map_err(pool_err)?
                .is_stale()
            {
                tracing::debug!("runner: a place in pool {} was already gone", place.pool);
            }
        }
        Ok(())
    }

    /// End the item's current claim (as the item was read) with `end`, and deliver the
    /// claim's events.
    fn end_claim(
        &self,
        item: &StoredItem,
        end: ClaimEnd,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        let Some(claim) = &item.claim else {
            return Ok(());
        };
        if let Some(ended) = self.stores.queue.end_claim(claim, end, now)?.applied() {
            self.notify(ended.events());
        }
        Ok(())
    }
}
