//! Step 2 of a poll: put ready items in line, then grant free places in queue order.

use chrono::{DateTime, Utc};
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::types::WaitingOn;
use runkon_pool::{Holder, Place, PoolKey, PoolStatus};
use serde::de::DeserializeOwned;

use super::{item_place, pool_err, Next, PollReport, Runner};
use crate::after::{after_status, AfterStatus};
use crate::claim::{claim_with_admission, Claim, ClaimEnd, ClaimOutcome, ClaimRefusal};
use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::host::{Admission, QueueHost, ResumeReason, RunResume, RunStart};
use crate::item::{ItemId, ItemRef, StoredItem};
use crate::phase::PhaseDef;
use crate::state::{PhaseState, PhaseStep};
use crate::wait::BlockerStatus;

/// How a phase's run gets going: a new run, or a person's resume of an earlier one.
enum Launch {
    Start(RunStart),
    Resume(RunResume),
}

impl<P, H> Runner<P, H>
where
    P: DeserializeOwned,
    H: QueueHost<P>,
{
    /// Put ready items in line, then grant each pool's free places to the holders next in
    /// line. Each failure is logged.
    pub(super) fn grant(&self, now: DateTime<Utc>, report: &mut PollReport) {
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

        // Items that already hold their phase's place (a start interrupted before the run
        // was recorded) start without waiting for a free place.
        let mut held_starts: Vec<(StoredItem, PhaseDef, Place)> = Vec::new();
        for item in items {
            match self.line_up(item, &statuses, now) {
                Ok(Some(start)) => held_starts.push(start),
                Ok(None) => {}
                Err(e) => tracing::warn!("runner: could not put an item in line: {e}"),
            }
        }
        for (item, def, place) in held_starts {
            if let Err(e) = self.start_phase(&item, &def, Some(place), now, report) {
                tracing::warn!(
                    "runner: could not start item {}'s phase {}: {e}",
                    item.id,
                    def.name
                );
            }
        }

        let statuses = match self.stores.pools.status() {
            Ok(statuses) => statuses,
            Err(e) => {
                tracing::warn!("runner: could not read the pools: {e}");
                return;
            }
        };
        for status in statuses {
            let taken = u32::try_from(status.places.len()).unwrap_or(u32::MAX);
            if status.capacity <= taken || status.waiters.is_empty() {
                continue;
            }
            if self.hold_active(&status.pool, now) {
                continue;
            }
            if let Err(e) = self.grant_pool(&status, now, report) {
                tracing::warn!(
                    "runner: could not grant places in pool {}: {e}",
                    status.pool
                );
            }
        }
    }

    /// Bring a pending item, or one whose phase is done, into its next phase; then put an
    /// item waiting to start a phase in its pool's line when nothing holds it back, or take
    /// it out of line when something does. Returns the item, its phase and its place when
    /// it already holds the place.
    fn line_up(
        &self,
        item: StoredItem,
        statuses: &[PoolStatus],
        now: DateTime<Utc>,
    ) -> Result<Option<(StoredItem, PhaseDef, Place)>, QueueError> {
        if item.is_done() || item.is_parked() {
            return Ok(None);
        }
        let item = match &item.phase {
            PhaseState::Pending
            | PhaseState::InPhase {
                step: PhaseStep::Done,
                ..
            } => match self.update_item(&item, now, |it| it.advance(now))? {
                Some(item) => item,
                None => return Ok(None),
            },
            _ => item,
        };
        let PhaseState::InPhase {
            name,
            step: PhaseStep::Waiting,
            ..
        } = &item.phase
        else {
            return Ok(None);
        };
        let def = self.phase_def(name)?;
        let holder = Holder::queue_item(item.id.to_string(), name.as_str());

        let claimed_by_other = item
            .claim
            .as_ref()
            .is_some_and(|c| c.claimant != self.claimant() && c.lease_until >= now);
        if claimed_by_other || !self.ready(&item, now)? {
            self.stores
                .pools
                .cancel_wait(&def.pool, &holder)
                .map_err(pool_err)?;
            return Ok(None);
        }
        if let Some(place) = item_place(statuses, &def.pool, &item.id) {
            return Ok(Some((item, def, place)));
        }
        if self
            .stores
            .pools
            .join(&def.pool, &holder, item.position, now)
            .map_err(pool_err)?
        {
            self.notify(vec![QueueEvent::PoolWaiting {
                pool: def.pool.clone(),
                holder,
                item: Some(item.id),
            }]);
        }
        Ok(None)
    }

    /// Whether nothing holds `item` back: every blocker done, and no `after` hold. An
    /// `after` hold whose other item is done is released (applying its retry option), and
    /// one that ended parks the item; either way the item is looked at again next poll.
    fn ready(&self, item: &StoredItem, now: DateTime<Utc>) -> Result<bool, QueueError> {
        for blocker in &item.depends_on {
            let done = match blocker {
                // An item that left the queue no longer blocks.
                ItemRef::Item(id) => self
                    .stores
                    .queue
                    .get(id)?
                    .is_none_or(|other| other.is_done()),
                ItemRef::External { .. } => matches!(
                    self.host.blocker(&self.decode(item)?, blocker)?,
                    BlockerStatus::Done
                ),
            };
            if !done {
                return Ok(false);
            }
        }
        let Some(after) = &item.after else {
            return Ok(true);
        };
        let other = self.stores.queue.get(&after.item)?;
        match after_status(after, other.as_ref(), now) {
            AfterStatus::Holding => {}
            AfterStatus::Released => {
                self.update_item(item, now, |it| it.release_after(now))?;
            }
            AfterStatus::Ended(end) => {
                self.update_item(item, now, |it| it.end_after(end, now))?;
            }
        }
        Ok(false)
    }

    /// Grant `status`'s free places to the holders next in line, in order, stopping at the
    /// first one that can't be granted so no later holder overtakes it.
    fn grant_pool(
        &self,
        status: &PoolStatus,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<(), QueueError> {
        let holders = self
            .stores
            .pools
            .grantable(&status.pool)
            .map_err(pool_err)?;
        for holder in holders {
            let priority = status
                .waiters
                .iter()
                .find(|w| w.holder.same_as(&holder))
                .map_or(0, |w| w.priority);
            let next = match &holder {
                Holder::Run { run_id, .. } => {
                    self.grant_run(&status.pool, &holder, run_id, priority, now, report)?
                }
                Holder::QueueItem { item_id, phase } => {
                    self.grant_item(&status.pool, &holder, item_id, phase, now, report)?
                }
            };
            if next == Next::StopPool {
                break;
            }
        }
        Ok(())
    }

    /// Grant a suspended run its place and resume its root through the host.
    fn grant_run(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        run_id: &str,
        priority: i64,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<Next, QueueError> {
        let run = self.get_run(run_id)?;
        let waits_here = run.as_ref().is_some_and(|run| {
            run.status == WorkflowRunStatus::Waiting
                && matches!(&run.waiting_on, Some(WaitingOn::Resource { run_id: w, pool: p, .. })
                    if w == run_id && p == pool)
        });
        if !waits_here {
            // Cancelled, resumed by someone else, or gone: it no longer waits here.
            self.stores
                .pools
                .cancel_wait(pool, holder)
                .map_err(pool_err)?;
            return Ok(Next::Continue);
        }
        let root = self.root_of(run_id)?;
        let item = self.item_of_root(&root)?;
        if self.is_agent_pool(pool) {
            let admission = match &item {
                Some(item) => self.host.admit(&self.decode(item)?, pool, now)?,
                None => self.host.admit_run(run_id, pool, now)?,
            };
            if let Admission::Held { until, reason } = admission {
                self.set_hold(pool, until, reason);
                return Ok(Next::StopPool);
            }
        }
        let Some(place) = self
            .stores
            .pools
            .acquire(pool, holder, priority, self.config.place_lease, now)
            .map_err(pool_err)?
        else {
            return Ok(Next::StopPool);
        };
        let agent_pool = match &item {
            Some(item) => match &item.phase {
                PhaseState::InPhase { name, .. } => {
                    let def = self.phase_def(name)?;
                    def.runs_agents.then_some(def.pool)
                }
                _ => None,
            },
            None => None,
        };
        let reason = ResumeReason::Granted { pool: pool.clone() };
        let resume = RunResume {
            reason: reason.clone(),
            pool_priority: priority,
            agent_pool,
            start_place: None,
        };
        self.mark_started(&root, now);
        if let Err(e) = self.host.resume_run(&root, &resume) {
            tracing::warn!("runner: could not resume run {root} for pool {pool}: {e}");
            let _ = self.stores.pools.release(&place).map_err(pool_err)?;
            self.stores
                .pools
                .join(pool, holder, priority, now)
                .map_err(pool_err)?;
            return Ok(Next::Continue);
        }
        report.resumed.push(root.clone());
        let item = item.map(|i| i.id);
        self.notify(vec![
            QueueEvent::PoolGranted {
                pool: pool.clone(),
                holder: holder.clone(),
                item,
            },
            QueueEvent::RunResumed {
                run_id: root,
                reason,
                item,
            },
        ]);
        Ok(Next::Continue)
    }

    /// Start the phase of the item next in line, when it still waits to.
    fn grant_item(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        item_id: &str,
        phase: &str,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<Next, QueueError> {
        let item = match item_id.parse::<ItemId>() {
            Ok(id) => self.stores.queue.get(&id)?,
            Err(_) => None,
        };
        let waiting = item.as_ref().filter(|item| {
            !item.is_parked()
                && matches!(&item.phase, PhaseState::InPhase {
                    name,
                    step: PhaseStep::Waiting,
                    ..
                } if name.as_str() == phase)
        });
        let Some(item) = waiting else {
            self.stores
                .pools
                .cancel_wait(pool, holder)
                .map_err(pool_err)?;
            return Ok(Next::Continue);
        };
        let def = self.phase_def(&phase.into())?;
        self.start_phase(item, &def, None, now, report)
    }

    /// Claim `item` (through the host's admission check), take its place (or use `held`),
    /// and start its phase's run.
    fn start_phase(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        held: Option<Place>,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<Next, QueueError> {
        let holder = Holder::queue_item(item.id.to_string(), def.name.as_str());
        let claimed = claim_with_admission::<P, H, _>(
            self.stores.queue.as_ref(),
            self.host.as_ref(),
            &item.id,
            &self.claimant(),
            self.config.claim_lease,
            now,
        )?;
        if let Some(expired) = &claimed.expired {
            self.notify(expired.events());
        }
        let claim = match claimed.outcome {
            ClaimOutcome::Granted(claim) => claim,
            ClaimOutcome::Refused(ClaimRefusal::NotAdmitted { until, reason }) => {
                self.set_hold(&def.pool, until, reason);
                return Ok(Next::StopPool);
            }
            ClaimOutcome::Refused(refusal) => {
                tracing::info!("runner: item {} can't be claimed: {refusal:?}", item.id);
                self.stores
                    .pools
                    .cancel_wait(&def.pool, &holder)
                    .map_err(pool_err)?;
                return Ok(Next::Continue);
            }
        };
        if claim.since == crate::item::truncate(now) {
            self.notify(vec![QueueEvent::ClaimStarted {
                item: item.id,
                claimant: claim.claimant.clone(),
            }]);
        }

        let granted_now = held.is_none();
        let place = match held {
            Some(place) => place,
            None => match self
                .stores
                .pools
                .acquire(
                    &def.pool,
                    &holder,
                    item.position,
                    self.config.place_lease,
                    now,
                )
                .map_err(pool_err)?
            {
                Some(place) => place,
                None => {
                    // Someone ranks ahead after all: give the claim back, not as an attempt.
                    let _ = self
                        .stores
                        .queue
                        .end_claim(&claim, ClaimEnd::Succeeded, now)?;
                    return Ok(Next::StopPool);
                }
            },
        };
        if granted_now {
            self.notify(vec![QueueEvent::PoolGranted {
                pool: def.pool.clone(),
                holder,
                item: Some(item.id),
            }]);
        }

        match self.launch_phase(&claim, def, &place, now) {
            Ok(run_id) => report.started.push(run_id),
            Err(e) => {
                tracing::warn!(
                    "runner: could not start item {}'s phase {}: {e}",
                    item.id,
                    def.name
                );
                let _ = self.stores.pools.release(&place).map_err(pool_err)?;
                if let Some(ended) = self
                    .stores
                    .queue
                    .end_claim(&claim, ClaimEnd::Failed { why: e.to_string() }, now)?
                    .applied()
                {
                    self.notify(ended.events());
                }
            }
        }
        Ok(Next::Continue)
    }

    /// Create (or, for a person's resume, pick) the phase's run, record it on the item,
    /// then start it through the host. An error before the item records the run undoes
    /// the start (the caller releases the place and fails the claim); once recorded, a
    /// failed start is logged and the run is started again after `start_grace`.
    fn launch_phase(
        &self,
        claim: &Claim,
        def: &PhaseDef,
        place: &Place,
        now: DateTime<Utc>,
    ) -> Result<String, QueueError> {
        let stored = self
            .stores
            .queue
            .get(&claim.item)?
            .ok_or(QueueError::NotFound(claim.item))?;
        let item = self.decode(&stored)?;
        let resume_from = match &stored.phase {
            PhaseState::InPhase { resume, .. } => resume.clone(),
            _ => None,
        };
        let start_place = def.runs_agents.then(|| place.clone());
        let agent_pool = def.runs_agents.then(|| def.pool.clone());

        let extra = self.host.prepare(&item, def)?;
        let (run_id, start) = match resume_from {
            Some(from) => (
                from.run_id,
                Launch::Resume(RunResume {
                    reason: ResumeReason::Retried { step: from.step },
                    pool_priority: stored.position,
                    agent_pool,
                    start_place,
                }),
            ),
            None => {
                let mut launch = self.host.launch(&item, def)?;
                launch.inputs.extend(extra);
                let run_id = self.host.create_run(&item, def, &launch)?;
                (
                    run_id,
                    Launch::Start(RunStart {
                        launch,
                        start_place,
                        agent_pool,
                        pool_priority: stored.position,
                    }),
                )
            }
        };

        // Record the run before any process exists, so a crash from here on leaves a run
        // the runner finds again, never a second run for the phase.
        let recorded =
            self.update_item(&stored, now, |it| it.phase_started(run_id.clone(), now))?;
        if recorded.is_none() {
            return Err(QueueError::backend(format!(
                "item {} changed while its phase {} started",
                claim.item, def.name
            )));
        }
        if self
            .stores
            .queue
            .attach_run(claim, &run_id, now)?
            .is_stale()
        {
            tracing::warn!(
                "runner: item {}'s claim ended before run {run_id} was attached",
                claim.item
            );
        }

        self.mark_started(&run_id, now);
        match start {
            Launch::Start(start) => {
                if let Err(e) = self.host.start_run(&item, def, &run_id, &start) {
                    tracing::warn!(
                        "runner: starting run {run_id} failed: {e}; it is started again after \
                         the start grace"
                    );
                }
            }
            Launch::Resume(resume) => {
                self.mark_reopening(&run_id, now);
                match self.host.resume_run(&run_id, &resume) {
                    Ok(()) => self.notify(vec![QueueEvent::RunResumed {
                        run_id: run_id.clone(),
                        reason: resume.reason.clone(),
                        item: Some(claim.item),
                    }]),
                    Err(e) => tracing::warn!("runner: resuming run {run_id} failed: {e}"),
                }
            }
        }
        Ok(run_id)
    }
}
