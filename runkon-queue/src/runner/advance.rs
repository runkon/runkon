//! Step 3 of a poll: move items whose phase run ended, report suspensions, renew what
//! running phases hold, and say when the queue is empty.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::types::{GateWait, WaitingOn, WorkflowRun};
use runkon_pool::{Holder, Place, PoolStatus};
use serde::de::DeserializeOwned;

use super::start::{AfterFailure, FailedStart};
use super::{flow_err, item_of_root, live_phase, pool_err, with_causes, PollReport, Runner};
use crate::claim::{Claim, ClaimEnd};
use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::host::{QueueHost, ResumeReason, RunResume, RunStart, RunVerdict};
use crate::item::{ItemId, StoredItem};
use crate::park::{options_without_resume, recommended_options, ParkReason};
use crate::phase::{PhaseDef, PhaseName};
use crate::remember::RememberedOutcome;
use crate::send_back::SendBackReason;
use crate::state::{PhaseState, PhaseStep, StartOutcome};

/// Where the host sent an item back to, from the phase's run `run_id`.
struct SendBackTo<'a> {
    to: &'a PhaseName,
    reason: SendBackReason,
    run_id: &'a str,
    resumable: bool,
}

/// A phase's run that ended, or that the store no longer has.
#[derive(Clone, Copy)]
struct Ended<'a> {
    run_id: &'a str,
    /// `None` when the run is missing.
    run: Option<&'a WorkflowRun>,
}

impl<P, H> Runner<P, H>
where
    P: DeserializeOwned,
    H: QueueHost<P>,
{
    /// Move every item whose phase run ended, report new suspensions, and fire
    /// `queue.empty` once nothing is left. Each failure is logged.
    ///
    /// Returns how many items left their run (moved on, parked, or back to waiting for a
    /// new start), each of which may have given a place back or have a phase to start, so
    /// the poll grants again.
    pub(super) fn advance(&self, now: DateTime<Utc>, report: &mut PollReport) -> usize {
        let Some((items, statuses)) = self.snapshot(now) else {
            return 0;
        };
        let mut moved = 0;
        for item in &items {
            if self.lease_lost() {
                return moved;
            }
            let id = item.id;
            match self.advance_item(item.clone(), &statuses, now, report) {
                Ok(true) => moved += 1,
                Ok(false) => {}
                Err(e) => tracing::warn!("runner: could not move item {id} on: {e}"),
            }
        }
        if self.lease_lost() {
            return moved;
        }
        if let Err(e) = self.report_suspensions(&items) {
            tracing::warn!("runner: could not read the runs that wait for pools: {e}");
        }
        if let Err(e) = self.check_empty() {
            tracing::warn!("runner: could not check whether the queue is empty: {e}");
        }
        moved
    }

    /// Move the item on when its phase run ended; `true` when it left its run.
    fn advance_item(
        &self,
        item: StoredItem,
        statuses: &[PoolStatus],
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<bool, QueueError> {
        let Some((name, step, run_id)) = live_phase(&item) else {
            return Ok(false);
        };
        // Owned: `item` is replaced below, when its failed starts are cleared.
        let step = step.clone();
        let gated = matches!(step, PhaseStep::Gated { .. });
        let stored_gate = match &step {
            PhaseStep::Gated { gate } => gate.as_deref(),
            _ => None,
        };
        let run_id = run_id.to_string();
        let def = self.phase_def(name)?;
        let run = self.get_run(&run_id)?;
        // A phase that runs agents handed its place to its run; any other keeps it. A run
        // that is missing may have gone before it took the place over.
        let place = if def.runs_agents && run.is_some() {
            None
        } else if item.gate_pool().is_some()
            && run.as_ref().is_none_or(|run| run.status.is_terminal())
        {
            // The run may have taken its place again, or another one, since `statuses` was
            // read. Now that it ended it takes none, so this read finds the one to give back.
            let statuses = self.stores.pools.status(now).map_err(pool_err)?;
            self.held_place(&item, &def, &statuses)
        } else {
            self.held_place(&item, &def, statuses)
        };
        // Once an engine took the run, or it ended, its earlier failed starts are over.
        let began = run.as_ref().is_some_and(|run| {
            run.status != WorkflowRunStatus::Pending || run.owner_token.is_some()
        });
        let item = if began && item.starts().is_some() {
            self.update_item(&item, now, |it| {
                it.clear_starts(&run_id);
                Ok(Vec::new())
            })?
            .unwrap_or(item)
        } else {
            item
        };

        // Set when the item gave its place back because its run is paused.
        let mut gave_back = false;
        match run.as_ref().map(|run| (run, &run.status)) {
            // A run a person's retry resumes is failed or stopped until its new engine
            // reopens it.
            Some((_, WorkflowRunStatus::Failed | WorkflowRunStatus::Stopped))
                if self.reopening(&run_id, now) => {}
            None
            | Some((
                _,
                WorkflowRunStatus::Completed
                | WorkflowRunStatus::Failed
                | WorkflowRunStatus::Cancelled
                | WorkflowRunStatus::Stopped,
            )) => {
                let ended = Ended {
                    run_id: &run_id,
                    run: run.as_ref(),
                };
                if self.end_phase(&item, &def, place.as_ref(), ended, now, report)? {
                    return Ok(true);
                }
                // The item waits for the run. Its gate, if it was at one, ended with it.
                if gated {
                    self.update_item(&item, now, |it| it.phase_resumed(now))?;
                }
            }
            Some((run, WorkflowRunStatus::Waiting)) => match &run.waiting_on {
                // A gate answered since the last poll may have led straight to another.
                // `update_item` always writes, so the same gate is left out here.
                Some(WaitingOn::Person(gate) | WaitingOn::Automatic(gate)) => {
                    if !step.is_gated_at(Some(gate)) {
                        self.update_item(&item, now, |it| it.phase_gated(Some(gate.clone()), now))?;
                    }
                }
                // The run went on from its gate and suspended. Suspensions are reported for
                // every run, in `report_suspensions`.
                Some(WaitingOn::Resource { .. }) if gated => {
                    self.update_item(&item, now, |it| it.phase_resumed(now))?;
                }
                Some(WaitingOn::Resource { .. }) | None => {}
                // A person paused the run: the item keeps its phase and its run uses no place.
                // Once the pause request is cleared, the runner resumes the run.
                Some(WaitingOn::Paused { .. }) => {
                    gave_back = self.on_paused(&item, &def, run, place.as_ref(), now)?;
                }
            },
            Some((_, status @ (WorkflowRunStatus::Running | WorkflowRunStatus::NeedsResume))) => {
                // A run whose engine died at its gate comes back to the same gate.
                let still_open = stored_gate.is_some_and(|gate| {
                    self.gate_open(gate).unwrap_or_else(|e| {
                        // A failure must not skip the renewals below.
                        tracing::warn!(
                            "runner: could not read the gate of item {}'s {status} run \
                             {run_id}; looking again next poll: {e}",
                            item.id
                        );
                        true
                    })
                });
                if gated && !still_open {
                    self.update_item(&item, now, |it| it.phase_resumed(now))?;
                }
            }
            Some((_, WorkflowRunStatus::Cancelling)) => {
                if gated {
                    self.update_item(&item, now, |it| it.phase_resumed(now))?;
                }
            }
            Some((run, WorkflowRunStatus::Pending)) => {
                // A failure must not skip the renewals below.
                match self.restart_if_stuck(&item, &def, run, place.as_ref(), statuses, now) {
                    Ok(false) => {}
                    // The item left the run, and gave back what is renewed below.
                    Ok(true) => {
                        report.advanced += 1;
                        return Ok(true);
                    }
                    Err(e) => tracing::warn!(
                        "runner: could not start item {}'s run {} (phase {}) again: {e}",
                        item.id,
                        run.id,
                        def.name
                    ),
                }
            }
        }

        // The phase goes on. `renew_live` kept what the runner holds for it alive at this
        // poll; another claimant's claim and place are renewed here.
        let place = if gave_back { None } else { place };
        let claimant = self.claimant();
        if let Some(claim) = item.claim.as_ref().filter(|c| c.claimant != claimant) {
            self.renew_item_claim(claim, now)?;
            if let Some(place) = &place {
                self.renew_item_place(&item.id, place, now)?;
            }
        }
        Ok(false)
    }

    /// The item's run `run` is paused (`waiting` on `WaitingOn::Paused`). While its root has
    /// a pause request, the item stays in its phase, gives back the place it holds and leaves
    /// the line it waited in: `true`, so the place isn't renewed. Once a person cleared the
    /// request (`RunOps::resume`), the runner resumes the run from where it paused, with
    /// [`ResumeReason::Unpaused`], when its agent pool admits it: it then asks the pools for
    /// its places again. The runner never resumes a run that still has a pause request.
    fn on_paused(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        run: &WorkflowRun,
        place: Option<&Place>,
        now: DateTime<Utc>,
    ) -> Result<bool, QueueError> {
        if run.pause.is_some() {
            self.release_place(place)?;
            self.leave_gate_line(item)?;
            return Ok(true);
        }
        if crate::cancel::is_held(run, now) || self.recently_started(&run.id, now) {
            return Ok(false);
        }
        let agent_pool = self.item_agent_pool(item, def)?;
        if let Some(pool) = &agent_pool {
            if !self.admit_resume(Some(item), &run.id, pool, now)? {
                return Ok(false);
            }
        }
        let resume = RunResume::new(
            ResumeReason::Unpaused,
            self.run_priority(Some(item), Some(def), now),
            Self::passed_agent_pool(Some(def), agent_pool),
            item.gate_place(),
        );
        tracing::info!(
            "runner: resuming item {}'s run {}, whose pause a person ended",
            item.id,
            run.id
        );
        self.mark_started(&run.id, now);
        if let Err(e) = self.host.resume_run(&run.id, &resume) {
            tracing::warn!(
                "runner: resuming item {}'s paused run {} failed; trying again next poll: {}",
                item.id,
                run.id,
                with_causes(&e)
            );
            self.memory().started_at.remove(&run.id);
            return Ok(false);
        }
        self.notify(vec![QueueEvent::RunResumed {
            run_id: run.id.clone(),
            reason: ResumeReason::Unpaused,
            item: Some(item.id),
        }]);
        Ok(false)
    }

    /// Whether the gate's step row still waits, so it has no answer yet. False for a gate
    /// stored without its row's id.
    pub(super) fn gate_open(&self, gate: &GateWait) -> Result<bool, QueueError> {
        let Some(step_id) = &gate.step_id else {
            return Ok(false);
        };
        let steps = self.stores.runs.get_steps(&gate.run_id).map_err(flow_err)?;
        Ok(steps
            .iter()
            .any(|step| step.id == *step_id && step.status == WorkflowStepStatus::Waiting))
    }

    /// Act on the host's verdict about the phase's run, which ended or is missing. False on
    /// [`RunVerdict::Wait`]: the item stays in its phase, and the caller keeps its claim and
    /// place alive.
    fn end_phase(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        place: Option<&Place>,
        ended: Ended<'_>,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<bool, QueueError> {
        let Ended { run_id, run } = ended;
        // Stored before the item moves: should either fail, the next poll asks the host
        // again and stores the same ending over it. A missing run's ending isn't stored.
        let store_ending = |outcome| match run {
            Some(run) => self.remember_ending(item, def, run, outcome, now),
            None => Ok(false),
        };
        let resumable = run.is_some_and(|run| run.status.is_resumable());
        let verdict = match self.run_verdict(item, def, ended) {
            RunVerdict::Default
                if run.is_some_and(|run| run.status == WorkflowRunStatus::Completed) =>
            {
                RunVerdict::advance()
            }
            verdict => verdict,
        };
        match verdict {
            RunVerdict::Default => match run {
                Some(run) if run.status == WorkflowRunStatus::Stopped => {
                    self.phase_stopped(item, def, place, run, now)?;
                }
                Some(run) => {
                    let why = run
                        .error
                        .clone()
                        .unwrap_or_else(|| format!("the run {}", run.status));
                    self.phase_failed(item, place, why, now, report)?;
                }
                None => {
                    let why = format!("run {run_id} is missing");
                    self.phase_failed(item, place, why, now, report)?;
                }
            },
            RunVerdict::Advance { note, remember } => {
                if remember {
                    store_ending(RememberedOutcome::Advance { note })?;
                }
                self.phase_completed(item, place, run_id, now, report)?;
            }
            RunVerdict::Park { kind, reason } => {
                let remembered = store_ending(RememberedOutcome::Park {
                    kind: kind.clone(),
                    reason: reason.clone(),
                })?;
                let reason =
                    ParkReason::needs_person(&def.name, Some(run_id.to_string()), kind, reason);
                self.park_ended(item, place, resumable, reason, remembered, now)?;
                report.advanced += 1;
            }
            RunVerdict::Fail { error } => {
                let reason = ParkReason::failed(&def.name, Some(run_id.to_string()), error);
                self.park_ended(item, place, resumable, reason, false, now)?;
                report.advanced += 1;
            }
            RunVerdict::SendBack { phase, reason } => {
                let back = SendBackTo {
                    to: &phase,
                    reason,
                    run_id,
                    resumable,
                };
                self.phase_sent_back(item, def, place, back, now)?;
                report.advanced += 1;
            }
            RunVerdict::Wait => return Ok(false),
        }
        Ok(true)
    }

    /// The host sent the item back to an earlier phase: it waits there with no run, and its
    /// place and claim are given back with no attempt. Nothing is stored for the ending. A
    /// send-back that may not be made parks the item as failed with the error, so it isn't
    /// left running.
    ///
    /// The item's write comes first. A runner that stops right after it leaves the item
    /// waiting in the earlier phase with the runner's claim and place, as
    /// [`phase_completed`](Self::phase_completed) does, and the start path gives them back
    /// as an interrupted start's.
    fn phase_sent_back(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        place: Option<&Place>,
        back: SendBackTo<'_>,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        let SendBackTo {
            to,
            reason,
            run_id,
            resumable,
        } = back;
        let phases = self.host.phases();
        let sent = self.update_item(item, now, |it| {
            it.send_back_ended(phases, to, reason.clone(), run_id, resumable, now)
        });
        match sent {
            Ok(_) => {}
            Err(QueueError::InvalidSendBack { reason: why, .. }) => {
                tracing::warn!(
                    "runner: the host sent item {} back from phase {} to {to}, which it can't                      be: {why}; parking it as failed",
                    item.id,
                    def.name
                );
                let error = format!("the send-back to phase {to} was refused: {why}");
                let reason = ParkReason::failed(&def.name, Some(run_id.to_string()), error);
                return self.park_ended(item, place, resumable, reason, false, now);
            }
            Err(e) => return Err(e),
        }
        self.release_place(place)?;
        self.leave_gate_line(item)?;
        // Not a failed claim: no attempt.
        self.end_claim(item.claim.as_ref(), ClaimEnd::Succeeded, now)?;
        self.stores.runner.clear_resumes(run_id)?;
        Ok(())
    }

    /// Ask the host what to do about the phase's run, which ended or is missing. An error
    /// (the host's, or a payload the host can't be shown) is logged and counts as
    /// [`RunVerdict::Wait`]; it isn't returned, so the caller still renews the item's claim
    /// and place.
    fn run_verdict(&self, item: &StoredItem, def: &PhaseDef, ended: Ended<'_>) -> RunVerdict {
        self.ask_host(
            item,
            |decoded| match ended.run {
                Some(run) => self.host.run_ended(decoded, def, run),
                None => self.host.run_missing(decoded, def, ended.run_id),
            },
            |e| {
                tracing::warn!(
                    "runner: could not ask the host about item {}'s {} run {} (phase {}); \
                     asking again next poll: {e}",
                    item.id,
                    if ended.run.is_some() {
                        "ended"
                    } else {
                        "missing"
                    },
                    ended.run_id,
                    def.name
                );
                RunVerdict::Wait
            },
        )
    }

    /// The phase is done (its run completed, or the host said so) and the item moves to
    /// its next phase (or is done); its place and claim are given back.
    fn phase_completed(
        &self,
        item: &StoredItem,
        place: Option<&Place>,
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
        self.leave_gate_line(item)?;
        self.end_claim(item.claim.as_ref(), ClaimEnd::Succeeded, now)?;
        self.stores.runner.clear_resumes(run_id)?;
        report.advanced += 1;
        Ok(())
    }

    /// The phase's run failed, was cancelled or is missing: an attempt. At the item's
    /// cap the store parks it; below, the phase waits to run again.
    fn phase_failed(
        &self,
        item: &StoredItem,
        place: Option<&Place>,
        why: String,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<(), QueueError> {
        tracing::info!("runner: item {}'s phase run failed: {why}", item.id);
        self.leave_gate_line(item)?;
        self.fail_phase(&item.id, item.claim.as_ref(), place, why, now)?;
        report.advanced += 1;
        Ok(())
    }

    /// Count a failed attempt at the item's phase: give back its place and claim, and put
    /// a phase that had started back to waiting, unless the attempt parked the item.
    pub(super) fn fail_phase(
        &self,
        id: &ItemId,
        claim: Option<&Claim>,
        place: Option<&Place>,
        why: String,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        self.release_place(place)?;
        self.end_claim(claim, ClaimEnd::Failed { why }, now)?;
        if let Some(fresh) = self.stores.queue.get(id)? {
            let started = matches!(
                fresh.phase,
                PhaseState::InPhase {
                    step: PhaseStep::Running | PhaseStep::Gated { .. },
                    ..
                }
            );
            if started && !fresh.is_parked() {
                self.update_item(&fresh, now, |it| it.phase_retry(now))?;
            }
        }
        Ok(())
    }

    /// A step stopped the phase's run on purpose, and the host left it to the runner: a
    /// person decides what next.
    fn phase_stopped(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        place: Option<&Place>,
        run: &WorkflowRun,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        let reason = ParkReason::needs_person(
            &def.name,
            Some(run.id.clone()),
            "stopped".to_string(),
            run.error
                .clone()
                .unwrap_or_else(|| "the run stopped".to_string()),
        );
        self.park_ended(item, place, true, reason, false, now)
    }

    /// Park the item for `reason` because its phase's run ended, is missing or could not be
    /// started, giving back its place and claim without recording an attempt. The phase keeps
    /// its run, and resuming it is offered only when it is `resumable`. `remembered` says the
    /// ending was stored, so the park is checked again when the phase's fingerprint changes.
    pub(super) fn park_ended(
        &self,
        item: &StoredItem,
        place: Option<&Place>,
        resumable: bool,
        reason: ParkReason,
        remembered: bool,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        self.update_item(item, now, |it| {
            let options = match resumable {
                true => recommended_options(&reason, &it.phase),
                false => options_without_resume(&reason, &it.phase),
            };
            let events = it.park_with_options(reason.clone(), options, now)?;
            if remembered {
                it.mark_park_remembered()?;
            }
            Ok(events)
        })?;
        self.release_place(place)?;
        self.leave_gate_line(item)?;
        // Parked on purpose, not a failed claim: no attempt.
        self.end_claim(item.claim.as_ref(), ClaimEnd::Succeeded, now)
    }

    /// A run the runner started may still be `pending` with no engine after `start_grace`
    /// (its start was lost, or the runner crashed before starting it): count that as a failed
    /// start, unless the last start is dealt with already, and start the run again. `held` is
    /// the place of a phase that runs no agents. True when the item left the run instead:
    /// parked, moved on, or waiting to start the phase with a new run.
    fn restart_if_stuck(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        run: &WorkflowRun,
        held: Option<&Place>,
        statuses: &[PoolStatus],
        now: DateTime<Utc>,
    ) -> Result<bool, QueueError> {
        if run.owner_token.is_some() {
            return Ok(false);
        }
        let in_memory = self.memory().started_at.get(&run.id).copied();
        // What another runner last did with the run is only on the item.
        let on_item = item.starts().map(|starts| starts.at);
        let created = WorkflowRun::parse_stored_time(&run.started_at);
        let last_start = [in_memory, on_item, created].into_iter().flatten().max();
        if last_start.is_some_and(|t| now - t < self.config.start_grace) {
            return Ok(false);
        }
        let (place, agent_pool) = if def.runs_agents {
            let (pool, place) = self.pool_and_place(item, def, statuses)?;
            (place, Some(pool))
        } else {
            (held.cloned(), None)
        };

        let mut current = item.clone();
        if !current.starts().is_some_and(|starts| starts.settled) {
            let error = QueueError::StartTimedOut {
                run_id: run.id.clone(),
            };
            let start = FailedStart {
                item: &current,
                def,
                place: place.as_ref(),
                created: Some(&run.id),
            };
            // Counted at the time of that start, so the grace isn't waited out again.
            let at = last_start.unwrap_or(now);
            match self.run_not_started(start, &run.id, &error, at, now)? {
                AfterFailure::Retry(counted) => current = *counted,
                AfterFailure::Taken => return Ok(false),
                AfterFailure::Left | AfterFailure::Attempt => return Ok(true),
            }
        }

        let start = FailedStart {
            item: &current,
            def,
            place: place.as_ref(),
            created: Some(&run.id),
        };
        let decoded = self.decode(&current)?;
        let planned = self.host.prepare(&decoded, def).and_then(|extra| {
            let mut launch = self.host.launch(&decoded, def)?;
            launch.inputs.extend(extra);
            Ok(launch)
        });
        // Whatever the host answered: another runner may be starting the run by now.
        self.check_lease_after(item.id, &def.name, &planned)?;
        let launch = match planned {
            Ok(launch) => launch,
            Err(e @ QueueError::Transient { .. }) => {
                tracing::warn!(
                    "runner: could not start item {}'s run {} (phase {}) again for now; trying \
                     next poll: {}",
                    item.id,
                    run.id,
                    def.name,
                    with_causes(&e)
                );
                return Ok(false);
            }
            Err(e) => {
                let after = self.cannot_start(start, &e, now)?;
                return Ok(!matches!(after, AfterFailure::Taken));
            }
        };
        let run_start = RunStart {
            launch,
            // A phase that runs no agents keeps its place on the item.
            start_place: place.clone().filter(|_| def.runs_agents),
            agent_pool: Self::passed_agent_pool(Some(def), agent_pool),
            pool_priority: self.decoded_priority(&decoded, def, None, now),
            gate_place: current.gate_place(),
        };
        tracing::info!("runner: run {} is still pending; starting it again", run.id);
        self.mark_started(&run.id, now);
        if let Err(e) = self.host.start_run(&decoded, def, &run.id, &run_start) {
            let after = self.run_not_started(start, &run.id, &e, now, now)?;
            return Ok(matches!(after, AfterFailure::Left));
        }
        self.update_item(&current, now, |it| {
            it.record_start(&run.id, StartOutcome::Started, now)?;
            Ok(Vec::new())
        })?;
        Ok(false)
    }

    /// Report each run that newly suspended on a full pool, once per suspension.
    fn report_suspensions(&self, items: &[StoredItem]) -> Result<(), QueueError> {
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
            let found = item_of_root(items, &root);
            let item = found.map(|i| i.id);
            // For the place its item gives back at gates, the item is in line, not the run.
            let holder = found
                .and_then(|i| i.gate_place())
                .filter(|gate| gate.pool == pool)
                .map_or_else(
                    || Holder::run(run_id.clone(), step.clone()),
                    |gate| gate.holder,
                );
            self.notify(vec![
                QueueEvent::RunSuspended {
                    run_id,
                    pool: pool.clone(),
                    step,
                    item,
                },
                QueueEvent::PoolWaiting { pool, holder, item },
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
            .list_open()?
            .iter()
            .all(|item| item.is_parked());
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
}
