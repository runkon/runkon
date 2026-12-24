//! Runs that gave their item's place back at a gate for a person
//! ([`PhaseDef::yields_at_gates`]): once the gate is answered, the item waits in line for the
//! place again, ahead of the items still to start, and the run is resumed with it.
//!
//! The engine takes and gives back the place ([`WorkflowExecConfig::gate_place`]). Here a place
//! is taken only for a suspended run no engine holds, with `acquire`, which respects the pool's
//! capacity and line.
//!
//! [`WorkflowExecConfig::gate_place`]: runkon_flow::types::WorkflowExecConfig::gate_place

use chrono::{DateTime, Utc};
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::types::{GatePlace, WaitingOn, WorkflowRun};
use runkon_pool::{PoolKey, PoolStatus};
use serde::de::DeserializeOwned;

use super::reap::is_held;
use super::{is_waiting, item_place, live_phase, pool_err, with_causes, Next, PollReport, Runner};
use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::host::{QueueHost, ResumeReason, RunResume};
use crate::item::{QueueItem, StoredItem};
use crate::phase::PhaseDef;
use crate::state::{PhaseState, PhaseStep};

/// What a run that has no place, and gives it back at gates, wants of its pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wants {
    /// A place, and then to be resumed: it is suspended for the pool, and no engine has it.
    Resume,
    /// Its turn in line kept. Its engine, the current one or the next, takes the place itself
    /// or suspends the run for it.
    Turn,
    /// Nothing for now.
    Nothing,
}

/// Whether `run`, the root of a run tree, is suspended for a place in `pool`, its own or a
/// nested run's, with no engine left on it.
fn suspended_for(run: &WorkflowRun, pool: &PoolKey) -> bool {
    run.status == WorkflowRunStatus::Waiting
        && run.owner_token.is_none()
        && matches!(&run.waiting_on, Some(WaitingOn::Resource { pool: p, .. }) if p == pool)
}

impl<P, H> Runner<P, H>
where
    P: DeserializeOwned,
    H: QueueHost<P>,
{
    /// Whether the run that `item` starts now in the phase `def` gives its place back at gates
    /// for a person. The host is asked only about a phase marked so; an error is logged, and
    /// the run keeps its place.
    pub(super) fn yields_place(&self, item: &QueueItem<P>, def: &PhaseDef) -> bool {
        if !def.yields_at_gates || def.runs_agents {
            return false;
        }
        match self.host.keeps_place_at_gates(item, def) {
            Ok(keeps) => !keeps,
            Err(e) => {
                tracing::warn!(
                    "runner: could not ask the host whether item {} keeps its place at gates in \
                     phase {}; it does: {}",
                    item.id,
                    def.name,
                    with_causes(&e)
                );
                false
            }
        }
    }

    /// See to the pool place of `item`, when its run gives it back at gates: put the item in
    /// line once the run needs the place again, take it out while it doesn't, and resume a run
    /// whose place was granted without its resume getting through. Does nothing for any other
    /// item.
    pub(super) fn line_up_answered(
        &self,
        item: &StoredItem,
        statuses: &[PoolStatus],
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<(), QueueError> {
        let Some(gate) = item.gate_place() else {
            return Ok(());
        };
        let in_line = is_waiting(statuses, &gate.pool, &gate.holder);
        // Parked, by the host or a person: the run is nobody's for now.
        if live_phase(item).is_none() {
            if in_line {
                self.leave_gate_line(item)?;
            }
            return Ok(());
        }
        let Some(run) = self.gate_run(item)? else {
            return Ok(());
        };
        if item_place(statuses, &gate.pool, &item.id).is_some() {
            if suspended_for(&run, &gate.pool) && !self.recently_started(&run.id, now) {
                tracing::info!(
                    "runner: run {} was granted its place in pool {} and never resumed; \
                     resuming it",
                    run.id,
                    gate.pool
                );
                self.resume_with_place(item, &run, &gate, now, report)?;
            }
            return Ok(());
        }
        let wants = self.wants(item, &run, &gate.pool, now)?;
        match wants {
            Wants::Nothing if in_line => self.leave_gate_line(item),
            Wants::Resume | Wants::Turn if !in_line => {
                let joined = self
                    .stores
                    .pools
                    .join(&gate.pool, &gate.holder, gate.priority, None, now)
                    .map_err(pool_err)?;
                // A run not suspended yet may still find the pool free; once it suspends,
                // `report_suspensions` says so.
                if joined && wants == Wants::Resume {
                    self.notify(vec![QueueEvent::PoolWaiting {
                        pool: gate.pool,
                        holder: gate.holder,
                        item: Some(item.id),
                    }]);
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// `item` is next in line for the place in `pool` its run gave back: resume the run with
    /// it, or keep the item's turn, so nobody behind it overtakes, until the run's engine
    /// takes the place.
    pub(super) fn grant_answered(
        &self,
        item: &StoredItem,
        pool: &PoolKey,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<Next, QueueError> {
        let (Some(gate), Some(run)) = (item.gate_place(), self.gate_run(item)?) else {
            self.leave_gate_line(item)?;
            return Ok(Next::PassedOver);
        };
        match self.wants(item, &run, pool, now)? {
            Wants::Resume => self.resume_with_place(item, &run, &gate, now, report),
            Wants::Turn => Ok(Next::Continue),
            Wants::Nothing => {
                self.leave_gate_line(item)?;
                Ok(Next::PassedOver)
            }
        }
    }

    /// The run of `item`'s phase, the root of its run tree, if the store still has it.
    fn gate_run(&self, item: &StoredItem) -> Result<Option<WorkflowRun>, QueueError> {
        match item.phase_run() {
            Some(run_id) => self.get_run(run_id),
            None => Ok(None),
        }
    }

    /// What `run`, the run of `item`'s phase, which has no place, wants of `pool` now.
    fn wants(
        &self,
        item: &StoredItem,
        run: &WorkflowRun,
        pool: &PoolKey,
        now: DateTime<Utc>,
    ) -> Result<Wants, QueueError> {
        if run.status.is_terminal() || run.status == WorkflowRunStatus::Cancelling {
            return Ok(Wants::Nothing);
        }
        // A paused run uses no place and waits in no line: once it is resumed, its engine
        // asks for the place again.
        if run.status == WorkflowRunStatus::Waiting
            && run.waiting_on.as_ref().is_some_and(WaitingOn::is_paused)
        {
            return Ok(Wants::Nothing);
        }
        // A live engine goes on under a pause, so one that waits in-process keeps its turn.
        // The run has started, so what counts is whether the pause holds runs, not starts.
        if !is_held(run, now) && self.pause_holds_run(Some(item), now)? {
            return Ok(Wants::Nothing);
        }
        if suspended_for(run, pool) {
            return Ok(Wants::Resume);
        }
        // A dead run may no longer show its gate; the item still does.
        let gate = match (&run.waiting_on, &item.phase) {
            (Some(WaitingOn::Person(gate)), _) => Some(gate),
            (
                None,
                PhaseState::InPhase {
                    step: PhaseStep::Gated { gate },
                    ..
                },
            ) => gate.as_deref().filter(|gate| gate.kind.waits_on_person()),
            _ => None,
        };
        match gate {
            Some(gate) if self.gate_open(gate)? => Ok(Wants::Nothing),
            _ => Ok(Wants::Turn),
        }
    }

    /// [`grant_and_resume`](Self::grant_and_resume) `item`'s suspended `run` with the place
    /// it gave back at `gate`.
    ///
    /// The run resumes with its item's position, and the host's
    /// [`pool_priority`](QueueHost::pool_priority) isn't asked: a run whose gate was answered
    /// keeps the gate priority, ahead of every answer the host can give.
    fn resume_with_place(
        &self,
        item: &StoredItem,
        run: &WorkflowRun,
        gate: &GatePlace,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<Next, QueueError> {
        let resume = RunResume::new(
            ResumeReason::Granted {
                pool: gate.pool.clone(),
            },
            item.position,
            // Only a phase that runs no agents gives its place back at gates, so there is no
            // agent pool to name.
            Self::passed_agent_pool(self.phase_def_of(item)?.as_ref(), None),
            Some(gate.clone()),
        );
        let waiter = (&gate.pool, &gate.holder, gate.priority);
        self.grant_and_resume(waiter, &run.id, Some(item.id), &resume, now, report)
    }
}
