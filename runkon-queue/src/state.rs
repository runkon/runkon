//! Where an item is in its phases, and the moves between them.
//!
//! An item is `Pending`, then in each planned phase in turn (waiting, running, maybe gated,
//! done), then `Done`. Parking ([`park`](crate::park)) sits beside this: a parked item keeps
//! its [`PhaseState`], which "resume" and "run the phase again" need, and refuses every
//! phase move until a person retries or closes it.

use chrono::{DateTime, Utc};
use runkon_flow::types::{GatePlace, GateWait};
use runkon_pool::{Holder, PoolKey};
use serde::{Deserialize, Serialize};

use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::item::{truncate, QueueItem};
use crate::park::{options_without_resume, ParkReason};
use crate::phase::PhaseName;
use crate::remember::{PhaseMemo, RememberedOutcome, RememberedResult, StartTries};

runkon_pool::__schema_twin! {
    /// How far an item got in its current phase.
    ///
    /// A client must accept a `kind` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "kind", rename_all = "snake_case")]
    pub enum PhaseStep {
        /// Waiting to start: for a blocker, an `after` hold, a pool place, the runner or a
        /// usage hold ([`Wait`](crate::Wait) says which).
        Waiting,
        /// The phase's run is going.
        Running,
        /// The phase's run waits at a gate a person answers.
        Gated {
            /// The gate, when the run reported it. Boxed to keep [`PhaseState`] small.
            gate: Option<Box<GateWait>>,
        },
        /// The phase is done; [`advance`](QueueItem::advance) moves to the next one.
        Done,
    }
}

impl PhaseStep {
    /// Whether the run is already waiting at `gate` ([`GateWait::is_same_gate`]); `None`
    /// is a gate the run did not report.
    pub(crate) fn is_gated_at(&self, gate: Option<&GateWait>) -> bool {
        let Self::Gated { gate: stored } = self else {
            return false;
        };
        match (stored.as_deref(), gate) {
            (Some(stored), Some(gate)) => stored.is_same_gate(gate),
            (None, None) => true,
            _ => false,
        }
    }
}

/// Where a retried phase resumes: the run to resume and, optionally, the step to resume
/// from (else the step that stopped it).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct ResumeFrom {
    /// The run to resume.
    pub run_id: String,
    /// The step to resume from; `None` re-runs the step that stopped the run.
    pub step: Option<String>,
}

/// How a start of a phase's run went, for [`QueueItem::record_start`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartOutcome {
    /// The host started it; an engine has yet to take the run.
    Started,
    /// It failed for a reason that should pass: not counted.
    Transient,
    /// It failed, or timed out: counted.
    Failed,
}

runkon_pool::__schema_twin! {
    /// Which phase an item is in, and how far it got.
    ///
    /// A client must accept a `state` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "state", rename_all = "snake_case")]
    pub enum PhaseState {
        /// Enqueued; no phase started yet.
        Pending,
        /// In one of its planned phases.
        InPhase {
            /// The phase.
            name: PhaseName,
            /// How far it got.
            step: PhaseStep,
            /// The phase's current (or last) run.
            run_id: Option<String>,
            /// When a person chose to resume, the run and step the next start resumes.
            resume: Option<ResumeFrom>,
            /// What the queue keeps about the phase: what is
            /// [remembered](crate::PhaseDef::remembered()) of it, its run's failed starts,
            /// and the pool the run gives its place back in at gates.
            #[serde(default, skip_serializing_if = "PhaseMemo::is_empty")]
            memo: PhaseMemo,
        },
        /// Finished its last phase, or closed by a person.
        Done {
            /// Whether a person closed it rather than it finishing its phases.
            closed_by_person: bool,
            /// When.
            at: DateTime<Utc>,
        },
    }
}

impl PhaseState {
    /// In phase `name` at `step`, with no run, nothing to resume and an empty memo.
    pub fn in_phase(name: impl Into<PhaseName>, step: PhaseStep) -> Self {
        Self::InPhase {
            name: name.into(),
            step,
            run_id: None,
            resume: None,
            memo: PhaseMemo::default(),
        }
    }

    /// Waiting in phase `name` with no run, to `resume` an earlier one or not, keeping `memo`.
    pub(crate) fn waiting(name: PhaseName, resume: Option<ResumeFrom>, memo: PhaseMemo) -> Self {
        Self::InPhase {
            name,
            step: PhaseStep::Waiting,
            run_id: None,
            resume,
            memo,
        }
    }

    /// The start fingerprint a resume of the run `resumed` keeps: the phase's, when
    /// `resumed` is the phase's own run, or its run was cleared by
    /// [`retry_after`](QueueItem::retry_after) (which drops the fingerprint for any other).
    /// Another run started from an input nobody fingerprinted.
    pub(crate) fn fingerprint_for_resume(&self, resumed: &str) -> Option<String> {
        match self {
            Self::InPhase { run_id, memo, .. }
                if run_id.as_deref().is_none_or(|own| own == resumed) =>
            {
                memo.fingerprint.clone()
            }
            _ => None,
        }
    }

    /// The state in words, for errors.
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Pending => "pending".into(),
            Self::InPhase { name, step, .. } => {
                let step = match step {
                    PhaseStep::Waiting => "waiting",
                    PhaseStep::Running => "running",
                    PhaseStep::Gated { .. } => "gated",
                    PhaseStep::Done => "done",
                };
                format!("{step} in phase {name}")
            }
            Self::Done { .. } => "done".into(),
        }
    }
}

impl<P> QueueItem<P> {
    /// Refuse a phase move on a parked or done item.
    pub(crate) fn ensure_movable(&self, action: &'static str) -> Result<(), QueueError> {
        if self.is_parked() {
            return Err(QueueError::transition(self.id, "parked", action));
        }
        if self.is_done() {
            return Err(QueueError::transition(self.id, "done", action));
        }
        Ok(())
    }

    pub(crate) fn refuse(&self, action: &'static str) -> QueueError {
        QueueError::transition(self.id, self.phase.describe(), action)
    }

    /// Move to the next phase: from pending to the first planned phase, or from a done
    /// phase to the next planned one, waiting; after the last phase, the item is done.
    ///
    /// Returns [`QueueEvent::ItemDone`] when the item finishes, else no event. Errors:
    /// [`QueueError::InvalidTransition`] when the item is parked, done, or in a phase that
    /// isn't done; [`QueueError::InvalidItem`] when its plan is empty or doesn't name its
    /// current phase. Nothing changes on error.
    pub fn advance(&mut self, now: DateTime<Utc>) -> Result<Vec<QueueEvent>, QueueError> {
        self.ensure_movable("advance")?;
        let next = match &self.phase {
            PhaseState::Pending => Some(
                self.phases
                    .first()
                    .cloned()
                    .ok_or_else(|| QueueError::InvalidItem("the phase plan is empty".into()))?,
            ),
            PhaseState::InPhase {
                name,
                step: PhaseStep::Done,
                ..
            } => {
                let index = self.phases.iter().position(|p| p == name).ok_or_else(|| {
                    QueueError::InvalidItem(format!("phase {name} is not in the item's plan"))
                })?;
                self.phases.get(index + 1).cloned()
            }
            _ => return Err(self.refuse("advance")),
        };
        Ok(match next {
            Some(name) => {
                self.phase = PhaseState::in_phase(name, PhaseStep::Waiting);
                Vec::new()
            }
            None => {
                self.phase = PhaseState::Done {
                    closed_by_person: false,
                    at: now,
                };
                vec![QueueEvent::ItemDone {
                    item: self.id,
                    closed_by_person: false,
                }]
            }
        })
    }

    /// The waiting phase started run `run_id`: waiting → running. Clears the phase's
    /// `resume`, which the start used, and any count of failed starts.
    ///
    /// Returns [`QueueEvent::PhaseStarted`]. Errors: [`QueueError::InvalidTransition`]
    /// unless the item is waiting in a phase and not parked.
    pub fn phase_started(
        &mut self,
        run_id: impl Into<String>,
        _now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.ensure_movable("start a phase")?;
        if let PhaseState::InPhase {
            name,
            step: step @ PhaseStep::Waiting,
            run_id: run,
            resume,
            memo,
        } = &mut self.phase
        {
            let run_id = run_id.into();
            memo.starts = None;
            *step = PhaseStep::Running;
            *run = Some(run_id.clone());
            *resume = None;
            return Ok(vec![QueueEvent::PhaseStarted {
                item: self.id,
                phase: name.clone(),
                run_id,
            }]);
        }
        Err(self.refuse("start a phase"))
    }

    /// The phase's run waits at a gate: running → gated, or gated at another gate than
    /// before. For the gate the item already has ([`GateWait::is_same_gate`]) nothing
    /// changes.
    ///
    /// Returns [`QueueEvent::ItemGated`], or no event when nothing changed. Errors:
    /// [`QueueError::InvalidTransition`] unless the item is running or gated and not parked.
    pub fn phase_gated(
        &mut self,
        gate: Option<GateWait>,
        _now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.ensure_movable("wait at a gate")?;
        if let PhaseState::InPhase {
            name,
            step: step @ (PhaseStep::Running | PhaseStep::Gated { .. }),
            ..
        } = &mut self.phase
        {
            if step.is_gated_at(gate.as_ref()) {
                return Ok(Vec::new());
            }
            *step = PhaseStep::Gated {
                gate: gate.clone().map(Box::new),
            };
            return Ok(vec![QueueEvent::ItemGated {
                item: self.id,
                phase: name.clone(),
                gate,
            }]);
        }
        Err(self.refuse("wait at a gate"))
    }

    /// The gate was answered and the run goes on: gated → running. No event.
    ///
    /// Errors: [`QueueError::InvalidTransition`] unless the item is gated and not parked.
    pub fn phase_resumed(&mut self, _now: DateTime<Utc>) -> Result<Vec<QueueEvent>, QueueError> {
        self.ensure_movable("resume past a gate")?;
        if let PhaseState::InPhase {
            step: step @ PhaseStep::Gated { .. },
            ..
        } = &mut self.phase
        {
            *step = PhaseStep::Running;
            return Ok(Vec::new());
        }
        Err(self.refuse("resume past a gate"))
    }

    /// The phase's run failed and the item has attempts left: running or gated → waiting,
    /// with no run and nothing to resume, so the runner starts the phase again in a new
    /// run. A phase a person's retry forced stays forced, so the answer they overrode isn't
    /// reused. No event (the claim's end reports the attempt).
    ///
    /// Errors: [`QueueError::InvalidTransition`] unless the item is running or gated and
    /// not parked.
    pub(crate) fn phase_retry(
        &mut self,
        _now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.ensure_movable("retry a phase")?;
        if let PhaseState::InPhase {
            name,
            step: PhaseStep::Running | PhaseStep::Gated { .. },
            memo,
            ..
        } = &self.phase
        {
            let memo = PhaseMemo {
                forced: memo.forced,
                ..PhaseMemo::default()
            };
            self.phase = PhaseState::waiting(name.clone(), None, memo);
            return Ok(Vec::new());
        }
        Err(self.refuse("retry a phase"))
    }

    /// The phase's run finished: running or gated → done. The phase's `run_id` is kept;
    /// [`advance`](Self::advance) moves on.
    ///
    /// Returns [`QueueEvent::PhaseDone`]. Errors: [`QueueError::InvalidTransition`] unless
    /// the item is running or gated and not parked.
    pub fn phase_done(&mut self, _now: DateTime<Utc>) -> Result<Vec<QueueEvent>, QueueError> {
        self.ensure_movable("finish a phase")?;
        if let PhaseState::InPhase {
            name,
            step: step @ (PhaseStep::Running | PhaseStep::Gated { .. }),
            ..
        } = &mut self.phase
        {
            *step = PhaseStep::Done;
            return Ok(vec![QueueEvent::PhaseDone {
                item: self.id,
                phase: name.clone(),
            }]);
        }
        Err(self.refuse("finish a phase"))
    }

    /// Keep `fingerprint`, taken as the phase's new run started, with the running phase;
    /// `None` when the run's ending isn't to be remembered. No event.
    ///
    /// Errors: [`QueueError::InvalidTransition`] unless the item is running and not parked.
    pub(crate) fn record_fingerprint(
        &mut self,
        fingerprint: Option<String>,
    ) -> Result<(), QueueError> {
        self.ensure_movable("record a fingerprint")?;
        if let PhaseState::InPhase {
            step: PhaseStep::Running,
            memo,
            ..
        } = &mut self.phase
        {
            memo.fingerprint = fingerprint;
            return Ok(());
        }
        Err(self.refuse("record a fingerprint"))
    }

    /// The pool in which the phase's run gives the item's place back while it waits at a gate
    /// for a person; `None` when the run keeps its place.
    pub(crate) fn gate_pool(&self) -> Option<&PoolKey> {
        match &self.phase {
            PhaseState::InPhase { memo, .. } => memo.gate_pool.as_ref(),
            _ => None,
        }
    }

    /// The place the phase's run gives back while it waits at a gate for a person, for the
    /// run's [`WorkflowExecConfig::gate_place`]. `None` when the run keeps its place, or the
    /// item has no run.
    ///
    /// [`RunStart::apply`](crate::RunStart::apply) and
    /// [`RunResume::apply`](crate::RunResume::apply) set it. A host that resumes the run on its
    /// own, after [`RunVerdict::Wait`](crate::RunVerdict::Wait), must set it too: without it
    /// the run goes on after a gate while another item holds the place. It must also set
    /// [`WorkflowExecConfig::agent_pool`] to what
    /// [`RunResume::agent_pool`](crate::RunResume::agent_pool) documents, which is
    /// [`NO_AGENT_POOL`](runkon_flow::types::NO_AGENT_POOL) for a phase that runs no agents.
    /// Left `None`, the run's agent steps take places in the engine's agent pool.
    ///
    /// [`WorkflowExecConfig::agent_pool`]: runkon_flow::types::WorkflowExecConfig::agent_pool
    /// [`WorkflowExecConfig::gate_place`]: runkon_flow::types::WorkflowExecConfig::gate_place
    pub fn gate_place(&self) -> Option<GatePlace> {
        Some(GatePlace {
            pool: self.gate_pool()?.clone(),
            holder: Holder::queue_item(self.id.to_string(), self.current_phase()?.as_str()),
            priority: self.line_priority(self.gate_pool()?),
        })
    }

    /// The priority the item itself waits with in `pool`: its position, or, for a run that
    /// gave its place there back, one ahead of every item that has yet to start, with such
    /// runs in queue order among themselves.
    pub(crate) fn line_priority(&self, pool: &PoolKey) -> i64 {
        if self.gate_pool() == Some(pool) {
            // Positions aren't negative, so this can't reach another item's.
            i64::MIN.saturating_add(self.position)
        } else {
            self.position
        }
    }

    /// Keep with the running phase that its run gives the item's place in `pool` back at
    /// gates, or, with `None`, that it keeps it. No event.
    ///
    /// Errors: [`QueueError::InvalidTransition`] unless the item is running and not parked.
    pub(crate) fn record_gate_pool(&mut self, pool: Option<PoolKey>) -> Result<(), QueueError> {
        const ACTION: &str = "record how its run holds its place";
        self.ensure_movable(ACTION)?;
        if let PhaseState::InPhase {
            step: PhaseStep::Running,
            memo,
            ..
        } = &mut self.phase
        {
            memo.gate_pool = pool;
            return Ok(());
        }
        Err(self.refuse(ACTION))
    }

    /// The starts of the phase's run, when one failed or was made again and no engine has
    /// been seen to take the run since.
    pub(crate) fn starts(&self) -> Option<&StartTries> {
        match &self.phase {
            PhaseState::InPhase { memo, .. } => memo.starts.as_ref(),
            _ => None,
        }
    }

    /// Record how a start of the phase's run `run_id`, made at `at`, went. No event.
    ///
    /// Errors: [`QueueError::InvalidTransition`] unless `run_id` is the run of the running
    /// phase and the item isn't parked.
    pub(crate) fn record_start(
        &mut self,
        run_id: &str,
        outcome: StartOutcome,
        at: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        const ACTION: &str = "record a start of its run";
        self.ensure_movable(ACTION)?;
        if let PhaseState::InPhase {
            step: PhaseStep::Running | PhaseStep::Gated { .. },
            run_id: Some(current),
            memo,
            ..
        } = &mut self.phase
        {
            if current == run_id {
                let failed = memo.starts.as_ref().map_or(0, |starts| starts.failed);
                memo.starts = Some(StartTries {
                    failed: failed + u32::from(outcome == StartOutcome::Failed),
                    settled: outcome != StartOutcome::Started,
                    at: truncate(at),
                });
                return Ok(());
            }
        }
        Err(self.refuse(ACTION))
    }

    /// An engine took the phase's run `run_id`, or the run ended: drop the count of its
    /// failed starts. Does nothing when the phase has another run. No event.
    pub(crate) fn clear_starts(&mut self, run_id: &str) {
        if let PhaseState::InPhase {
            run_id: Some(current),
            memo,
            ..
        } = &mut self.phase
        {
            if current == run_id {
                memo.starts = None;
            }
        }
    }

    /// Go past a phase whose run could not be started because of `error`: waiting, running
    /// or gated → the next planned phase, or done. `run_id` is the run that was created for
    /// it, if any, and `note` the host's.
    ///
    /// Returns [`QueueEvent::PhaseSkipped`], then the events of the move. Errors:
    /// [`QueueError::InvalidTransition`] when the item is parked, or not in a phase that is
    /// still to finish; and those of [`advance`](Self::advance). Nothing changes on error.
    pub(crate) fn skip_phase(
        &mut self,
        run_id: Option<&str>,
        error: &str,
        note: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        const ACTION: &str = "skip a phase";
        self.ensure_movable(ACTION)?;
        let name = match &self.phase {
            PhaseState::InPhase {
                name,
                step: PhaseStep::Waiting | PhaseStep::Running | PhaseStep::Gated { .. },
                ..
            } => name.clone(),
            _ => return Err(self.refuse(ACTION)),
        };
        let mut events = vec![QueueEvent::PhaseSkipped {
            item: self.id,
            phase: name.clone(),
            run_id: run_id.map(str::to_string),
            error: error.to_string(),
            note,
        }];
        let done = PhaseState::in_phase(name, PhaseStep::Done);
        let before = std::mem::replace(&mut self.phase, done);
        match self.advance(now) {
            Ok(more) => events.extend(more),
            Err(e) => {
                self.phase = before;
                return Err(e);
            }
        }
        Ok(events)
    }

    /// End the waiting phase as the stored `result` did, with no run: the item moves on, or
    /// is parked as [`ParkReason::NeedsPerson`] and checked again when its fingerprint
    /// changes.
    ///
    /// Returns [`QueueEvent::PhaseReused`], then the events of the move or the park. Errors:
    /// [`QueueError::InvalidTransition`] unless the item waits in `result`'s phase, not
    /// parked, with no run to resume and not put there by a person's retry; and those of
    /// [`advance`](Self::advance). Nothing changes on error.
    pub(crate) fn reuse_result(
        &mut self,
        result: &RememberedResult,
        now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        const ACTION: &str = "reuse a remembered result";
        self.ensure_movable(ACTION)?;
        let reusable = matches!(
            &self.phase,
            PhaseState::InPhase {
                name,
                step: PhaseStep::Waiting,
                resume: None,
                memo,
                ..
            } if *name == result.phase && !memo.forced
        );
        if !reusable {
            return Err(self.refuse(ACTION));
        }
        let mut events = vec![QueueEvent::PhaseReused {
            item: self.id,
            phase: result.phase.clone(),
            subject: result.subject.clone(),
            fingerprint: result.fingerprint.clone(),
            outcome: result.outcome.clone(),
            run_id: result.run_id.clone(),
        }];
        let before = self.phase.clone();
        let moved = match &result.outcome {
            RememberedOutcome::Advance { .. } => {
                events.push(QueueEvent::PhaseDone {
                    item: self.id,
                    phase: result.phase.clone(),
                });
                self.phase = PhaseState::InPhase {
                    name: result.phase.clone(),
                    step: PhaseStep::Done,
                    run_id: result.run_id.clone(),
                    resume: None,
                    memo: PhaseMemo::default(),
                };
                self.advance(now)
            }
            RememberedOutcome::Park { kind, reason } => {
                let memo = PhaseMemo {
                    fingerprint: Some(result.fingerprint.clone()),
                    parked: true,
                    ..PhaseMemo::default()
                };
                self.phase = PhaseState::waiting(result.phase.clone(), None, memo);
                let reason = ParkReason::needs_person(
                    &result.phase,
                    result.run_id.clone(),
                    kind.clone(),
                    reason.clone(),
                );
                let options = options_without_resume(&reason, &self.phase);
                self.park_with_options(reason, options, now)
            }
        };
        match moved {
            Ok(more) => events.extend(more),
            Err(e) => {
                self.phase = before;
                return Err(e);
            }
        }
        Ok(events)
    }

    /// Mark the item's park as a remembered answer, so it is checked again when the phase's
    /// fingerprint changes. No event.
    ///
    /// Errors: [`QueueError::InvalidTransition`] unless the item is parked in a phase.
    pub(crate) fn mark_park_remembered(&mut self) -> Result<(), QueueError> {
        if self.is_parked() {
            if let PhaseState::InPhase { memo, .. } = &mut self.phase {
                memo.parked = true;
                return Ok(());
            }
        }
        Err(self.refuse("be parked on a remembered answer"))
    }

    /// The input of an item parked on a remembered answer changed to `fingerprint`: clear
    /// the park (and any being-fixed mark) and wait in the phase again, with no run. The
    /// item's attempts stay as they are.
    ///
    /// Returns [`QueueEvent::PhaseRechecked`]. Errors: [`QueueError::InvalidTransition`]
    /// unless the item is parked as [`ParkReason::NeedsPerson`] on a remembered answer.
    pub(crate) fn recheck_phase(
        &mut self,
        fingerprint: &str,
        _now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        let Some(name) = self.remembered_park().map(|(name, _)| name.clone()) else {
            return Err(self.refuse("be checked again"));
        };
        self.park = None;
        self.phase = PhaseState::in_phase(name.clone(), PhaseStep::Waiting);
        Ok(vec![QueueEvent::PhaseRechecked {
            item: self.id,
            phase: name,
            fingerprint: fingerprint.to_string(),
        }])
    }

    /// The phase and memo of an item parked as [`ParkReason::NeedsPerson`] on a remembered
    /// answer, else `None`.
    pub(crate) fn remembered_park(&self) -> Option<(&PhaseName, &PhaseMemo)> {
        let needs_person = self
            .park
            .as_ref()
            .is_some_and(|park| matches!(park.reason, ParkReason::NeedsPerson { .. }));
        match &self.phase {
            PhaseState::InPhase { name, memo, .. } if needs_person && memo.parked => {
                Some((name, memo))
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::park::RetryOption;
    use crate::test_util::{gate, item, t0};

    fn step(it: &QueueItem<()>) -> Option<&PhaseStep> {
        match &it.phase {
            PhaseState::InPhase { step, .. } => Some(step),
            _ => None,
        }
    }

    #[test]
    fn an_item_goes_through_every_phase_to_done() {
        let mut it = item();
        let mut events = Vec::new();
        for phase in ["check", "run", "finish"] {
            assert!(it.advance(t0()).unwrap().is_empty());
            assert_eq!(it.current_phase().map(PhaseName::as_str), Some(phase));
            assert_eq!(step(&it), Some(&PhaseStep::Waiting));
            events.extend(it.phase_started(format!("run-{phase}"), t0()).unwrap());
            events.extend(it.phase_done(t0()).unwrap());
        }
        let done = it.advance(t0()).unwrap();
        assert_eq!(
            done,
            vec![QueueEvent::ItemDone {
                item: it.id,
                closed_by_person: false
            }]
        );
        assert!(it.is_done());
        let names: Vec<_> = events.iter().map(QueueEvent::name).collect();
        assert_eq!(
            names,
            [
                "queue.phase_started",
                "queue.phase_done",
                "queue.phase_started",
                "queue.phase_done",
                "queue.phase_started",
                "queue.phase_done"
            ]
        );
    }

    #[test]
    fn a_phase_keeps_its_run_and_clears_resume_when_it_starts() {
        let mut it = item();
        let resume = ResumeFrom {
            run_id: "old".into(),
            step: None,
        };
        it.phase = PhaseState::waiting("run".into(), Some(resume), PhaseMemo::default());
        it.phase_started("new", t0()).unwrap();
        let PhaseState::InPhase { run_id, resume, .. } = &it.phase else {
            panic!("in phase");
        };
        assert_eq!(run_id.as_deref(), Some("new"));
        assert_eq!(resume, &None);
    }

    #[test]
    fn a_gated_run_resumes_or_finishes() {
        let mut it = item();
        it.advance(t0()).unwrap();
        it.phase_started("r", t0()).unwrap();
        let events = it.phase_gated(Some(gate("r")), t0()).unwrap();
        assert_eq!(events[0].name(), "queue.item_gated");
        assert!(matches!(
            step(&it),
            Some(PhaseStep::Gated { gate: Some(_) })
        ));
        assert!(it.phase_resumed(t0()).unwrap().is_empty());
        assert_eq!(step(&it), Some(&PhaseStep::Running));
        it.phase_gated(None, t0()).unwrap();
        it.phase_done(t0()).unwrap();
        assert_eq!(step(&it), Some(&PhaseStep::Done));
    }

    #[test]
    fn a_gated_item_takes_another_gate_but_not_the_same_one_again() {
        let mut it = item();
        it.advance(t0()).unwrap();
        it.phase_started("r", t0()).unwrap();
        let at = |step: &str| {
            Some(GateWait {
                step_id: Some(step.into()),
                ..gate("r")
            })
        };
        // No gate reported, then one, then a later round of the same step.
        for gate in [None, at("s1"), at("s2")] {
            let events = it.phase_gated(gate.clone(), t0()).unwrap();
            assert_eq!(
                events,
                vec![QueueEvent::ItemGated {
                    item: it.id,
                    phase: "check".into(),
                    gate: gate.clone(),
                }]
            );
            assert_eq!(
                step(&it),
                Some(&PhaseStep::Gated {
                    gate: gate.clone().map(Box::new)
                })
            );
            let before = it.clone();
            assert!(it.phase_gated(gate, t0()).unwrap().is_empty());
            assert_eq!(it, before);
        }
    }

    #[test]
    fn illegal_moves_are_refused_and_change_nothing() {
        let mut it = item();
        let before = it.clone();
        assert!(matches!(
            it.phase_started("r", t0()),
            Err(QueueError::InvalidTransition { item, .. }) if item == before.id
        ));
        assert!(it.phase_gated(None, t0()).is_err());
        assert!(it.phase_resumed(t0()).is_err());
        assert!(it.phase_done(t0()).is_err());
        assert_eq!(it, before);

        it.advance(t0()).unwrap();
        // Waiting: can't advance, gate, resume or finish.
        assert!(it.advance(t0()).is_err());
        assert!(it.phase_gated(None, t0()).is_err());
        assert!(it.phase_resumed(t0()).is_err());
        assert!(it.phase_done(t0()).is_err());

        it.phase_started("r", t0()).unwrap();
        // Running: can't start again, advance or resume.
        assert!(it.phase_started("r2", t0()).is_err());
        assert!(it.advance(t0()).is_err());
        assert!(it.phase_resumed(t0()).is_err());
    }

    #[test]
    fn a_parked_or_done_item_refuses_every_phase_move() {
        let mut parked = item();
        parked.advance(t0()).unwrap();
        parked
            .park(
                ParkReason::Held {
                    note: "wait".into(),
                },
                t0(),
            )
            .unwrap();
        let err = parked.phase_started("r", t0()).unwrap_err();
        assert!(err.to_string().contains("parked"), "{err}");
        assert!(parked.advance(t0()).is_err());

        let mut done = item();
        done.close_as_done(t0()).unwrap();
        let err = done.advance(t0()).unwrap_err();
        assert!(err.to_string().contains("done"), "{err}");
        assert!(done.phase_started("r", t0()).is_err());
    }

    #[test]
    fn a_failed_phase_waits_again_with_no_run() {
        let mut it = item();
        it.advance(t0()).unwrap();
        assert!(it.phase_retry(t0()).is_err(), "waiting can't retry");
        it.phase_started("r", t0()).unwrap();
        assert!(it.phase_retry(t0()).unwrap().is_empty());
        assert_eq!(it.phase, PhaseState::in_phase("check", PhaseStep::Waiting));

        it.phase_started("r2", t0()).unwrap();
        it.phase_gated(None, t0()).unwrap();
        it.phase_retry(t0()).unwrap();
        assert_eq!(step(&it), Some(&PhaseStep::Waiting));

        it.park(
            ParkReason::Held {
                note: "wait".into(),
            },
            t0(),
        )
        .unwrap();
        assert!(it.phase_retry(t0()).is_err(), "a parked item can't retry");
    }

    #[test]
    fn advance_refuses_a_phase_outside_the_plan() {
        let mut it = item();
        it.phase = PhaseState::in_phase("deploy", PhaseStep::Done);
        assert!(matches!(it.advance(t0()), Err(QueueError::InvalidItem(_))));
    }

    fn memo(it: &QueueItem<()>) -> PhaseMemo {
        match &it.phase {
            PhaseState::InPhase { memo, .. } => memo.clone(),
            other => panic!("not in a phase: {other:?}"),
        }
    }

    fn remembered(outcome: RememberedOutcome) -> RememberedResult {
        RememberedResult {
            subject: "ticket-1".into(),
            phase: "check".into(),
            fingerprint: "v1".into(),
            outcome,
            run_id: Some("old-run".into()),
            recorded_at: t0(),
        }
    }

    fn advance() -> RememberedOutcome {
        RememberedOutcome::Advance { note: None }
    }

    fn questions() -> RememberedOutcome {
        RememberedOutcome::Park {
            kind: "questions".into(),
            reason: "which page?".into(),
        }
    }

    fn held() -> ParkReason {
        ParkReason::Held { note: "n".into() }
    }

    /// An item waiting in `check`.
    fn waiting_item() -> QueueItem<()> {
        let mut it = item();
        it.advance(t0()).unwrap();
        it
    }

    #[test]
    fn a_fingerprint_is_recorded_on_a_running_phase_only() {
        let mut it = waiting_item();
        assert!(it.record_fingerprint(Some("v1".into())).is_err());
        it.phase_started("r", t0()).unwrap();
        it.record_fingerprint(Some("v1".into())).unwrap();
        assert_eq!(memo(&it).fingerprint.as_deref(), Some("v1"));
        it.phase_done(t0()).unwrap();
        it.advance(t0()).unwrap();
        assert!(memo(&it).is_empty(), "leaving the phase clears it");
    }

    #[test]
    fn a_retried_phase_keeps_only_the_forced_mark() {
        for forced in [false, true] {
            let mut it = waiting_item();
            if forced {
                it.park(held(), t0()).unwrap();
                it.retry(RetryOption::RunPhaseAgain, t0()).unwrap();
            }
            it.phase_started("r", t0()).unwrap();
            it.record_fingerprint(Some("v1".into())).unwrap();
            it.phase_retry(t0()).unwrap();
            assert_eq!(memo(&it).forced, forced);
            assert_eq!(memo(&it).fingerprint, None);
        }
    }

    #[test]
    fn reusing_an_advance_moves_the_item_on_with_no_run() {
        let mut it = waiting_item();
        let events = it.reuse_result(&remembered(advance()), t0()).unwrap();
        let names: Vec<_> = events.iter().map(QueueEvent::name).collect();
        assert_eq!(names, ["queue.phase_reused", "queue.phase_done"]);
        assert!(matches!(
            &events[0],
            QueueEvent::PhaseReused { run_id: Some(run), .. } if run == "old-run"
        ));
        assert_eq!(it.phase, PhaseState::in_phase("run", PhaseStep::Waiting));

        // The last phase: the item is done.
        let mut it = waiting_item();
        it.phases = vec!["check".into()];
        let events = it.reuse_result(&remembered(advance()), t0()).unwrap();
        assert_eq!(events[2].name(), "queue.item_done");
        assert!(it.is_done());
    }

    #[test]
    fn reusing_a_park_asks_the_person_again_and_offers_no_resume() {
        let mut it = waiting_item();
        let events = it.reuse_result(&remembered(questions()), t0()).unwrap();
        let names: Vec<_> = events.iter().map(QueueEvent::name).collect();
        assert_eq!(names, ["queue.phase_reused", "queue.item_parked"]);
        let park = it.park.as_ref().unwrap();
        assert_eq!(
            park.reason,
            ParkReason::NeedsPerson {
                phase: Some("check".into()),
                run_id: Some("old-run".into()),
                kind: "questions".into(),
                message: "which page?".into(),
            }
        );
        assert_eq!(
            park.options,
            [
                RetryOption::RunPhaseAgain,
                RetryOption::StartOver,
                RetryOption::CloseAsDone
            ]
        );
        assert!(memo(&it).parked);
        assert_eq!(memo(&it).fingerprint.as_deref(), Some("v1"));
    }

    #[test]
    fn a_result_is_not_reused_where_it_does_not_apply() {
        let advance = remembered(advance());
        let parked = {
            let mut it = waiting_item();
            it.park(held(), t0()).unwrap();
            it
        };
        let mut forced = parked.clone();
        forced.retry(RetryOption::RunPhaseAgain, t0()).unwrap();
        let mut running = waiting_item();
        running.phase_started("r", t0()).unwrap();
        let mut resuming = running.clone();
        resuming.park(held(), t0()).unwrap();
        resuming
            .retry(
                RetryOption::ResumeFrom {
                    run_id: "r".into(),
                    step: None,
                },
                t0(),
            )
            .unwrap();
        let mut elsewhere = waiting_item();
        elsewhere.phase = PhaseState::in_phase("run", PhaseStep::Waiting);
        // A phase outside the plan: the move itself fails.
        let mut unplanned = waiting_item();
        unplanned.phases = vec!["run".into()];
        for mut it in [parked, forced, running, resuming, elsewhere, unplanned] {
            let before = it.clone();
            assert!(it.reuse_result(&advance, t0()).is_err(), "{before:?}");
            assert_eq!(it, before);
        }
    }

    #[test]
    fn only_a_park_on_a_remembered_answer_is_checked_again() {
        let mut it = waiting_item();
        assert!(it.mark_park_remembered().is_err(), "not parked");
        let asked = ParkReason::NeedsPerson {
            phase: Some("check".into()),
            run_id: None,
            kind: "questions".into(),
            message: "which page?".into(),
        };
        it.park(asked, t0()).unwrap();
        let before = it.clone();
        assert!(it.recheck_phase("v2", t0()).is_err(), "not marked");
        assert_eq!(it, before);

        it.mark_park_remembered().unwrap();
        let until = t0() + chrono::Duration::hours(1);
        it.mark_being_fixed("fixing", None, until, t0()).unwrap();
        let events = it.recheck_phase("v2", t0()).unwrap();
        assert_eq!(
            events,
            [QueueEvent::PhaseRechecked {
                item: it.id,
                phase: "check".into(),
                fingerprint: "v2".into(),
            }]
        );
        assert!(!it.is_parked() && it.attempts.is_empty());
        assert_eq!(it.phase, PhaseState::in_phase("check", PhaseStep::Waiting));
    }

    #[test]
    fn a_memo_is_stored_only_when_it_holds_something() {
        let plain = PhaseState::in_phase("run", PhaseStep::Waiting);
        let json = serde_json::to_value(&plain).unwrap();
        // What an older build stored: no `memo`.
        assert!(json.get("memo").is_none(), "{json}");
        assert_eq!(serde_json::from_value::<PhaseState>(json).unwrap(), plain);

        let mut it = waiting_item();
        it.phase_started("r", t0()).unwrap();
        it.record_fingerprint(Some("v1".into())).unwrap();
        let json = serde_json::to_value(&it.phase).unwrap();
        assert_eq!(json["memo"]["fingerprint"], "v1");
        let back: PhaseState = serde_json::from_value(json).unwrap();
        assert_eq!(back, it.phase);
    }

    #[test]
    fn starts_are_counted_for_the_phases_run_until_it_starts() {
        let mut it = waiting_item();
        assert!(it.record_start("r", StartOutcome::Failed, t0()).is_err());
        it.phase_started("r", t0()).unwrap();
        assert_eq!(it.starts(), None);
        assert!(it
            .record_start("other", StartOutcome::Failed, t0())
            .is_err());

        let later = t0() + chrono::Duration::seconds(5);
        for (outcome, failed, settled) in [
            (StartOutcome::Failed, 1, true),
            (StartOutcome::Started, 1, false),
            (StartOutcome::Transient, 1, true),
            (StartOutcome::Failed, 2, true),
        ] {
            it.record_start("r", outcome, later).unwrap();
            let expected = StartTries {
                failed,
                settled,
                at: later,
            };
            assert_eq!(it.starts(), Some(&expected), "{outcome:?}");
        }

        it.clear_starts("other");
        assert!(it.starts().is_some(), "another run's start changes nothing");
        it.clear_starts("r");
        assert_eq!(it.starts(), None);

        // A new run of the phase, and the next phase, begin at zero.
        it.record_start("r", StartOutcome::Failed, t0()).unwrap();
        let mut next = it.clone();
        it.phase_retry(t0()).unwrap();
        assert_eq!(it.starts(), None);
        next.phase_done(t0()).unwrap();
        next.advance(t0()).unwrap();
        assert_eq!(next.starts(), None);
    }

    #[test]
    fn a_skipped_phase_moves_the_item_on_with_its_note() {
        let mut waiting = waiting_item();
        let mut running = waiting.clone();
        running.phase_started("r", t0()).unwrap();
        let mut gated = running.clone();
        gated.phase_gated(None, t0()).unwrap();
        for (it, run_id) in [
            (&mut waiting, None),
            (&mut running, Some("r")),
            (&mut gated, Some("r")),
        ] {
            let note = Some("going on".to_string());
            let events = it
                .skip_phase(run_id, "no such workflow", note.clone(), t0())
                .unwrap();
            assert_eq!(
                events,
                [QueueEvent::PhaseSkipped {
                    item: it.id,
                    phase: "check".into(),
                    run_id: run_id.map(str::to_string),
                    error: "no such workflow".into(),
                    note,
                }]
            );
            assert_eq!(it.phase, PhaseState::in_phase("run", PhaseStep::Waiting));
        }

        // The last phase: the item is done.
        let mut it = waiting_item();
        it.phases = vec!["check".into()];
        let events = it.skip_phase(None, "e", None, t0()).unwrap();
        assert_eq!(events[1].name(), "queue.item_done");
        assert!(it.is_done());
    }

    #[test]
    fn a_phase_that_cannot_be_skipped_is_left_as_it_is() {
        let mut parked = waiting_item();
        parked.park(held(), t0()).unwrap();
        let mut done = waiting_item();
        done.phase_started("r", t0()).unwrap();
        done.phase_done(t0()).unwrap();
        // A phase outside the plan: the move itself fails.
        let mut unplanned = waiting_item();
        unplanned.phases = vec!["run".into()];
        for mut it in [item(), parked, done, unplanned] {
            let before = it.clone();
            assert!(it.skip_phase(None, "e", None, t0()).is_err(), "{before:?}");
            assert_eq!(it, before);
        }
    }

    #[test]
    fn a_gate_place_is_the_items_and_ranks_ahead_of_every_position() {
        let pool = PoolKey::new("merge");
        let mut it = waiting_item();
        it.position = 3;
        assert!(
            it.record_gate_pool(Some(pool.clone())).is_err(),
            "the phase has no run yet"
        );
        it.phase_started("r", t0()).unwrap();
        assert_eq!(it.gate_place(), None, "a run keeps its place by default");
        assert_eq!(it.line_priority(&pool), 3);

        it.record_gate_pool(Some(pool.clone())).unwrap();
        let place = it.gate_place().expect("the run gives its place back");
        assert_eq!(place.pool, pool);
        let holder = Holder::queue_item(it.id.to_string(), "check");
        assert_eq!(place.holder, holder);
        assert_eq!(place.priority, it.line_priority(&pool));
        assert!(place.priority < 0);
        assert_eq!(it.line_priority(&PoolKey::new("agent")), 3);

        // Two such runs keep queue order between them.
        let mut later = it.clone();
        later.position = 4;
        assert!(place.priority < later.line_priority(&pool));

        // The next phase starts with nothing recorded.
        it.phase_done(t0()).unwrap();
        it.advance(t0()).unwrap();
        assert_eq!(it.gate_place(), None);
    }

    #[test]
    fn states_round_trip_through_json() {
        for state in [
            PhaseState::Pending,
            PhaseState::in_phase(
                "run",
                PhaseStep::Gated {
                    gate: Some(Box::new(gate("r"))),
                },
            ),
            PhaseState::Done {
                closed_by_person: true,
                at: t0(),
            },
        ] {
            let json = serde_json::to_string(&state).unwrap();
            assert_eq!(serde_json::from_str::<PhaseState>(&json).unwrap(), state);
        }
    }
}
