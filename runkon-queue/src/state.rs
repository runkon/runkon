//! Where an item is in its phases, and the moves between them.
//!
//! An item is `Pending`, then in each planned phase in turn (waiting, running, maybe gated,
//! done), then `Done`. Parking ([`park`](crate::park)) sits beside this: a parked item keeps
//! its [`PhaseState`], which "resume" and "run the phase again" need, and refuses every
//! phase move until a person retries or closes it.

use chrono::{DateTime, Utc};
use runkon_flow::types::GateWait;
use serde::{Deserialize, Serialize};

use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::item::QueueItem;
use crate::phase::PhaseName;

/// How far an item got in its current phase.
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

/// Where a retried phase resumes: the run to resume and, optionally, the step to resume
/// from (else the step that stopped it).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeFrom {
    /// The run to resume.
    pub run_id: String,
    /// The step to resume from; `None` re-runs the step that stopped the run.
    pub step: Option<String>,
}

/// Which phase an item is in, and how far it got.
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
    },
    /// Finished its last phase, or closed by a person.
    Done {
        /// Whether a person closed it rather than it finishing its phases.
        closed_by_person: bool,
        /// When.
        at: DateTime<Utc>,
    },
}

impl PhaseState {
    /// In phase `name` at `step`, with no run and nothing to resume.
    pub fn in_phase(name: impl Into<PhaseName>, step: PhaseStep) -> Self {
        Self::InPhase {
            name: name.into(),
            step,
            run_id: None,
            resume: None,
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
    /// `resume`, which the start used.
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
        } = &mut self.phase
        {
            let run_id = run_id.into();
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

    /// The phase's run waits at a gate: running → gated.
    ///
    /// Returns [`QueueEvent::ItemGated`]. Errors: [`QueueError::InvalidTransition`] unless
    /// the item is running and not parked.
    pub fn phase_gated(
        &mut self,
        gate: Option<GateWait>,
        _now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.ensure_movable("wait at a gate")?;
        if let PhaseState::InPhase {
            name,
            step: step @ PhaseStep::Running,
            ..
        } = &mut self.phase
        {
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
    /// run. No event (the claim's end reports the attempt).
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
            ..
        } = &self.phase
        {
            self.phase = PhaseState::in_phase(name.clone(), PhaseStep::Waiting);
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::park::ParkReason;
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
        it.phase = PhaseState::InPhase {
            name: "run".into(),
            step: PhaseStep::Waiting,
            run_id: None,
            resume: Some(ResumeFrom {
                run_id: "old".into(),
                step: None,
            }),
        };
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
