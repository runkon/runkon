//! Parking an item for a person, the retry options they get, and being-fixed marks.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::after::AfterEnd;
use crate::claim::Attempt;
use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::item::{ItemId, QueueItem};
use crate::phase::PhaseName;
use crate::remember::PhaseMemo;
use crate::state::{PhaseState, ResumeFrom};

runkon_pool::__schema_twin! {
    /// Why an item is parked and what a person may do about it.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Park {
        /// Why.
        pub reason: ParkReason,
        /// What a person may do, the recommended option first. Never empty.
        pub options: Vec<RetryOption>,
        /// When the item was parked.
        pub since: DateTime<Utc>,
        /// A mark that someone is fixing the cause, while it counts.
        pub being_fixed: Option<BeingFixed>,
    }
}

runkon_pool::__schema_twin! {
    omitted("other_reason");
    /// Why an item was parked. Neutral: a host's own reasons (a sign-off, "already fixed",
    /// "not ready") go in [`NeedsPerson`](Self::NeedsPerson) with the host's label as `kind`.
    ///
    /// A client must accept a `reason` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "reason", rename_all = "snake_case")]
    #[non_exhaustive]
    pub enum ParkReason {
        /// A phase's run failed or could not be started.
        Failed {
            /// The phase, when the item was in one.
            phase: Option<PhaseName>,
            /// The run that failed or never started, when there was one.
            run_id: Option<String>,
            /// What went wrong.
            error: String,
        },
        /// The host wants a person to look: a sign-off, a question, a check that can't
        /// decide.
        NeedsPerson {
            /// The phase, when the item was in one.
            phase: Option<PhaseName>,
            /// The run that asked, when there was one.
            run_id: Option<String>,
            /// The host's label for the request, such as `sign_off`.
            kind: String,
            /// What the person is asked.
            message: String,
        },
        /// Claims on the item failed or expired `max_attempts` times.
        AttemptsExhausted {
            /// Every attempt, oldest first: who claimed, the run, and why it ended.
            attempts: Vec<Attempt>,
        },
        /// The item waited for another item that failed, left or needs a person.
        AfterEnded {
            /// The other item.
            item: ItemId,
            /// How its wait ended.
            end: AfterEnd,
            /// Why the other item was parked when the hold ended. A copy: retrying or
            /// removing that item later doesn't change it. It nests when the other item was
            /// itself parked with `AfterEnded`, keeping at most
            /// [`MAX_AFTER_REASONS`](Self::MAX_AFTER_REASONS) reasons below this one; the
            /// deepest ones in a longer chain are dropped. `None` when the other item left
            /// the queue, for a park stored before this field existed, and at that limit.
            ///
            /// Serialized as `other_reason`, because `reason` is this enum's tag.
            #[serde(
                rename = "other_reason",
                default,
                skip_serializing_if = "Option::is_none"
            )]
            reason: Option<Box<ParkReason>>,
        },
        /// A person held the item.
        Held {
            /// Why.
            note: String,
        },
        /// The phase's run died (its engine's lease ran out) more often than the runner's
        /// `max_resumes` allows, so the runner stopped resuming it and failed it.
        RunDied {
            /// The phase.
            phase: PhaseName,
            /// The run (the root of its run tree).
            run_id: String,
            /// How many of its resumes counted towards `max_resumes` before the runner gave
            /// up: all but those after which a run that waited for a person was back at a
            /// gate ([`RunnerConfig::max_resumes`](crate::RunnerConfig::max_resumes)).
            resumes: u32,
            /// Why the host's last attempt to resume it failed, if it did.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            last_error: Option<String>,
        },
    }
}

impl ParkReason {
    /// How many nested reasons [`end_after`](QueueItem::end_after) keeps in an
    /// [`AfterEnded`](Self::AfterEnded). Each one is a level of JSON, and `serde_json`
    /// refuses to read more than 128, so an unbounded chain could be stored and never
    /// read again.
    pub const MAX_AFTER_REASONS: usize = 32;

    /// Drop the reasons nested more than `keep` deep below this one.
    pub(crate) fn keep_after_reasons(&mut self, keep: usize) {
        if let Self::AfterEnded { reason, .. } = self {
            match reason {
                Some(inner) if keep > 0 => inner.keep_after_reasons(keep - 1),
                _ => *reason = None,
            }
        }
    }

    /// [`NeedsPerson`](Self::NeedsPerson) in `phase`.
    pub(crate) fn needs_person(
        phase: &PhaseName,
        run_id: Option<String>,
        kind: String,
        message: String,
    ) -> Self {
        Self::NeedsPerson {
            phase: Some(phase.clone()),
            run_id,
            kind,
            message,
        }
    }

    /// [`Failed`](Self::Failed) in `phase`.
    pub(crate) fn failed(phase: &PhaseName, run_id: Option<String>, error: String) -> Self {
        Self::Failed {
            phase: Some(phase.clone()),
            run_id,
            error,
        }
    }

    /// The run the reason names, if any: the failed or asking run, or the last attempt's.
    /// `None` for [`AfterEnded`](Self::AfterEnded): the other item's run isn't this item's.
    pub fn run_id(&self) -> Option<&str> {
        match self {
            Self::Failed { run_id, .. } | Self::NeedsPerson { run_id, .. } => run_id.as_deref(),
            Self::AttemptsExhausted { attempts } => {
                attempts.iter().rev().find_map(|a| a.run_id.as_deref())
            }
            Self::RunDied { run_id, .. } => Some(run_id),
            Self::AfterEnded { .. } | Self::Held { .. } => None,
        }
    }
}

runkon_pool::__schema_twin! {
    /// What a person may do with a parked item.
    ///
    /// A client must accept an `option` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "option", rename_all = "snake_case")]
    pub enum RetryOption {
        /// Resume the phase's run, from `step` or from the step that stopped it.
        ResumeFrom {
            /// The run to resume.
            run_id: String,
            /// The step to resume from; `None` re-runs the step that stopped the run.
            step: Option<String>,
        },
        /// Run the current phase again from its start, in a new run.
        RunPhaseAgain,
        /// Go back to the first planned phase.
        StartOver,
        /// Close the item as done.
        CloseAsDone,
    }
}

impl RetryOption {
    /// Whether choosing `chosen` takes this offered option: the same option, or for
    /// [`ResumeFrom`](Self::ResumeFrom) the same run from any step.
    fn admits(&self, chosen: &RetryOption) -> bool {
        match (self, chosen) {
            (Self::ResumeFrom { run_id: a, .. }, Self::ResumeFrom { run_id: b, .. }) => a == b,
            _ => self == chosen,
        }
    }
}

/// The retry options for an item parked for `reason` at `phase`, the recommended one
/// first:
///
/// - in a phase with a run (named by the reason, else the phase's own): resume that run,
///   then run the phase again, start over, close as done;
/// - in a phase with no run: run the phase again, start over, close as done;
/// - pending or done: start over, close as done.
pub fn recommended_options(reason: &ParkReason, phase: &PhaseState) -> Vec<RetryOption> {
    match phase {
        PhaseState::InPhase { run_id, .. } => {
            let run = reason
                .run_id()
                .map(str::to_string)
                .or_else(|| run_id.clone());
            let mut options = Vec::with_capacity(4);
            if let Some(run_id) = run {
                options.push(RetryOption::ResumeFrom { run_id, step: None });
            }
            options.extend([
                RetryOption::RunPhaseAgain,
                RetryOption::StartOver,
                RetryOption::CloseAsDone,
            ]);
            options
        }
        PhaseState::Pending | PhaseState::Done { .. } => {
            vec![RetryOption::StartOver, RetryOption::CloseAsDone]
        }
    }
}

/// The [recommended options](recommended_options) without resuming a run, for a run that
/// can't be resumed.
pub(crate) fn options_without_resume(reason: &ParkReason, phase: &PhaseState) -> Vec<RetryOption> {
    let mut options = recommended_options(reason, phase);
    options.retain(|option| !matches!(option, RetryOption::ResumeFrom { .. }));
    options
}

/// A mark that someone is fixing what parked an item, until a time.
///
/// While it counts, the item's [`Wait`](crate::Wait) is
/// [`BeingFixed`](crate::Wait::BeingFixed) rather than a person request, and it keeps
/// holding the items waiting for it with `after` instead of ending their holds. Once it
/// runs out the item is a person request again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct BeingFixed {
    /// What is being done.
    pub note: String,
    /// Who is doing it, when known.
    pub by: Option<String>,
    /// When the mark was set.
    pub since: DateTime<Utc>,
    /// When it runs out.
    pub until: DateTime<Utc>,
}

impl BeingFixed {
    /// Whether the mark still counts at `now`: `until` is after `now`.
    pub fn counts_at(&self, now: DateTime<Utc>) -> bool {
        self.until > now
    }
}

/// Waiting in phase `name`, put there by a person's retry: it runs whatever result is
/// remembered.
fn forced_phase(name: PhaseName) -> PhaseState {
    PhaseState::waiting(name, None, PhaseMemo::forced(None))
}

impl<P> QueueItem<P> {
    /// Park the item for `reason` with the [recommended options](recommended_options).
    ///
    /// Returns [`QueueEvent::ItemParked`]. Errors: [`QueueError::InvalidTransition`] when
    /// the item is done or already parked.
    pub fn park(
        &mut self,
        reason: ParkReason,
        now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        let options = recommended_options(&reason, &self.phase);
        self.park_with_options(reason, options, now)
    }

    /// Park the item for `reason`, offering `options` (the recommended first) instead of
    /// the default ones.
    ///
    /// Returns [`QueueEvent::ItemParked`]. Errors: [`QueueError::InvalidTransition`] when
    /// the item is done or already parked, or `options` is empty.
    pub fn park_with_options(
        &mut self,
        reason: ParkReason,
        options: Vec<RetryOption>,
        now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.ensure_movable("be parked")?;
        if options.is_empty() {
            return Err(QueueError::transition(
                self.id,
                "offering no retry options",
                "be parked",
            ));
        }
        self.park = Some(Park {
            reason: reason.clone(),
            options: options.clone(),
            since: now,
            being_fixed: None,
        });
        Ok(vec![QueueEvent::ItemParked {
            item: self.id,
            reason,
            options,
        }])
    }

    /// A person retries the parked item with `option`, which the park must offer (for
    /// [`ResumeFrom`](RetryOption::ResumeFrom), the same run from any step).
    ///
    /// The retry clears the park, the item's `after` hold and its attempts (a person's
    /// retry gives fresh attempts), and stops counting the item's
    /// [send-backs](QueueItem::send_backs), which it keeps, so their limits start again.
    /// Then:
    ///
    /// - resume: the current phase waits, set to resume the run;
    /// - run again: the current phase waits, with no run (a pending item stays pending);
    /// - start over: the first planned phase waits;
    /// - close: the item is done, closed by a person.
    ///
    /// The phase the retry lands on runs even when a [remembered](crate::PhaseDef::remembered())
    /// result matches; later phases reuse theirs as usual.
    ///
    /// Returns [`QueueEvent::ItemRetried`] (with `by_person: true`), and
    /// [`QueueEvent::ItemDone`] for a close.
    /// Errors: [`QueueError::InvalidTransition`] when the item isn't parked, the option
    /// isn't offered, or a resume is asked of an item in no phase. Nothing changes on error.
    ///
    /// For a retry the host makes by itself, use
    /// [`retry_automatically`](Self::retry_automatically).
    pub fn retry(
        &mut self,
        option: RetryOption,
        now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.retry_by(option, now, true)
    }

    /// The host retries the parked item with `option` by itself, with nobody asking: for
    /// example a merge that failed on an outage of the forge.
    ///
    /// The checks, errors and effects are [`retry`](Self::retry)'s: the option must be
    /// offered, the park, the `after` hold and the attempts are cleared, and the phase the
    /// retry lands on runs whatever result is remembered. The one difference: the item's
    /// [send-backs](QueueItem::send_backs) keep counting as they did, so
    /// [`max_send_backs`](crate::PhaseDef::max_send_backs) goes on applying and an item
    /// can't be sent back without end. A close is still recorded as closed by a person, as
    /// `retry`'s is.
    ///
    /// Returns [`QueueEvent::ItemRetried`] with `by_person: false`, and
    /// [`QueueEvent::ItemDone`] for a close. Nothing changes on error. `runkon-ops` and
    /// `runkon-http` offer only a person's retry.
    pub fn retry_automatically(
        &mut self,
        option: RetryOption,
        now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.retry_by(option, now, false)
    }

    /// [`retry`](Self::retry) by a person or, with `by_person` false, by the host, which
    /// leaves the send-backs counted.
    fn retry_by(
        &mut self,
        option: RetryOption,
        now: DateTime<Utc>,
        by_person: bool,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.check_retry(&option)?;
        self.park = None;
        self.after = None;
        self.attempts.clear();
        if by_person {
            self.uncount_send_backs();
        }
        self.apply_retry(option, now, by_person)
    }

    /// Check that the item is parked and offers `option`.
    pub(crate) fn check_retry(&self, option: &RetryOption) -> Result<(), QueueError> {
        let Some(park) = &self.park else {
            return Err(self.refuse("be retried"));
        };
        if !park.options.iter().any(|o| o.admits(option)) {
            return Err(QueueError::transition(
                self.id,
                "parked without that retry option",
                "be retried",
            ));
        }
        if matches!(option, RetryOption::ResumeFrom { .. })
            && !matches!(self.phase, PhaseState::InPhase { .. })
        {
            return Err(self.refuse("resume a run"));
        }
        Ok(())
    }

    /// Set the phase for `option`, on an item that is no longer parked. `by_person` goes
    /// into the event.
    pub(crate) fn apply_retry(
        &mut self,
        option: RetryOption,
        now: DateTime<Utc>,
        by_person: bool,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        let mut events = vec![QueueEvent::ItemRetried {
            item: self.id,
            option: option.clone(),
            by_person,
        }];
        match option {
            RetryOption::ResumeFrom { run_id, step } => {
                let PhaseState::InPhase { name, .. } = &self.phase else {
                    return Err(self.refuse("resume a run"));
                };
                let memo = PhaseMemo::forced(self.phase.fingerprint_for_resume(&run_id));
                let resume = ResumeFrom { run_id, step };
                self.phase = PhaseState::waiting(name.clone(), Some(resume), memo);
            }
            RetryOption::RunPhaseAgain => {
                if let PhaseState::InPhase { name, .. } = &self.phase {
                    self.phase = forced_phase(name.clone());
                }
            }
            RetryOption::StartOver => {
                let first = self
                    .phases
                    .first()
                    .cloned()
                    .ok_or_else(|| QueueError::InvalidItem("the phase plan is empty".into()))?;
                self.phase = forced_phase(first);
            }
            RetryOption::CloseAsDone => {
                self.phase = PhaseState::Done {
                    closed_by_person: true,
                    at: now,
                };
                events.push(QueueEvent::ItemDone {
                    item: self.id,
                    closed_by_person: true,
                });
            }
        }
        Ok(events)
    }

    /// A person closes the item as done, parked or not. Clears any park and `after` hold.
    ///
    /// Returns [`QueueEvent::ItemDone`]. Errors: [`QueueError::InvalidTransition`] when the
    /// item is already done.
    pub fn close_as_done(&mut self, now: DateTime<Utc>) -> Result<Vec<QueueEvent>, QueueError> {
        if self.is_done() {
            return Err(QueueError::transition(self.id, "done", "be closed"));
        }
        self.park = None;
        self.after = None;
        self.phase = PhaseState::Done {
            closed_by_person: true,
            at: now,
        };
        Ok(vec![QueueEvent::ItemDone {
            item: self.id,
            closed_by_person: true,
        }])
    }

    /// Mark the parked item as being fixed until `until`, replacing any earlier mark.
    ///
    /// Errors: [`QueueError::InvalidTransition`] when the item isn't parked or `until` is
    /// not after `now`.
    pub fn mark_being_fixed(
        &mut self,
        note: impl Into<String>,
        by: Option<String>,
        until: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        if until <= now {
            return Err(QueueError::transition(
                self.id,
                "given a mark that has already run out",
                "be marked as being fixed",
            ));
        }
        let Some(park) = &mut self.park else {
            return Err(self.refuse("be marked as being fixed"));
        };
        park.being_fixed = Some(BeingFixed {
            note: note.into(),
            by,
            since: now,
            until,
        });
        Ok(())
    }

    /// Remove the item's being-fixed mark. Returns whether there was one.
    pub fn clear_being_fixed(&mut self) -> bool {
        self.park
            .as_mut()
            .and_then(|park| park.being_fixed.take())
            .is_some()
    }

    /// The item's being-fixed mark, if it is parked with one that counts at `now`.
    pub fn being_fixed_at(&self, now: DateTime<Utc>) -> Option<&BeingFixed> {
        self.park
            .as_ref()
            .and_then(|park| park.being_fixed.as_ref())
            .filter(|mark| mark.counts_at(now))
    }

    /// Whether the item is parked with a being-fixed mark that no longer counts at `now`.
    pub(crate) fn mark_ran_out(&self, now: DateTime<Utc>) -> bool {
        self.park
            .as_ref()
            .and_then(|park| park.being_fixed.as_ref())
            .is_some_and(|mark| !mark.counts_at(now))
    }

    /// End the item's being-fixed mark when it no longer counts at `now`: take it off the
    /// park and return [`QueueEvent::BeingFixedEnded`] with the park's reason and options.
    /// Returns `None` and changes nothing when the item isn't parked, has no mark, or has
    /// one that still counts.
    pub(crate) fn end_run_out_mark(&mut self, now: DateTime<Utc>) -> Option<QueueEvent> {
        if !self.mark_ran_out(now) {
            return None;
        }
        let park = self.park.as_mut()?;
        let mark = park.being_fixed.take()?;
        Some(QueueEvent::BeingFixedEnded {
            item: self.id,
            mark,
            reason: park.reason.clone(),
            options: park.options.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::after::After;
    use crate::claim::{AttemptEnd, Claimant};
    use crate::state::PhaseStep;
    use crate::test_util::{item, t0};
    use chrono::Duration;

    fn failed(run: Option<&str>) -> ParkReason {
        ParkReason::Failed {
            phase: Some("run".into()),
            run_id: run.map(str::to_string),
            error: "boom".into(),
        }
    }

    fn running_item() -> QueueItem<()> {
        let mut it = item();
        it.advance(t0()).unwrap();
        it.phase_started("run-1", t0()).unwrap();
        it
    }

    #[test]
    fn a_failure_with_a_run_recommends_resume_first() {
        let opts = recommended_options(
            &failed(Some("run-1")),
            &PhaseState::in_phase("run", PhaseStep::Running),
        );
        assert_eq!(
            opts,
            vec![
                RetryOption::ResumeFrom {
                    run_id: "run-1".into(),
                    step: None
                },
                RetryOption::RunPhaseAgain,
                RetryOption::StartOver,
                RetryOption::CloseAsDone,
            ]
        );
    }

    #[test]
    fn the_phase_run_is_used_when_the_reason_names_none() {
        let phase = PhaseState::InPhase {
            name: "run".into(),
            step: PhaseStep::Running,
            run_id: Some("phase-run".into()),
            resume: None,
            memo: PhaseMemo::default(),
        };
        let opts = recommended_options(&ParkReason::Held { note: "n".into() }, &phase);
        assert_eq!(
            opts[0],
            RetryOption::ResumeFrom {
                run_id: "phase-run".into(),
                step: None
            }
        );
    }

    #[test]
    fn a_failure_without_a_run_recommends_running_the_phase_again() {
        let opts = recommended_options(
            &failed(None),
            &PhaseState::in_phase("run", PhaseStep::Waiting),
        );
        assert_eq!(opts[0], RetryOption::RunPhaseAgain);
        assert_eq!(opts.len(), 3);
    }

    #[test]
    fn a_pending_item_recommends_starting_over() {
        let opts = recommended_options(&failed(None), &PhaseState::Pending);
        assert_eq!(opts, vec![RetryOption::StartOver, RetryOption::CloseAsDone]);
    }

    #[test]
    fn attempts_exhausted_resumes_the_last_attempts_run() {
        let attempt = |run: Option<&str>| Attempt {
            claimant: Claimant::agent("a"),
            run_id: run.map(str::to_string),
            started: t0(),
            ended: t0(),
            end: AttemptEnd::Expired,
        };
        let reason = ParkReason::AttemptsExhausted {
            attempts: vec![
                attempt(Some("first")),
                attempt(Some("second")),
                attempt(None),
            ],
        };
        assert_eq!(reason.run_id(), Some("second"));
    }

    #[test]
    fn a_run_that_died_too_often_recommends_resuming_it_first() {
        let it = running_item();
        let reason = ParkReason::RunDied {
            phase: "check".into(),
            run_id: "root-1".into(),
            resumes: 3,
            last_error: None,
        };
        assert_eq!(reason.run_id(), Some("root-1"));
        let options = recommended_options(&reason, &it.phase);
        assert_eq!(
            options[0],
            RetryOption::ResumeFrom {
                run_id: "root-1".into(),
                step: None
            }
        );
        assert_eq!(options.len(), 4);
        let json = serde_json::to_value(&reason).unwrap();
        assert_eq!(json["reason"], "run_died");
        assert_eq!(serde_json::from_value::<ParkReason>(json).unwrap(), reason);
    }

    #[test]
    fn parking_records_reason_options_and_time() {
        let mut it = running_item();
        let events = it.park(failed(Some("run-1")), t0()).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].name(), "queue.item_parked");
        let park = it.park.as_ref().unwrap();
        assert_eq!(park.since, t0());
        assert_eq!(park.reason, failed(Some("run-1")));
        assert!(matches!(park.options[0], RetryOption::ResumeFrom { .. }));
        // The phase is kept where it stopped.
        assert!(matches!(
            it.phase,
            PhaseState::InPhase {
                step: PhaseStep::Running,
                ..
            }
        ));
    }

    #[test]
    fn parking_twice_or_a_done_item_is_refused() {
        let mut it = running_item();
        it.park(failed(None), t0()).unwrap();
        assert!(it.park(failed(None), t0()).is_err());

        let mut done = item();
        done.close_as_done(t0()).unwrap();
        assert!(done.park(failed(None), t0()).is_err());
    }

    #[test]
    fn a_host_may_offer_its_own_options_but_not_none() {
        let mut it = running_item();
        assert!(it.park_with_options(failed(None), vec![], t0()).is_err());
        it.park_with_options(failed(None), vec![RetryOption::CloseAsDone], t0())
            .unwrap();
        assert_eq!(it.park.unwrap().options, vec![RetryOption::CloseAsDone]);
    }

    #[test]
    fn resume_waits_with_the_run_to_resume() {
        let mut it = running_item();
        it.park(failed(Some("run-1")), t0()).unwrap();
        it.attempts.push(Attempt {
            claimant: Claimant::agent("a"),
            run_id: None,
            started: t0(),
            ended: t0(),
            end: AttemptEnd::Expired,
        });
        it.after = Some(After {
            item: ItemId::new(),
            then: None,
            phase: None,
            since: t0(),
        });
        let chosen = RetryOption::ResumeFrom {
            run_id: "run-1".into(),
            step: Some("build".into()),
        };
        let events = it.retry(chosen.clone(), t0()).unwrap();
        assert_eq!(
            events,
            vec![QueueEvent::ItemRetried {
                item: it.id,
                option: chosen,
                by_person: true,
            }]
        );
        assert!(it.park.is_none() && it.after.is_none() && it.attempts.is_empty());
        assert_eq!(
            it.phase,
            PhaseState::waiting(
                "check".into(),
                Some(ResumeFrom {
                    run_id: "run-1".into(),
                    step: Some("build".into())
                }),
                PhaseMemo::forced(None),
            )
        );
    }

    #[test]
    fn a_resume_keeps_the_start_fingerprint_of_the_phases_own_run_only() {
        for (failed_run, kept) in [("run-1", Some("v1")), ("child-run", None)] {
            let mut it = running_item();
            it.record_fingerprint(Some("v1".into())).unwrap();
            it.park(failed(Some(failed_run)), t0()).unwrap();
            let resume = RetryOption::ResumeFrom {
                run_id: failed_run.into(),
                step: None,
            };
            it.retry(resume, t0()).unwrap();
            it.phase_started(failed_run, t0()).unwrap();
            let PhaseState::InPhase { memo, .. } = &it.phase else {
                panic!("in phase");
            };
            assert_eq!(memo, &PhaseMemo::forced(kept.map(str::to_string)));
        }
    }

    #[test]
    fn a_pending_item_told_to_run_again_is_in_no_phase_to_force() {
        let mut it = item();
        it.park_with_options(failed(None), vec![RetryOption::RunPhaseAgain], t0())
            .unwrap();
        it.retry(RetryOption::RunPhaseAgain, t0()).unwrap();
        assert_eq!(it.phase, PhaseState::Pending);
    }

    #[test]
    fn run_again_start_over_and_close() {
        let mut it = running_item();
        it.park(failed(Some("run-1")), t0()).unwrap();
        it.retry(RetryOption::RunPhaseAgain, t0()).unwrap();
        assert_eq!(it.phase, forced_phase("check".into()));

        let mut it = running_item();
        it.phase = PhaseState::in_phase("finish", PhaseStep::Running);
        it.park(failed(None), t0()).unwrap();
        it.retry(RetryOption::StartOver, t0()).unwrap();
        assert_eq!(it.phase, forced_phase("check".into()));

        let mut it = running_item();
        it.park(failed(None), t0()).unwrap();
        let events = it.retry(RetryOption::CloseAsDone, t0()).unwrap();
        assert_eq!(events[1].name(), "queue.item_done");
        assert_eq!(
            it.phase,
            PhaseState::Done {
                closed_by_person: true,
                at: t0()
            }
        );
    }

    #[test]
    fn a_retry_not_offered_or_on_an_unparked_item_is_refused() {
        let mut it = running_item();
        assert!(it.retry(RetryOption::RunPhaseAgain, t0()).is_err());
        it.park_with_options(failed(None), vec![RetryOption::CloseAsDone], t0())
            .unwrap();
        let before = it.clone();
        assert!(it.retry(RetryOption::StartOver, t0()).is_err());
        assert!(it
            .retry(
                RetryOption::ResumeFrom {
                    run_id: "x".into(),
                    step: None
                },
                t0()
            )
            .is_err());
        assert_eq!(it, before);
    }

    #[test]
    fn an_automatic_retry_is_refused_as_a_retry_is_and_changes_nothing() {
        let mut it = running_item();
        it.send_backs.push(crate::send_back::SendBack::record(
            "run".into(),
            "check".into(),
            Some("run-0".into()),
            t0(),
            crate::send_back::SendBackReason::new("base_moved", "the base moved"),
        ));
        assert!(it.send_backs[0].counted);
        let refused = |it: &mut QueueItem<()>, option: RetryOption| {
            let before = it.clone();
            let by_person = it.clone().retry(option.clone(), t0()).unwrap_err();
            let automatic = it.retry_automatically(option, t0()).unwrap_err();
            assert!(matches!(automatic, QueueError::InvalidTransition { .. }));
            assert_eq!(format!("{automatic:?}"), format!("{by_person:?}"));
            assert_eq!(automatic.to_string(), by_person.to_string());
            assert_eq!(*it, before, "nothing changes");
        };
        // Not parked.
        refused(&mut it, RetryOption::RunPhaseAgain);
        // Parked without the option.
        it.park_with_options(failed(None), vec![RetryOption::CloseAsDone], t0())
            .unwrap();
        refused(&mut it, RetryOption::StartOver);
        refused(
            &mut it,
            RetryOption::ResumeFrom {
                run_id: "x".into(),
                step: None,
            },
        );
        assert!(it.send_backs[0].counted, "the send-back still counts");
    }

    #[test]
    fn resume_of_another_run_is_refused() {
        let mut it = running_item();
        it.park(failed(Some("run-1")), t0()).unwrap();
        assert!(it
            .retry(
                RetryOption::ResumeFrom {
                    run_id: "run-2".into(),
                    step: None
                },
                t0()
            )
            .is_err());
    }

    #[test]
    fn close_as_done_works_parked_or_not_but_not_twice() {
        let mut it = item();
        it.close_as_done(t0()).unwrap();
        assert!(it.is_done());
        assert!(it.close_as_done(t0()).is_err());

        let mut it = running_item();
        it.park(failed(None), t0()).unwrap();
        it.close_as_done(t0()).unwrap();
        assert!(it.is_done() && !it.is_parked());
    }

    #[test]
    fn being_fixed_marks_count_until_they_run_out() {
        let mut it = running_item();
        let until = t0() + Duration::hours(1);
        assert!(it.mark_being_fixed("fixing", None, until, t0()).is_err());
        it.park(failed(None), t0()).unwrap();
        assert!(it.mark_being_fixed("late", None, t0(), t0()).is_err());
        it.mark_being_fixed("fixing CI", Some("dana".into()), until, t0())
            .unwrap();
        let mark = it.being_fixed_at(t0()).expect("counts");
        assert_eq!(mark.by.as_deref(), Some("dana"));
        assert!(mark.counts_at(until - Duration::seconds(1)));
        assert!(!mark.counts_at(until));
        assert!(it.being_fixed_at(until).is_none());
        assert!(it.clear_being_fixed());
        assert!(!it.clear_being_fixed());
    }

    #[test]
    fn a_mark_that_ran_out_is_ended_once_with_the_park() {
        let mut it = running_item();
        assert_eq!(it.end_run_out_mark(t0()), None, "not parked");
        it.park(failed(Some("r")), t0()).unwrap();
        assert_eq!(it.end_run_out_mark(t0()), None, "no mark");
        let until = t0() + Duration::hours(1);
        it.mark_being_fixed("fixing CI", Some("dana".into()), until, t0())
            .unwrap();
        let before = it.clone();
        assert_eq!(it.end_run_out_mark(until - Duration::seconds(1)), None);
        assert_eq!(it, before, "a mark that counts stays");

        let park = it.park.clone().unwrap();
        let event = it.end_run_out_mark(until).expect("ran out at until");
        assert_eq!(
            event,
            QueueEvent::BeingFixedEnded {
                item: it.id,
                mark: park.being_fixed.clone().unwrap(),
                reason: park.reason.clone(),
                options: park.options.clone(),
            }
        );
        let left = it.park.as_ref().expect("still parked");
        assert_eq!(left.being_fixed, None);
        assert_eq!(left.reason, park.reason);
        assert_eq!(it.end_run_out_mark(until), None, "ended once");
    }

    /// The park of an item that waited for one parked with `reason`.
    fn after_ended(end: AfterEnd, reason: Option<ParkReason>) -> ParkReason {
        ParkReason::AfterEnded {
            item: ItemId::new(),
            end,
            reason: reason.map(Box::new),
        }
    }

    #[test]
    fn park_reasons_round_trip() {
        for reason in [
            failed(Some("r")),
            ParkReason::NeedsPerson {
                phase: None,
                run_id: None,
                kind: "sign_off".into(),
                message: "please sign".into(),
            },
            ParkReason::AttemptsExhausted { attempts: vec![] },
            after_ended(AfterEnd::OtherLeft, None),
            after_ended(AfterEnd::OtherFailed, Some(failed(Some("r")))),
            after_ended(
                AfterEnd::OtherNeedsPerson,
                Some(after_ended(AfterEnd::OtherFailed, Some(failed(None)))),
            ),
            ParkReason::Held { note: "n".into() },
        ] {
            let json = serde_json::to_string(&reason).unwrap();
            assert_eq!(serde_json::from_str::<ParkReason>(&json).unwrap(), reason);
        }
    }

    #[test]
    fn an_ended_hold_stores_the_other_reason_only_when_there_is_one() {
        let none = after_ended(AfterEnd::OtherFailed, None);
        let json = serde_json::to_value(&none).unwrap();
        assert!(json.get("other_reason").is_none(), "{json}");
        // What a build without the field stored.
        assert_eq!(serde_json::from_value::<ParkReason>(json).unwrap(), none);

        let some = after_ended(AfterEnd::OtherFailed, Some(failed(Some("r"))));
        let json = serde_json::to_value(&some).unwrap();
        assert_eq!(json["reason"], "after_ended");
        assert_eq!(json["other_reason"]["reason"], "failed");
    }

    #[test]
    fn an_ended_hold_names_no_run_of_its_own() {
        let other = failed(Some("r"));
        assert_eq!(other.run_id(), Some("r"));
        let reason = after_ended(AfterEnd::OtherFailed, Some(other));
        assert_eq!(reason.run_id(), None);
    }
}
