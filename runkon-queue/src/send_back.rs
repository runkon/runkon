//! Sending an item back to an earlier phase, with a record of why.
//!
//! A phase's run can end with "this item has to go through an earlier phase again", such as
//! a merge that finds the base moved and needs the item prepared again. The host answers the
//! run's ending with [`RunVerdict::SendBack`](crate::RunVerdict::SendBack), or, while the
//! item waits for its phase, calls [`QueueItem::send_back`] and writes the item with
//! [`QueueStore::update`](crate::QueueStore::update). The item goes straight to waiting, with
//! no run, in the named earlier phase. It is never parked on the way.
//!
//! Each send-back stores a [`SendBack`] on the item ([`QueueItem::send_backs`], oldest
//! first): where it came from (the phase, the run and the time, which the queue fills in)
//! and the host's [`SendBackReason`] (a kind for code, a text for people and agents, JSON
//! details of the host's own, and whether the phase goes on from the work that is there).
//! The host gets the records on the item it is handed when it creates the phase's next run,
//! and passes them to the run.
//!
//! Rules:
//!
//! - The phase must be one of the item's phases and come before the current one; anything
//!   else is [`QueueError::InvalidSendBack`]. So is an empty kind or text.
//! - A send-back isn't a failed attempt, and the earlier phase starts with fresh attempts.
//! - The phases that run again on the way back to the phase that sent the item back, that
//!   phase included, don't reuse a [remembered](crate::PhaseDef::remembered()) result.
//! - The item keeps its position, its dependencies, its `after` hold and its base conflict.
//! - [`PhaseDef::max_send_backs`] limits how many times an item is sent back to a phase. The
//!   send-back past it parks the item for a person, as
//!   [`ParkReason::NeedsPerson`](crate::ParkReason::NeedsPerson) with the record's kind and
//!   text, and keeps the record. A person's retry keeps the records but stops
//!   [counting](SendBack::counted) them, so the limits start again.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::item::{truncate, QueueItem};
use crate::park::{options_without_resume, recommended_options, ParkReason};
use crate::phase::{PhaseDef, PhaseName, Phases};
use crate::remember::PhaseMemo;
use crate::state::{PhaseState, PhaseStep};

/// Whether the phase an item is sent back to goes on from the work that is there or starts
/// fresh. The queue only hands it on: the host acts on it when it creates the phase's run.
///
/// A client must accept a value it doesn't know.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SendBackStart {
    /// Go on from the work that is there.
    #[default]
    Continue,
    /// Start the phase's work fresh.
    Fresh,
}

impl SendBackStart {
    /// The value's text, as it is stored: `continue` or `fresh`.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Continue => "continue",
            Self::Fresh => "fresh",
        }
    }

    /// The value for `text`, as [`as_str`](Self::as_str) gives it; `None` for any other.
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "continue" => Some(Self::Continue),
            "fresh" => Some(Self::Fresh),
            _ => None,
        }
    }
}

/// Why the host sends an item back: its part of a [`SendBack`]. Neither `kind` nor `text`
/// may be empty.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct SendBackReason {
    /// A short label code can act on, such as `base_moved`.
    pub kind: String,
    /// What happened, for people and agents.
    pub text: String,
    /// The host's own JSON, such as the files in conflict. The queue stores it and hands it
    /// on, and never reads it. `null` when there is none.
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub details: serde_json::Value,
    /// Whether the phase goes on from the work that is there or starts fresh.
    #[serde(default)]
    pub start: SendBackStart,
}

impl SendBackReason {
    /// A reason of `kind` with `text`, no details, going on from the work that is there.
    pub fn new(kind: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            text: text.into(),
            details: serde_json::Value::Null,
            start: SendBackStart::Continue,
        }
    }

    /// The reason with the host's `details`.
    pub fn with_details(mut self, details: serde_json::Value) -> Self {
        self.details = details;
        self
    }

    /// The reason, saying how the phase starts.
    pub fn starting(mut self, start: SendBackStart) -> Self {
        self.start = start;
        self
    }
}

/// One send-back of an item to an earlier phase, as the item keeps it
/// ([`QueueItem::send_backs`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct SendBack {
    /// The phase the item was in.
    pub from: PhaseName,
    /// The phase it was sent back to.
    pub to: PhaseName,
    /// The run that sent it back; `None` for an item sent back while it waited
    /// ([`QueueItem::send_back`]).
    pub run_id: Option<String>,
    /// When, truncated to whole microseconds.
    pub at: DateTime<Utc>,
    /// The host's reason.
    pub reason: SendBackReason,
    /// Whether the record counts towards [`PhaseDef::max_send_backs`] and the pass on which
    /// remembered results aren't reused. A person's retry stops counting every record so far;
    /// the record stays as history. `true` when absent from JSON.
    #[serde(default = "default_true")]
    pub counted: bool,
}

pub(crate) fn default_true() -> bool {
    true
}

impl SendBack {
    /// A counted record of a send-back from `from` to `to` by `run_id`, at `at`.
    pub(crate) fn record(
        from: PhaseName,
        to: PhaseName,
        run_id: Option<String>,
        at: DateTime<Utc>,
        reason: SendBackReason,
    ) -> Self {
        Self {
            from,
            to,
            run_id,
            at: truncate(at),
            reason,
            counted: true,
        }
    }

    /// A record as a store reads it back. For backends.
    pub fn stored(
        from: PhaseName,
        to: PhaseName,
        run_id: Option<String>,
        at: DateTime<Utc>,
        reason: SendBackReason,
        counted: bool,
    ) -> Self {
        Self {
            from,
            to,
            run_id,
            at,
            reason,
            counted,
        }
    }
}

/// Who sends the item back, which says where it may be.
#[derive(Clone, Copy)]
enum Sender<'a> {
    /// The host, while the item waits for its phase.
    Waiting,
    /// The runner, for the phase's run `run_id`, which ended. Offer to resume it at the limit
    /// only when it is `resumable`.
    Ended { run_id: &'a str, resumable: bool },
}

impl<P> QueueItem<P> {
    /// The item's send-backs to `phase`, oldest first.
    pub fn send_backs_to<'a>(&'a self, phase: &'a PhaseName) -> impl Iterator<Item = &'a SendBack> {
        self.send_backs
            .iter()
            .filter(move |record| &record.to == phase)
    }

    /// How many [counted](SendBack::counted) send-backs to `phase` the item has.
    pub(crate) fn counted_send_backs_to(&self, phase: &PhaseName) -> usize {
        self.send_backs_to(phase)
            .filter(|record| record.counted)
            .count()
    }

    /// Whether `phase` runs again because of the item's last send-back: the last record is
    /// counted, and `phase` is the one it went back to, the one it came from, or one in
    /// between. Such a phase reuses no remembered result.
    pub(crate) fn in_send_back_pass(&self, phase: &PhaseName) -> bool {
        let Some(last) = self.send_backs.last().filter(|record| record.counted) else {
            return false;
        };
        let index = |name: &PhaseName| self.phases.iter().position(|p| p == name);
        match (index(&last.to), index(phase), index(&last.from)) {
            (Some(to), Some(at), Some(from)) => to <= at && at <= from,
            _ => false,
        }
    }

    /// Stop counting every send-back so far, for a person's retry: the records stay.
    pub(crate) fn uncount_send_backs(&mut self) {
        for record in &mut self.send_backs {
            record.counted = false;
        }
    }

    /// Send the item, which waits for its phase, back to the earlier phase `to`, for
    /// `reason`, at `now`. The host calls it when it finds out while the item waits that it
    /// must go back, and writes the item with
    /// [`QueueStore::update`](crate::QueueStore::update).
    ///
    /// The item gets a [`SendBack`] with no run and waits in `to`, with no run, nothing to
    /// resume and fresh attempts. Its position, dependencies, `after` hold and base conflict
    /// stay. Past `to`'s [`max_send_backs`](PhaseDef::max_send_backs) it is parked for a
    /// person instead, with the record's kind and text, and the record is kept.
    ///
    /// Returns [`QueueEvent::ItemSentBack`], or [`QueueEvent::ItemParked`] at the limit.
    /// Errors, changing nothing: [`QueueError::InvalidTransition`] when the item is parked or
    /// done; [`QueueError::InvalidSendBack`] for an empty kind or text, an item that isn't
    /// waiting in a phase or that has a live claim at `now` (the runner may be starting it),
    /// and a `to` that isn't one of the item's phases or the host's `phases`, or doesn't come
    /// before the current phase.
    pub fn send_back(
        &mut self,
        phases: &Phases,
        to: &PhaseName,
        reason: SendBackReason,
        now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.send_back_by(phases, to, reason, Sender::Waiting, now)
    }

    /// Send the item back to `to` because the phase's run `run_id` ended with
    /// [`RunVerdict::SendBack`](crate::RunVerdict::SendBack). As [`send_back`](Self::send_back),
    /// for an item that is running or gated; at the limit, resuming the run is offered only
    /// when it is `resumable`.
    pub(crate) fn send_back_ended(
        &mut self,
        phases: &Phases,
        to: &PhaseName,
        reason: SendBackReason,
        run_id: &str,
        resumable: bool,
        now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.send_back_by(phases, to, reason, Sender::Ended { run_id, resumable }, now)
    }

    fn send_back_by(
        &mut self,
        phases: &Phases,
        to: &PhaseName,
        reason: SendBackReason,
        sender: Sender<'_>,
        now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.ensure_movable("be sent back")?;
        let id = self.id;
        let refuse = |why: String| QueueError::InvalidSendBack {
            item: id,
            reason: why,
        };
        if reason.kind.trim().is_empty() {
            return Err(refuse("a send-back needs a kind".into()));
        }
        if reason.text.trim().is_empty() {
            return Err(refuse("a send-back needs a text".into()));
        }
        let PhaseState::InPhase {
            name: from, step, ..
        } = &self.phase
        else {
            return Err(refuse(format!(
                "it is {}, not in a phase",
                self.phase.describe()
            )));
        };
        let from = from.clone();
        let in_place = match sender {
            Sender::Waiting => *step == PhaseStep::Waiting,
            Sender::Ended { .. } => {
                matches!(step, PhaseStep::Running | PhaseStep::Gated { .. })
            }
        };
        if !in_place {
            return Err(refuse(format!("it is {}", self.phase.describe())));
        }
        if matches!(sender, Sender::Waiting) && self.has_live_claim(truncate(now)) {
            return Err(refuse(format!(
                "it is claimed, and may be starting phase {from}"
            )));
        }
        let def = self.check_target(phases, &from, to)?;

        let run_id = match sender {
            Sender::Waiting => None,
            Sender::Ended { run_id, .. } => Some(run_id.to_string()),
        };
        let record = SendBack::record(from.clone(), to.clone(), run_id.clone(), now, reason);
        let at_limit = self.counted_send_backs_to(to) >= def.max_send_backs as usize;
        if at_limit {
            let park = ParkReason::needs_person(
                &from,
                run_id,
                record.reason.kind.clone(),
                record.reason.text.clone(),
            );
            let options = match sender {
                Sender::Ended {
                    resumable: false, ..
                } => options_without_resume(&park, &self.phase),
                _ => recommended_options(&park, &self.phase),
            };
            let events = self.park_with_options(park, options, now)?;
            self.send_backs.push(record);
            return Ok(events);
        }
        self.send_backs.push(record.clone());
        self.phase = PhaseState::waiting(to.clone(), None, PhaseMemo::default());
        self.attempts.clear();
        Ok(vec![QueueEvent::ItemSentBack {
            item: self.id,
            from,
            to: to.clone(),
            record,
        }])
    }

    /// The definition of `to`, which must be one of the item's phases and come before
    /// `from`, and one of the host's `phases`.
    fn check_target<'p>(
        &self,
        phases: &'p Phases,
        from: &PhaseName,
        to: &PhaseName,
    ) -> Result<&'p PhaseDef, QueueError> {
        let id = self.id;
        let refuse = |why: String| QueueError::InvalidSendBack {
            item: id,
            reason: why,
        };
        let index = |name: &PhaseName| self.phases.iter().position(|p| p == name);
        let Some(target) = index(to) else {
            return Err(refuse(format!(
                "phase {to} is not one of the item's phases"
            )));
        };
        let Some(current) = index(from) else {
            return Err(refuse(format!(
                "its current phase {from} is not one of its phases"
            )));
        };
        if target == current {
            return Err(refuse(format!(
                "phase {to} is the phase it is in, not an earlier one"
            )));
        }
        if target > current {
            return Err(refuse(format!(
                "phase {to} comes after phase {from}, the phase it is in"
            )));
        }
        phases
            .get(to)
            .ok_or_else(|| refuse(format!("phase {to} is not one of the host's phases")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::claim::{Attempt, AttemptEnd, Claimant};
    use crate::item::NewItem;
    use crate::park::RetryOption;
    use crate::test_util::{claim_until, item, t0};
    use chrono::Duration;

    fn phases(check: u32, run: u32) -> Phases {
        Phases::new(vec![
            PhaseDef::new("check", "check-ticket", "check").with_max_send_backs(check),
            PhaseDef::new("run", "ticket-to-pr", "agent").with_max_send_backs(run),
            PhaseDef::new("finish", "verify-and-merge", "merge"),
        ])
        .expect("valid phases")
    }

    fn name(n: &str) -> PhaseName {
        PhaseName::new(n)
    }

    fn reason() -> SendBackReason {
        SendBackReason::new("base_moved", "the base moved")
    }

    /// An item running in `phase` with run `r`.
    fn running(phase: &str) -> QueueItem<()> {
        let mut it = item();
        it.phase = PhaseState::in_phase(phase, PhaseStep::Running);
        if let PhaseState::InPhase { run_id, .. } = &mut it.phase {
            *run_id = Some("r".into());
        }
        it
    }

    fn waiting(phase: &str) -> QueueItem<()> {
        let mut it = item();
        it.phase = PhaseState::in_phase(phase, PhaseStep::Waiting);
        it
    }

    fn invalid(result: Result<Vec<QueueEvent>, QueueError>) -> String {
        match result {
            Err(QueueError::InvalidSendBack { reason, .. }) => reason,
            other => panic!("expected InvalidSendBack, got {other:?}"),
        }
    }

    #[test]
    fn a_running_item_waits_in_the_earlier_phase_with_a_record() {
        let mut it = running("finish");
        it.attempts.push(Attempt {
            claimant: Claimant::agent("a"),
            run_id: None,
            started: t0(),
            ended: t0(),
            end: AttemptEnd::Expired,
        });
        let at = t0() + Duration::nanoseconds(1_500);
        let events = it
            .send_back_ended(&phases(3, 3), &name("run"), reason(), "r", true, at)
            .unwrap();
        assert_eq!(it.phase, PhaseState::in_phase("run", PhaseStep::Waiting));
        assert!(it.attempts.is_empty(), "fresh attempts");
        assert!(it.park.is_none());
        let record = SendBack {
            from: name("finish"),
            to: name("run"),
            run_id: Some("r".into()),
            at: t0() + Duration::nanoseconds(1_000),
            reason: reason(),
            counted: true,
        };
        assert_eq!(it.send_backs, vec![record.clone()]);
        assert_eq!(
            events,
            vec![QueueEvent::ItemSentBack {
                item: it.id,
                from: name("finish"),
                to: name("run"),
                record,
            }]
        );
    }

    #[test]
    fn an_empty_kind_or_text_is_refused_and_nothing_changes() {
        for (kind, text, why) in [
            ("", "t", "a send-back needs a kind"),
            ("  ", "t", "a send-back needs a kind"),
            ("k", "", "a send-back needs a text"),
            ("k", " \n", "a send-back needs a text"),
        ] {
            let mut it = running("finish");
            let before = it.clone();
            let got = invalid(it.send_back_ended(
                &phases(3, 3),
                &name("run"),
                SendBackReason::new(kind, text),
                "r",
                true,
                t0(),
            ));
            assert_eq!(got, why);
            assert_eq!(it, before);
        }
    }

    #[test]
    fn an_unknown_current_or_later_phase_is_refused() {
        let phases = phases(3, 3);
        let mut it = running("run");
        let before = it.clone();
        let msg = invalid(it.send_back_ended(&phases, &name("nope"), reason(), "r", true, t0()));
        assert_eq!(msg, "phase nope is not one of the item's phases");
        let msg = invalid(it.send_back_ended(&phases, &name("run"), reason(), "r", true, t0()));
        assert_eq!(msg, "phase run is the phase it is in, not an earlier one");
        let msg = invalid(it.send_back_ended(&phases, &name("finish"), reason(), "r", true, t0()));
        assert_eq!(
            msg,
            "phase finish comes after phase run, the phase it is in"
        );
        assert_eq!(it, before);
        let err = it
            .send_back_ended(&phases, &name("finish"), reason(), "r", true, t0())
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "queue item {} can't be sent back: phase finish comes after phase run, the \
                 phase it is in",
                it.id
            )
        );
    }

    #[test]
    fn a_phase_the_item_skips_is_refused() {
        let mut it = NewItem::new((), vec!["run".into(), "finish".into()]).into_item(0, t0());
        it.phase = PhaseState::in_phase("finish", PhaseStep::Running);
        let msg =
            invalid(it.send_back_ended(&phases(3, 3), &name("check"), reason(), "r", true, t0()));
        assert_eq!(msg, "phase check is not one of the item's phases");
    }

    #[test]
    fn the_limit_is_per_phase_and_parks_for_a_person_with_the_record() {
        let phases = phases(1, 2);
        let mut it = running("finish");
        it.send_back_ended(&phases, &name("check"), reason(), "r", true, t0())
            .unwrap();
        // Back to finish, then to run twice: run's limit is 2.
        for n in 0..2 {
            it.phase = PhaseState::in_phase("finish", PhaseStep::Running);
            let events = it
                .send_back_ended(&phases, &name("run"), reason(), "r", true, t0())
                .unwrap();
            assert!(
                matches!(events[..], [QueueEvent::ItemSentBack { .. }]),
                "send-back {n} to run"
            );
        }
        // A second one to check is past its limit of 1.
        it.phase = PhaseState::in_phase("finish", PhaseStep::Running);
        if let PhaseState::InPhase { run_id, .. } = &mut it.phase {
            *run_id = Some("r2".into());
        }
        let late = SendBackReason::new("base_moved_again", "the base moved again");
        let events = it
            .send_back_ended(&phases, &name("check"), late, "r2", false, t0())
            .unwrap();
        let park = it.park.as_ref().expect("parked at the limit");
        assert_eq!(
            park.reason,
            ParkReason::NeedsPerson {
                phase: Some(name("finish")),
                run_id: Some("r2".into()),
                kind: "base_moved_again".into(),
                message: "the base moved again".into(),
            }
        );
        assert!(!park
            .options
            .iter()
            .any(|o| matches!(o, RetryOption::ResumeFrom { .. })));
        assert!(matches!(events[..], [QueueEvent::ItemParked { .. }]));
        assert_eq!(it.current_phase(), Some(&name("finish")), "keeps its phase");
        assert_eq!(it.send_backs.len(), 4, "the record is kept");
        assert_eq!(it.counted_send_backs_to(&name("check")), 2);
        assert_eq!(it.counted_send_backs_to(&name("run")), 2);

        // A person's retry resets the counts and keeps the records.
        it.retry(RetryOption::RunPhaseAgain, t0()).unwrap();
        assert_eq!(it.send_backs.len(), 4);
        assert_eq!(it.counted_send_backs_to(&name("check")), 0);
        it.phase = PhaseState::in_phase("finish", PhaseStep::Running);
        let events = it
            .send_back_ended(&phases, &name("check"), reason(), "r", true, t0())
            .unwrap();
        assert!(matches!(events[..], [QueueEvent::ItemSentBack { .. }]));
    }

    /// An item with one counted send-back to `check` (limit 1), parked in `finish` and
    /// retried with `retry`, a person's, or with the host's `retry_automatically`; then the
    /// retry's events and those of a second send-back to `check`.
    fn retried_and_sent_back_again(
        by_person: bool,
    ) -> (QueueItem<()>, Vec<QueueEvent>, Vec<QueueEvent>) {
        let phases = phases(1, 3);
        let mut it = running("finish");
        it.send_back_ended(&phases, &name("check"), reason(), "r", true, t0())
            .unwrap();
        assert_eq!(it.counted_send_backs_to(&name("check")), 1);
        it.phase = PhaseState::in_phase("finish", PhaseStep::Running);
        let failed = ParkReason::Failed {
            phase: Some(name("finish")),
            run_id: None,
            error: "the forge is down".into(),
        };
        it.park_with_options(failed, vec![RetryOption::RunPhaseAgain], t0())
            .unwrap();
        let retried = if by_person {
            it.retry(RetryOption::RunPhaseAgain, t0())
        } else {
            it.retry_automatically(RetryOption::RunPhaseAgain, t0())
        }
        .unwrap();
        it.phase = PhaseState::in_phase("finish", PhaseStep::Running);
        let sent = it
            .send_back_ended(&phases, &name("check"), reason(), "r", true, t0())
            .unwrap();
        (it, retried, sent)
    }

    #[test]
    fn an_automatic_retry_keeps_the_send_backs_counted_so_the_limit_parks() {
        let (it, retried, sent) = retried_and_sent_back_again(false);
        assert_eq!(
            retried,
            vec![QueueEvent::ItemRetried {
                item: it.id,
                option: RetryOption::RunPhaseAgain,
                by_person: false,
            }]
        );
        assert!(matches!(sent[..], [QueueEvent::ItemParked { .. }]));
        let park = it.park.as_ref().expect("parked at the limit");
        assert!(
            matches!(park.reason, ParkReason::NeedsPerson { .. }),
            "{:?}",
            park.reason
        );
        assert_eq!(it.counted_send_backs_to(&name("check")), 2);
    }

    #[test]
    fn a_persons_retry_uncounts_the_send_backs_so_the_item_is_sent_back() {
        let (it, retried, sent) = retried_and_sent_back_again(true);
        assert_eq!(
            retried,
            vec![QueueEvent::ItemRetried {
                item: it.id,
                option: RetryOption::RunPhaseAgain,
                by_person: true,
            }]
        );
        assert!(matches!(sent[..], [QueueEvent::ItemSentBack { .. }]));
        assert!(it.park.is_none());
        assert_eq!(it.phase, PhaseState::in_phase("check", PhaseStep::Waiting));
        assert_eq!(it.counted_send_backs_to(&name("check")), 1);
    }

    #[test]
    fn a_limit_of_zero_always_parks() {
        let mut it = running("finish");
        let events = it
            .send_back_ended(&phases(0, 3), &name("check"), reason(), "r", true, t0())
            .unwrap();
        assert!(matches!(events[..], [QueueEvent::ItemParked { .. }]));
        assert!(it.is_parked());
    }

    #[test]
    fn a_waiting_item_is_sent_back_with_no_run() {
        let mut it = waiting("finish");
        it.position = 7;
        let events = it
            .send_back(&phases(3, 3), &name("check"), reason(), t0())
            .unwrap();
        assert!(matches!(events[..], [QueueEvent::ItemSentBack { .. }]));
        assert_eq!(it.phase, PhaseState::in_phase("check", PhaseStep::Waiting));
        assert_eq!(it.send_backs[0].run_id, None);
        assert_eq!(it.position, 7);
    }

    #[test]
    fn the_waiting_operation_refuses_an_item_that_is_not_waiting_or_is_claimed() {
        let phases = phases(3, 3);
        let mut it = running("finish");
        let msg = invalid(it.send_back(&phases, &name("check"), reason(), t0()));
        assert_eq!(msg, "it is running in phase finish");

        let mut pending = item();
        let msg = invalid(pending.send_back(&phases, &name("check"), reason(), t0()));
        assert_eq!(msg, "it is pending, not in a phase");

        let mut claimed = waiting("finish");
        claimed.claim = Some(claim_until(&claimed, t0() + Duration::minutes(5)));
        let before = claimed.clone();
        let msg = invalid(claimed.send_back(&phases, &name("check"), reason(), t0()));
        assert_eq!(msg, "it is claimed, and may be starting phase finish");
        assert_eq!(claimed, before);

        // A claim whose lease ran out doesn't stop it.
        let mut expired = waiting("finish");
        expired.claim = Some(claim_until(&expired, t0() - Duration::minutes(5)));
        assert!(expired
            .send_back(&phases, &name("check"), reason(), t0())
            .is_ok());

        // The runner's own path doesn't take a waiting item.
        let mut idle = waiting("finish");
        let msg = invalid(idle.send_back_ended(&phases, &name("check"), reason(), "r", true, t0()));
        assert_eq!(msg, "it is waiting in phase finish");
    }

    #[test]
    fn a_parked_or_done_item_is_refused() {
        let phases = phases(3, 3);
        let mut parked = waiting("finish");
        parked
            .park(ParkReason::Held { note: "n".into() }, t0())
            .unwrap();
        assert!(matches!(
            parked.send_back(&phases, &name("check"), reason(), t0()),
            Err(QueueError::InvalidTransition { .. })
        ));
        let mut done = item();
        done.close_as_done(t0()).unwrap();
        assert!(matches!(
            done.send_back(&phases, &name("check"), reason(), t0()),
            Err(QueueError::InvalidTransition { .. })
        ));
    }

    #[test]
    fn the_pass_covers_the_phases_from_the_target_to_the_sender() {
        let mut it = running("finish");
        assert!(!it.in_send_back_pass(&name("check")));
        it.send_back_ended(&phases(3, 3), &name("run"), reason(), "r", true, t0())
            .unwrap();
        assert!(!it.in_send_back_pass(&name("check")));
        assert!(it.in_send_back_pass(&name("run")));
        assert!(it.in_send_back_pass(&name("finish")));
        it.uncount_send_backs();
        assert!(!it.in_send_back_pass(&name("run")));
    }

    #[test]
    fn a_sent_back_item_has_started() {
        let mut it = running("run");
        it.send_back_ended(&phases(3, 3), &name("check"), reason(), "r", true, t0())
            .unwrap();
        assert!(it.has_started(&[], t0()));
        // A send-back from a preparatory phase isn't a start.
        let mut prep = running("run");
        prep.send_back_ended(&phases(3, 3), &name("check"), reason(), "r", true, t0())
            .unwrap();
        let preparatory = [name("check"), name("run")];
        assert!(!prep.has_started(&preparatory, t0()));
        // A person's retry stops counting it.
        it.uncount_send_backs();
        assert!(!it.has_started(&[], t0()));
    }

    #[test]
    fn a_record_round_trips_and_reads_as_counted_without_the_field() {
        let record = SendBack::record(
            name("finish"),
            name("run"),
            Some("r".into()),
            t0(),
            reason()
                .with_details(serde_json::json!({ "files": ["a.rs"] }))
                .starting(SendBackStart::Fresh),
        );
        let json = serde_json::to_value(&record).unwrap();
        assert_eq!(json["reason"]["start"], "fresh");
        assert_eq!(
            serde_json::from_value::<SendBack>(json.clone()).unwrap(),
            record
        );
        let mut bare = json;
        bare.as_object_mut().unwrap().remove("counted");
        bare["reason"].as_object_mut().unwrap().remove("details");
        bare["reason"].as_object_mut().unwrap().remove("start");
        let read: SendBack = serde_json::from_value(bare).unwrap();
        assert!(read.counted);
        assert_eq!(read.reason.details, serde_json::Value::Null);
        assert_eq!(read.reason.start, SendBackStart::Continue);
        let plain = serde_json::to_value(reason()).unwrap();
        assert!(plain.get("details").is_none());
    }

    #[test]
    fn start_text_round_trips() {
        for start in [SendBackStart::Continue, SendBackStart::Fresh] {
            assert_eq!(SendBackStart::parse(start.as_str()), Some(start));
        }
        assert_eq!(SendBackStart::parse("other"), None);
    }
}
