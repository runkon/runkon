//! `after` holds: an item waits until another item is done.
//!
//! A hold may target any item that isn't done, other than the item itself, and may not
//! close a cycle. It is released when the other item is done, and ends, with a reason,
//! when the other item fails, leaves the queue or needs a person. An item whose run only
//! waits at a gate keeps holding (the gate is part of a run that is still going), and so
//! does a parked item with a being-fixed mark that still counts.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::item::{ItemId, QueueItem};
use crate::park::{ParkReason, RetryOption};
use crate::remember::PhaseMemo;
use crate::state::PhaseState;

/// An item's hold on another item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct After {
    /// The item it waits for.
    pub item: ItemId,
    /// What to do when that item is done: the retry option a person chose with the hold,
    /// or `None` to carry on where the item is.
    pub then: Option<RetryOption>,
    /// When the hold was set.
    #[cfg_attr(feature = "utoipa", schema(value_type = String, format = DateTime))]
    pub since: DateTime<Utc>,
}

/// How a hold ended without the other item finishing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum AfterEnd {
    /// The other item is parked because its run failed.
    OtherFailed,
    /// The other item left the queue.
    OtherLeft,
    /// The other item is parked for any other reason, so a person must act on it.
    OtherNeedsPerson,
}

/// Where a hold stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum AfterStatus {
    /// The other item is still on its way (waiting, running, gated, or parked with a
    /// being-fixed mark that counts).
    Holding,
    /// The other item is done; [`release_after`](QueueItem::release_after) applies.
    Released,
    /// The hold ended; [`end_after`](QueueItem::end_after) parks the item, given this and
    /// the other item's park reason.
    Ended(AfterEnd),
}

/// What the `after` checks need to know of a target item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AfterTarget {
    /// Whether it is done.
    pub done: bool,
    /// The item it waits for, if it has a hold of its own.
    pub after: Option<ItemId>,
}

impl AfterTarget {
    /// The target facts of `item`.
    pub fn of<Q>(item: &QueueItem<Q>) -> Self {
        Self {
            done: item.is_done(),
            after: item.after.as_ref().map(|a| a.item),
        }
    }
}

/// Where `after` stands, given the other item as a store reads it now (`None` when it is
/// no longer in the store). An item whose id isn't `after.item` counts as absent.
pub fn after_status<Q>(
    after: &After,
    other: Option<&QueueItem<Q>>,
    now: DateTime<Utc>,
) -> AfterStatus {
    let Some(other) = other.filter(|o| o.id == after.item) else {
        return AfterStatus::Ended(AfterEnd::OtherLeft);
    };
    if other.is_done() {
        return AfterStatus::Released;
    }
    let Some(park) = &other.park else {
        return AfterStatus::Holding;
    };
    if park.being_fixed.as_ref().is_some_and(|m| m.counts_at(now)) {
        return AfterStatus::Holding;
    }
    match park.reason {
        ParkReason::Failed { .. } | ParkReason::RunDied { .. } => {
            AfterStatus::Ended(AfterEnd::OtherFailed)
        }
        _ => AfterStatus::Ended(AfterEnd::OtherNeedsPerson),
    }
}

/// Check that `item` may wait for `other`: not itself, `other` in the queue and not done,
/// and no cycle through the targets' own holds. `lookup` reads an item's target facts,
/// `None` when it isn't in the queue.
fn check_after(
    item: ItemId,
    other: ItemId,
    mut lookup: impl FnMut(&ItemId) -> Result<Option<AfterTarget>, QueueError>,
) -> Result<(), QueueError> {
    if other == item {
        return Err(QueueError::InvalidAfter(format!(
            "item {item} can't wait for itself"
        )));
    }
    let target = lookup(&other)?
        .ok_or_else(|| QueueError::InvalidAfter(format!("item {other} is not in the queue")))?;
    if target.done {
        return Err(QueueError::InvalidAfter(format!(
            "item {other} is already done"
        )));
    }
    let mut seen = HashSet::from([other]);
    let mut next = target.after;
    while let Some(id) = next {
        if id == item {
            return Err(QueueError::InvalidAfter(format!(
                "waiting for {other} would close a cycle back to {item}"
            )));
        }
        if !seen.insert(id) {
            break;
        }
        next = lookup(&id)?.and_then(|t| t.after);
    }
    Ok(())
}

impl<P> QueueItem<P> {
    /// Hold the item until `other` is done, then carry on where it is.
    ///
    /// `lookup` reads another item's [`AfterTarget`] (from a store, or a list in a test),
    /// `None` when it isn't in the queue. Replaces any earlier hold.
    ///
    /// Errors: [`QueueError::InvalidAfter`] for the item itself, a missing or done target,
    /// or a cycle; [`QueueError::InvalidTransition`] when the item is parked (use
    /// [`retry_after`](Self::retry_after)) or done; and `lookup`'s own errors.
    pub fn set_after(
        &mut self,
        other: ItemId,
        lookup: impl FnMut(&ItemId) -> Result<Option<AfterTarget>, QueueError>,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        self.ensure_movable("wait for another item")?;
        check_after(self.id, other, lookup)?;
        self.after = Some(After {
            item: other,
            then: None,
            since: now,
        });
        Ok(())
    }

    /// A person retries the parked item with `option` once `other` is done (`retry
    /// --after`). The option must be offered, as for [`retry`](Self::retry).
    ///
    /// Clears the park and the attempts, sets the current phase waiting with no run, and
    /// holds the item on `other` with `then = option`, which
    /// [`release_after`](Self::release_after) applies. No event: the retry's event comes
    /// at release.
    ///
    /// Errors: those of [`retry`](Self::retry) and [`set_after`](Self::set_after).
    pub fn retry_after(
        &mut self,
        option: RetryOption,
        other: ItemId,
        lookup: impl FnMut(&ItemId) -> Result<Option<AfterTarget>, QueueError>,
        now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.check_retry(&option)?;
        check_after(self.id, other, lookup)?;
        self.park = None;
        self.attempts.clear();
        if let PhaseState::InPhase { name, .. } = &self.phase {
            // The release applies the option once the phase's run is gone from here, so a
            // resume of that run takes its start fingerprint along.
            let fingerprint = match &option {
                RetryOption::ResumeFrom { run_id, .. } => self.phase.fingerprint_for_resume(run_id),
                _ => None,
            };
            let memo = PhaseMemo {
                fingerprint,
                ..PhaseMemo::default()
            };
            self.phase = PhaseState::waiting(name.clone(), None, memo);
        }
        self.after = Some(After {
            item: other,
            then: Some(option),
            since: now,
        });
        Ok(Vec::new())
    }

    /// The other item is done: drop the hold and apply its `then` option, if any.
    ///
    /// Returns the retry's events ([`QueueEvent::ItemRetried`], and
    /// [`QueueEvent::ItemDone`] for a close), or none. Errors:
    /// [`QueueError::InvalidTransition`] when the item has no hold or is parked or done.
    pub fn release_after(&mut self, now: DateTime<Utc>) -> Result<Vec<QueueEvent>, QueueError> {
        self.ensure_movable("be released from a hold")?;
        let Some(after) = self.after.clone() else {
            return Err(QueueError::transition(
                self.id,
                "holding on nothing",
                "be released",
            ));
        };
        let events = match after.then {
            Some(option) => self.apply_retry(option, now)?,
            None => Vec::new(),
        };
        self.after = None;
        Ok(events)
    }

    /// The hold ended with `end`: drop it and park the item with
    /// [`ParkReason::AfterEnded`].
    ///
    /// `reason` is why the other item is parked, kept in the park; pass `None` when it left
    /// the queue. Of a chain of `AfterEnded` reasons, the park keeps the first
    /// [`ParkReason::MAX_AFTER_REASONS`].
    ///
    /// Returns [`QueueEvent::ItemParked`]. Errors: [`QueueError::InvalidTransition`] when
    /// the item has no hold or is parked or done.
    pub fn end_after(
        &mut self,
        end: AfterEnd,
        reason: Option<ParkReason>,
        now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.ensure_movable("end a hold")?;
        let Some(after) = self.after.take() else {
            return Err(QueueError::transition(
                self.id,
                "holding on nothing",
                "end a hold",
            ));
        };
        let reason = reason.map(|mut reason| {
            reason.keep_after_reasons(ParkReason::MAX_AFTER_REASONS - 1);
            Box::new(reason)
        });
        self.park(
            ParkReason::AfterEnded {
                item: after.item,
                end,
                reason,
            },
            now,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::PhaseStep;
    use crate::test_util::{item, t0};
    use chrono::Duration;
    use std::collections::HashMap;

    type Items = HashMap<ItemId, QueueItem<()>>;

    fn lookup(
        items: &Items,
    ) -> impl FnMut(&ItemId) -> Result<Option<AfterTarget>, QueueError> + '_ {
        move |id: &ItemId| Ok(items.get(id).map(AfterTarget::of))
    }

    fn two() -> (QueueItem<()>, QueueItem<()>, Items) {
        let a = item();
        let b = item();
        let items = Items::from([(a.id, a.clone()), (b.id, b.clone())]);
        (a, b, items)
    }

    fn hold_on(other: &QueueItem<()>) -> After {
        After {
            item: other.id,
            then: None,
            since: t0(),
        }
    }

    fn failed() -> ParkReason {
        ParkReason::Failed {
            phase: None,
            run_id: None,
            error: "boom".into(),
        }
    }

    #[test]
    fn an_item_can_wait_for_another_unfinished_item() {
        let (mut a, b, items) = two();
        a.set_after(b.id, lookup(&items), t0()).unwrap();
        assert_eq!(a.after, Some(hold_on(&b)));
    }

    #[test]
    fn not_on_itself_a_missing_or_a_done_item() {
        let (mut a, mut b, mut items) = two();
        assert!(matches!(
            a.set_after(a.id, lookup(&items), t0()),
            Err(QueueError::InvalidAfter(_))
        ));
        assert!(matches!(
            a.set_after(ItemId::new(), lookup(&items), t0()),
            Err(QueueError::InvalidAfter(_))
        ));
        b.close_as_done(t0()).unwrap();
        items.insert(b.id, b.clone());
        assert!(matches!(
            a.set_after(b.id, lookup(&items), t0()),
            Err(QueueError::InvalidAfter(_))
        ));
        assert_eq!(a.after, None);
    }

    #[test]
    fn a_cycle_is_refused() {
        let (mut a, mut b, mut items) = two();
        let mut c = item();
        // c waits for b, b waits for a: a waiting for c closes the cycle.
        b.after = Some(hold_on(&a));
        c.after = Some(hold_on(&b));
        items.insert(b.id, b.clone());
        items.insert(c.id, c.clone());
        let err = a.set_after(c.id, lookup(&items), t0()).unwrap_err();
        assert!(err.to_string().contains("cycle"), "{err}");
    }

    #[test]
    fn a_cycle_elsewhere_does_not_loop_forever() {
        let (mut a, mut b, mut items) = two();
        let mut c = item();
        b.after = Some(hold_on(&c));
        c.after = Some(hold_on(&b));
        items.insert(b.id, b.clone());
        items.insert(c.id, c.clone());
        a.set_after(b.id, lookup(&items), t0()).unwrap();
    }

    #[test]
    fn a_parked_or_done_item_cannot_set_a_plain_hold() {
        let (mut a, b, items) = two();
        a.park(failed(), t0()).unwrap();
        assert!(matches!(
            a.set_after(b.id, lookup(&items), t0()),
            Err(QueueError::InvalidTransition { .. })
        ));
    }

    #[test]
    fn status_holds_while_the_other_is_on_its_way() {
        let (_, mut b, _) = two();
        let after = After {
            item: b.id,
            then: None,
            since: t0(),
        };
        assert_eq!(after_status(&after, Some(&b), t0()), AfterStatus::Holding);
        b.advance(t0()).unwrap();
        b.phase_started("r", t0()).unwrap();
        b.phase_gated(None, t0()).unwrap();
        assert_eq!(
            after_status(&after, Some(&b), t0()),
            AfterStatus::Holding,
            "a gated run is still going"
        );
    }

    #[test]
    fn status_is_released_when_the_other_is_done() {
        let (_, mut b, _) = two();
        b.close_as_done(t0()).unwrap();
        assert_eq!(
            after_status(&hold_on(&b), Some(&b), t0()),
            AfterStatus::Released
        );
    }

    #[test]
    fn status_ends_when_the_other_leaves() {
        let (_, b, _) = two();
        assert_eq!(
            after_status::<()>(&hold_on(&b), None, t0()),
            AfterStatus::Ended(AfterEnd::OtherLeft)
        );
    }

    #[test]
    fn status_ends_when_the_other_fails() {
        let (_, mut b, _) = two();
        b.park(failed(), t0()).unwrap();
        assert_eq!(
            after_status(&hold_on(&b), Some(&b), t0()),
            AfterStatus::Ended(AfterEnd::OtherFailed)
        );
    }

    #[test]
    fn status_ends_when_the_other_needs_a_person() {
        for reason in [
            ParkReason::NeedsPerson {
                phase: None,
                run_id: None,
                kind: "sign_off".into(),
                message: "m".into(),
            },
            ParkReason::Held { note: "n".into() },
            ParkReason::AttemptsExhausted { attempts: vec![] },
        ] {
            let (_, mut b, _) = two();
            b.park(reason, t0()).unwrap();
            assert_eq!(
                after_status(&hold_on(&b), Some(&b), t0()),
                AfterStatus::Ended(AfterEnd::OtherNeedsPerson)
            );
        }
    }

    #[test]
    fn a_being_fixed_mark_keeps_holding_until_it_runs_out() {
        let (_, mut b, _) = two();
        b.park(failed(), t0()).unwrap();
        let until = t0() + Duration::hours(1);
        b.mark_being_fixed("fixing", None, until, t0()).unwrap();
        assert_eq!(
            after_status(&hold_on(&b), Some(&b), t0()),
            AfterStatus::Holding
        );
        assert_eq!(
            after_status(&hold_on(&b), Some(&b), until),
            AfterStatus::Ended(AfterEnd::OtherFailed)
        );
    }

    #[test]
    fn release_applies_the_chosen_retry() {
        let (mut a, b, items) = two();
        a.advance(t0()).unwrap();
        a.phase_started("run-a", t0()).unwrap();
        a.park(failed(), t0()).unwrap();
        a.retry_after(RetryOption::RunPhaseAgain, b.id, lookup(&items), t0())
            .unwrap();
        assert!(!a.is_parked());
        assert_eq!(a.phase, PhaseState::in_phase("check", PhaseStep::Waiting));
        assert_eq!(
            a.after.as_ref().and_then(|h| h.then.clone()),
            Some(RetryOption::RunPhaseAgain)
        );
        let events = a.release_after(t0()).unwrap();
        assert_eq!(events[0].name(), "queue.item_retried");
        assert_eq!(a.after, None);
    }

    #[test]
    fn a_held_resume_keeps_the_start_fingerprint_of_the_phases_own_run_only() {
        for (failed_run, kept) in [("run-a", Some("v1")), ("child-run", None)] {
            let (mut a, b, items) = two();
            a.advance(t0()).unwrap();
            a.phase_started("run-a", t0()).unwrap();
            a.record_fingerprint(Some("v1".into())).unwrap();
            let reason = ParkReason::Failed {
                phase: None,
                run_id: Some(failed_run.into()),
                error: "boom".into(),
            };
            a.park(reason, t0()).unwrap();
            let resume = RetryOption::ResumeFrom {
                run_id: failed_run.into(),
                step: None,
            };
            a.retry_after(resume, b.id, lookup(&items), t0()).unwrap();
            a.release_after(t0()).unwrap();
            let PhaseState::InPhase { memo, resume, .. } = &a.phase else {
                panic!("in phase");
            };
            assert!(resume.is_some());
            assert_eq!(memo, &PhaseMemo::forced(kept.map(str::to_string)));
        }
    }

    #[test]
    fn retry_after_wants_an_offered_option_and_a_valid_target() {
        let (mut a, b, items) = two();
        a.park_with_options(failed(), vec![RetryOption::CloseAsDone], t0())
            .unwrap();
        assert!(a
            .retry_after(RetryOption::StartOver, b.id, lookup(&items), t0())
            .is_err());
        assert!(a
            .retry_after(RetryOption::CloseAsDone, a.id, lookup(&items), t0())
            .is_err());
        assert!(a.is_parked(), "nothing changed");
    }

    #[test]
    fn a_plain_hold_releases_with_no_event() {
        let (mut a, b, items) = two();
        a.set_after(b.id, lookup(&items), t0()).unwrap();
        assert!(a.release_after(t0()).unwrap().is_empty());
        assert_eq!(a.after, None);
        assert!(a.release_after(t0()).is_err(), "no hold left");
    }

    #[test]
    fn an_ended_hold_parks_the_item() {
        let (mut a, b, items) = two();
        a.set_after(b.id, lookup(&items), t0()).unwrap();
        let events = a.end_after(AfterEnd::OtherLeft, None, t0()).unwrap();
        assert_eq!(events[0].name(), "queue.item_parked");
        assert_eq!(a.after, None);
        assert_eq!(
            a.park.unwrap().reason,
            ParkReason::AfterEnded {
                item: b.id,
                end: AfterEnd::OtherLeft,
                reason: None,
            }
        );
    }

    #[test]
    fn an_ended_hold_keeps_the_other_items_reason() {
        let (mut a, b, items) = two();
        a.set_after(b.id, lookup(&items), t0()).unwrap();
        let other = ParkReason::Failed {
            phase: None,
            run_id: Some("r".into()),
            error: "boom".into(),
        };
        let events = a
            .end_after(AfterEnd::OtherFailed, Some(other.clone()), t0())
            .unwrap();
        let expected = ParkReason::AfterEnded {
            item: b.id,
            end: AfterEnd::OtherFailed,
            reason: Some(Box::new(other)),
        };
        assert!(
            matches!(&events[..], [QueueEvent::ItemParked { reason, .. }] if *reason == expected),
            "{events:?}"
        );
        assert_eq!(a.park.unwrap().reason, expected);
    }
}
