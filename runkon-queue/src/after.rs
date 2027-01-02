//! `after` holds: an item waits until another item is done.
//!
//! A hold may target any item that isn't done, other than the item itself, and may not
//! close a cycle. It is released when the other item is done, and ends, with a reason,
//! when the other item fails, leaves the queue or needs a person. An item whose run only
//! waits at a gate keeps holding (the gate is part of a run that is still going), and so
//! does a parked item with a being-fixed mark that still counts.
//!
//! A hold may name one of the item's phases ([`After::phase`]). The item then runs its
//! earlier phases as usual and waits only before that phase
//! ([`after_applies`](QueueItem::after_applies)). Before it, a hold whose other item is done
//! is released at once, and one that ended doesn't park the item: it does so once the
//! item reaches the held phase.
//!
//! A target that is already done is refused unless the hold accepts one
//! ([`AfterHold::accepting_done`]); such a hold is released at the runner's next poll, as
//! when the other item finishes after the hold is set.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::item::{ItemId, QueueItem};
use crate::park::{ParkReason, RetryOption};
use crate::phase::PhaseName;
use crate::remember::PhaseMemo;
use crate::state::{PhaseState, PhaseStep};

runkon_pool::__schema_twin! {
    omitted("phase");
    /// An item's hold on another item.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct After {
        /// The item it waits for.
        pub item: ItemId,
        /// What to do when that item is done: the retry option a person chose with the hold,
        /// or `None` to carry on where the item is.
        pub then: Option<RetryOption>,
        /// The phase the hold keeps back, or `None` for whichever phase the item starts next.
        /// With a phase, the item runs its earlier phases as usual and waits before this one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub phase: Option<PhaseName>,
        /// When the hold was set.
        pub since: DateTime<Utc>,
    }
}

/// A hold to set with [`set_after_hold`](QueueItem::set_after_hold) or
/// [`retry_after_hold`](QueueItem::retry_after_hold): the item to wait for, the phase to
/// hold, if any, and whether a target that is already done is accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AfterHold {
    /// The item to wait for.
    pub item: ItemId,
    /// The phase to hold, or `None` for whichever phase the item starts next.
    pub phase: Option<PhaseName>,
    /// Accept a target that is already done: the hold is set, and the runner's next poll
    /// releases it as when the target finishes meanwhile. Otherwise a done target is
    /// refused.
    pub accept_done: bool,
}

impl AfterHold {
    /// A hold on `item`, on whichever phase the item starts next, refusing a done target.
    pub fn on(item: ItemId) -> Self {
        Self {
            item,
            phase: None,
            accept_done: false,
        }
    }

    /// Hold only the phase `phase`.
    pub fn at_phase(mut self, phase: impl Into<PhaseName>) -> Self {
        self.phase = Some(phase.into());
        self
    }

    /// Accept a target that is already done.
    pub fn accepting_done(mut self) -> Self {
        self.accept_done = true;
        self
    }
}

/// How a hold ended without the other item finishing.
///
/// A client must accept a value it doesn't know.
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

runkon_pool::__schema_twin! {
    /// Where a hold stands.
    ///
    /// A client must accept a value it doesn't know.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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

/// The item an `after` hold waits for, as the runner and the wait read it: the open item
/// `open`, if the caller has it among its open items, else what `read` finds in the store.
/// An item that is done isn't among the open items, so the store read is what tells it from
/// one that left the queue (`None`). The caller decides what a failed read means.
pub fn find_after_target<'a, Q>(
    open: Option<&'a QueueItem<Q>>,
    read: impl FnOnce() -> Result<Option<QueueItem<Q>>, QueueError>,
) -> Result<Option<std::borrow::Cow<'a, QueueItem<Q>>>, QueueError>
where
    QueueItem<Q>: Clone,
{
    match open {
        Some(item) => Ok(Some(std::borrow::Cow::Borrowed(item))),
        None => Ok(read()?.map(std::borrow::Cow::Owned)),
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

/// Check that `item` may wait for `other`: not itself, `other` in the queue and, unless
/// `accept_done`, not done, and no cycle through the targets' own holds (with a phase or
/// not). `lookup` reads an item's target facts, `None` when it isn't in the queue.
fn check_after(
    item: ItemId,
    other: ItemId,
    accept_done: bool,
    mut lookup: impl FnMut(&ItemId) -> Result<Option<AfterTarget>, QueueError>,
) -> Result<(), QueueError> {
    if other == item {
        return Err(QueueError::InvalidAfter(format!(
            "item {item} can't wait for itself"
        )));
    }
    let target = lookup(&other)?
        .ok_or_else(|| QueueError::InvalidAfter(format!("item {other} is not in the queue")))?;
    if target.done && !accept_done {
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

/// Check that an item with `phases`, standing at `state`, is still before `phase`: the
/// phase is in its plan, and the item isn't done, past the phase, or running or gated in
/// it. Waiting in the phase with no run counts as before it.
fn check_after_phase(
    item: ItemId,
    phases: &[PhaseName],
    state: &PhaseState,
    phase: &PhaseName,
) -> Result<(), QueueError> {
    let Some(held) = phases.iter().position(|p| p == phase) else {
        return Err(QueueError::InvalidAfter(format!(
            "item {item} has no phase {phase}"
        )));
    };
    let past = |state: &PhaseState| {
        QueueError::InvalidAfter(format!(
            "item {item} is {}, past phase {phase}, so it can't hold it",
            state.describe()
        ))
    };
    match state {
        PhaseState::Pending => Ok(()),
        PhaseState::Done { .. } => Err(past(state)),
        PhaseState::InPhase { name, step, .. } => {
            let Some(current) = phases.iter().position(|p| p == name) else {
                return Err(QueueError::InvalidAfter(format!(
                    "item {item} is {}, which isn't in its plan, so it can't hold phase {phase}",
                    state.describe()
                )));
            };
            match (current.cmp(&held), step) {
                (std::cmp::Ordering::Less, _) => Ok(()),
                (std::cmp::Ordering::Greater, _) | (_, PhaseStep::Done) => Err(past(state)),
                (_, PhaseStep::Waiting) => Ok(()),
                (_, PhaseStep::Running | PhaseStep::Gated { .. }) => {
                    Err(QueueError::InvalidAfter(format!(
                        "item {item} is already {}, so it can't hold that phase",
                        state.describe()
                    )))
                }
            }
        }
    }
}

impl<P> QueueItem<P> {
    /// Hold the item until `other` is done, then carry on where it is: as
    /// [`set_after_hold`](Self::set_after_hold) with [`AfterHold::on`]`(other)`.
    pub fn set_after(
        &mut self,
        other: ItemId,
        lookup: impl FnMut(&ItemId) -> Result<Option<AfterTarget>, QueueError>,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        self.set_after_hold(AfterHold::on(other), lookup, now)
    }

    /// Hold the item until `hold.item` is done, then carry on where it is. With
    /// `hold.phase`, the item runs its earlier phases as usual and waits before that phase.
    ///
    /// `lookup` reads another item's [`AfterTarget`] (from a store, or a list in a test),
    /// `None` when it isn't in the queue. Replaces any earlier hold.
    ///
    /// Errors: [`QueueError::InvalidAfter`] for the item itself, a missing target, a done
    /// target unless `hold.accept_done`, a cycle, a phase the item doesn't have, and a phase
    /// the item is running or gated in, or is past; [`QueueError::InvalidTransition`] when
    /// the item is parked (use [`retry_after_hold`](Self::retry_after_hold)) or done; and
    /// `lookup`'s own errors. Nothing changes on error.
    pub fn set_after_hold(
        &mut self,
        hold: AfterHold,
        lookup: impl FnMut(&ItemId) -> Result<Option<AfterTarget>, QueueError>,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        self.ensure_movable("wait for another item")?;
        check_after(self.id, hold.item, hold.accept_done, lookup)?;
        if let Some(phase) = &hold.phase {
            check_after_phase(self.id, &self.phases, &self.phase, phase)?;
        }
        self.after = Some(After {
            item: hold.item,
            then: None,
            phase: hold.phase,
            since: now,
        });
        Ok(())
    }

    /// A person retries the parked item with `option` once `other` is done (`retry
    /// --after`): as [`retry_after_hold`](Self::retry_after_hold) with
    /// [`AfterHold::on`]`(other)`.
    pub fn retry_after(
        &mut self,
        option: RetryOption,
        other: ItemId,
        lookup: impl FnMut(&ItemId) -> Result<Option<AfterTarget>, QueueError>,
        now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.retry_after_hold(option, AfterHold::on(other), lookup, now)
    }

    /// A person retries the parked item with `option` and holds it on `hold.item`. The
    /// option must be offered, as for [`retry`](Self::retry).
    ///
    /// Without a phase, clears the park and the attempts, sets the current phase waiting
    /// with no run, and holds the item with `then = option`, which
    /// [`release_after`](Self::release_after) applies. No event: the retry's event comes
    /// at release.
    ///
    /// With `hold.phase`, the retry is applied now, as [`retry`](Self::retry) does (with
    /// its events, and the send-backs no longer counted), and the item keeps a plain hold on
    /// that phase (`then = None`). The phase must be one the item is still before once the
    /// retry is applied.
    ///
    /// Errors: those of [`retry`](Self::retry) and [`set_after_hold`](Self::set_after_hold),
    /// with a phase hold refused for [`RetryOption::CloseAsDone`]. Nothing changes on error.
    pub fn retry_after_hold(
        &mut self,
        option: RetryOption,
        hold: AfterHold,
        lookup: impl FnMut(&ItemId) -> Result<Option<AfterTarget>, QueueError>,
        now: DateTime<Utc>,
    ) -> Result<Vec<QueueEvent>, QueueError> {
        self.check_retry(&option)?;
        check_after(self.id, hold.item, hold.accept_done, lookup)?;
        if let Some(phase) = hold.phase {
            // Apply the retry for real, so the phase check sees where it puts the item,
            // and put back what it touched when the check or the retry refuses.
            let saved = (self.park.take(), std::mem::take(&mut self.attempts));
            let saved_phase = self.phase.clone();
            let applied = self.apply_retry(option, now, true).and_then(|events| {
                check_after_phase(self.id, &self.phases, &self.phase, &phase)?;
                Ok(events)
            });
            let events = match applied {
                Ok(events) => events,
                Err(e) => {
                    (self.park, self.attempts) = saved;
                    self.phase = saved_phase;
                    return Err(e);
                }
            };
            self.after = Some(After {
                item: hold.item,
                then: None,
                phase: Some(phase),
                since: now,
            });
            // Last, once nothing can refuse: a refused call leaves the records counted.
            self.uncount_send_backs();
            return Ok(events);
        }
        self.park = None;
        self.attempts.clear();
        self.uncount_send_backs();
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
            item: hold.item,
            then: Some(option),
            phase: None,
            since: now,
        });
        Ok(Vec::new())
    }

    /// Whether the item's `after` hold keeps back the phase it works in next: a hold with
    /// no phase always does; one with a phase does once the item's
    /// [`next_phase`](Self::next_phase) is that phase or a later one in its plan (also when
    /// the item has no next phase, or the held phase isn't in its plan). `false` with no
    /// hold.
    pub fn after_applies(&self) -> bool {
        let Some(after) = &self.after else {
            return false;
        };
        let Some(phase) = &after.phase else {
            return true;
        };
        let Some(held) = self.phases.iter().position(|p| p == phase) else {
            return true;
        };
        self.next_phase()
            .and_then(|next| self.phases.iter().position(|p| p == next))
            .is_none_or(|next| next >= held)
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
            // The `then` option was a person's choice (`retry_after`, `retry_after_hold`).
            Some(option) => self.apply_retry(option, now, true)?,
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
            phase: None,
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
            phase: None,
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
    fn find_target_prefers_the_open_item_and_reads_the_store_otherwise() {
        let (_, b, _) = two();
        let found = find_after_target(Some(&b), || panic!("an open item isn't read")).unwrap();
        assert_eq!(found.map(|t| t.id), Some(b.id));
        let found = find_after_target::<()>(None, || Ok(Some(b.clone()))).unwrap();
        assert_eq!(found.map(|t| t.id), Some(b.id));
        let found = find_after_target::<()>(None, || Ok(None)).unwrap();
        assert!(found.is_none());
    }

    #[test]
    fn find_target_passes_a_failed_read_on() {
        let result = find_after_target::<()>(None, || Err(QueueError::backend("down")));
        assert!(result.is_err());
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
        assert_eq!(
            events,
            vec![QueueEvent::ItemRetried {
                item: a.id,
                option: RetryOption::RunPhaseAgain,
                by_person: true,
            }]
        );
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

    fn invalid_after(result: Result<(), QueueError>) -> String {
        match result {
            Err(QueueError::InvalidAfter(message)) => message,
            other => panic!("expected InvalidAfter, got {other:?}"),
        }
    }

    /// `a` moved into phase `phase` at `step`.
    fn at(a: &mut QueueItem<()>, phase: &str, step: PhaseStep) {
        a.phase = PhaseState::in_phase(phase, step);
    }

    /// `a` parked in its first phase after a failed run.
    fn parked(a: &mut QueueItem<()>) {
        a.advance(t0()).unwrap();
        a.phase_started("run-a", t0()).unwrap();
        a.park(failed(), t0()).unwrap();
    }

    #[test]
    fn a_hold_can_name_a_phase() {
        let (mut a, b, items) = two();
        a.set_after_hold(AfterHold::on(b.id).at_phase("finish"), lookup(&items), t0())
            .unwrap();
        let after = a.after.clone().unwrap();
        assert_eq!(after.phase, Some(PhaseName::new("finish")));
        assert_eq!(after.then, None);
    }

    #[test]
    fn a_hold_on_a_phase_the_item_lacks_is_refused() {
        let (mut a, b, items) = two();
        let message = invalid_after(a.set_after_hold(
            AfterHold::on(b.id).at_phase("merge"),
            lookup(&items),
            t0(),
        ));
        assert!(message.contains("has no phase merge"), "{message}");
        assert_eq!(a.after, None);
    }

    #[test]
    fn a_hold_on_a_phase_the_item_is_in_is_refused() {
        for step in [PhaseStep::Running, PhaseStep::Gated { gate: None }] {
            let (mut a, b, items) = two();
            at(&mut a, "run", step);
            let message = invalid_after(a.set_after_hold(
                AfterHold::on(b.id).at_phase("run"),
                lookup(&items),
                t0(),
            ));
            assert!(message.contains("already"), "{message}");
            assert!(message.contains("in phase run"), "{message}");
            assert_eq!(a.after, None);
        }
    }

    #[test]
    fn a_hold_on_a_phase_the_item_is_past_is_refused() {
        for (phase, step) in [
            ("finish", PhaseStep::Waiting),
            ("run", PhaseStep::Done),
            ("finish", PhaseStep::Running),
        ] {
            let (mut a, b, items) = two();
            at(&mut a, phase, step);
            let message = invalid_after(a.set_after_hold(
                AfterHold::on(b.id).at_phase("run"),
                lookup(&items),
                t0(),
            ));
            assert!(message.contains("past phase run"), "{message}");
            assert_eq!(a.after, None);
        }
    }

    #[test]
    fn a_hold_on_the_phase_the_item_waits_in_or_a_later_one_is_allowed() {
        for (phase, step, held) in [
            ("run", PhaseStep::Waiting, "run"),
            ("check", PhaseStep::Running, "run"),
            ("check", PhaseStep::Done, "finish"),
        ] {
            let (mut a, b, items) = two();
            at(&mut a, phase, step);
            a.set_after_hold(AfterHold::on(b.id).at_phase(held), lookup(&items), t0())
                .unwrap();
            assert_eq!(a.after.unwrap().phase, Some(PhaseName::new(held)));
        }
    }

    #[test]
    fn a_done_target_is_accepted_only_when_asked() {
        let (mut a, mut b, mut items) = two();
        b.close_as_done(t0()).unwrap();
        items.insert(b.id, b.clone());
        let message = invalid_after(a.set_after_hold(AfterHold::on(b.id), lookup(&items), t0()));
        assert!(message.contains("already done"), "{message}");
        a.set_after_hold(AfterHold::on(b.id).accepting_done(), lookup(&items), t0())
            .unwrap();
        assert_eq!(a.after, Some(hold_on(&b)));
        assert_eq!(
            after_status(a.after.as_ref().unwrap(), Some(&b), t0()),
            AfterStatus::Released
        );
    }

    #[test]
    fn a_missing_target_or_the_item_itself_is_refused_even_accepting_done() {
        let (mut a, _, items) = two();
        let hold = AfterHold::on(ItemId::new()).accepting_done();
        invalid_after(a.set_after_hold(hold, lookup(&items), t0()));
        let hold = AfterHold::on(a.id).accepting_done();
        invalid_after(a.set_after_hold(hold, lookup(&items), t0()));
        assert_eq!(a.after, None);
    }

    #[test]
    fn a_parked_item_given_a_phase_is_retried_now_and_keeps_a_plain_hold() {
        let (mut a, b, items) = two();
        parked(&mut a);
        let hold = AfterHold::on(b.id).at_phase("finish");
        let events = a
            .retry_after_hold(RetryOption::RunPhaseAgain, hold, lookup(&items), t0())
            .unwrap();
        assert_eq!(events[0].name(), "queue.item_retried");
        assert!(!a.is_parked());
        assert_eq!(a.current_phase(), Some(&PhaseName::new("check")));
        let after = a.after.clone().unwrap();
        assert_eq!(
            (after.item, after.then, after.phase),
            (b.id, None, Some(PhaseName::new("finish")))
        );
        assert!(!a.after_applies(), "the earlier phase runs");
    }

    #[test]
    fn a_phase_hold_retry_uncounts_the_send_backs_unless_refused() {
        let (mut a, b, items) = two();
        parked(&mut a);
        a.send_backs.push(crate::send_back::SendBack::record(
            PhaseName::new("run"),
            PhaseName::new("check"),
            Some("run-0".into()),
            t0(),
            crate::send_back::SendBackReason::new("base_moved", "the base moved"),
        ));
        assert!(a.send_backs[0].counted);

        let before = a.clone();
        let refused = a.retry_after_hold(
            RetryOption::RunPhaseAgain,
            AfterHold::on(b.id).at_phase("merge"),
            lookup(&items),
            t0(),
        );
        assert!(refused.is_err());
        assert!(a.send_backs[0].counted, "a refused call leaves it counted");
        assert_eq!(a, before);

        let events = a
            .retry_after_hold(
                RetryOption::RunPhaseAgain,
                AfterHold::on(b.id).at_phase("finish"),
                lookup(&items),
                t0(),
            )
            .unwrap();
        assert_eq!(
            events,
            vec![QueueEvent::ItemRetried {
                item: a.id,
                option: RetryOption::RunPhaseAgain,
                by_person: true,
            }]
        );
        assert_eq!(a.send_backs.len(), 1, "the record stays");
        assert!(!a.send_backs[0].counted, "the send-back no longer counts");
    }

    #[test]
    fn a_parked_item_given_an_unknown_phase_or_a_close_is_refused_unchanged() {
        let (mut a, b, items) = two();
        parked(&mut a);
        let before = a.clone();
        let hold = AfterHold::on(b.id).at_phase("merge");
        let result = a
            .retry_after_hold(RetryOption::RunPhaseAgain, hold, lookup(&items), t0())
            .map(drop);
        assert!(invalid_after(result).contains("has no phase merge"));
        let hold = AfterHold::on(b.id).at_phase("finish");
        let result = a
            .retry_after_hold(RetryOption::CloseAsDone, hold, lookup(&items), t0())
            .map(drop);
        assert!(invalid_after(result).contains("past phase finish"));
        assert_eq!(a, before);
    }

    #[test]
    fn a_parked_item_accepting_a_done_target_is_released_with_its_retry() {
        let (mut a, mut b, mut items) = two();
        b.close_as_done(t0()).unwrap();
        items.insert(b.id, b.clone());
        parked(&mut a);
        assert!(a
            .retry_after(RetryOption::RunPhaseAgain, b.id, lookup(&items), t0())
            .is_err());
        assert!(a.is_parked());
        let hold = AfterHold::on(b.id).accepting_done();
        let events = a
            .retry_after_hold(RetryOption::RunPhaseAgain, hold, lookup(&items), t0())
            .unwrap();
        assert!(events.is_empty(), "the retry's event comes at release");
        let status = after_status(a.after.as_ref().unwrap(), Some(&b), t0());
        assert_eq!(status, AfterStatus::Released);
        let events = a.release_after(t0()).unwrap();
        assert_eq!(events[0].name(), "queue.item_retried");
    }

    #[test]
    fn a_cycle_through_a_hold_with_a_phase_is_refused() {
        // b holds a's `finish`; a waiting for b closes the cycle.
        let (mut a, mut b, mut items) = two();
        b.set_after_hold(AfterHold::on(a.id).at_phase("finish"), lookup(&items), t0())
            .unwrap();
        items.insert(b.id, b.clone());
        let message = invalid_after(a.set_after(b.id, lookup(&items), t0()));
        assert!(message.contains("cycle"), "{message}");
        let message = invalid_after(a.set_after_hold(
            AfterHold::on(b.id).at_phase("run"),
            lookup(&items),
            t0(),
        ));
        assert!(message.contains("cycle"), "{message}");

        // Through a chain: c holds b's `run`, b holds a's `finish`.
        let mut c = item();
        c.after = Some(After {
            phase: Some("run".into()),
            ..hold_on(&b)
        });
        items.insert(c.id, c.clone());
        let message = invalid_after(a.set_after_hold(
            AfterHold::on(c.id).at_phase("finish"),
            lookup(&items),
            t0(),
        ));
        assert!(message.contains("cycle"), "{message}");
        assert_eq!(a.after, None);
    }

    #[test]
    fn a_hold_with_a_phase_applies_from_that_phase_on() {
        let (mut a, b, _) = two();
        assert!(!a.after_applies(), "no hold");
        a.after = Some(hold_on(&b));
        assert!(a.after_applies(), "a plain hold always applies");
        a.after = Some(After {
            phase: Some("run".into()),
            ..hold_on(&b)
        });
        assert!(!a.after_applies(), "pending: check comes first");
        for (phase, step, applies) in [
            ("check", PhaseStep::Waiting, false),
            ("check", PhaseStep::Running, false),
            ("check", PhaseStep::Done, true),
            ("run", PhaseStep::Waiting, true),
            ("finish", PhaseStep::Waiting, true),
        ] {
            at(&mut a, phase, step.clone());
            assert_eq!(a.after_applies(), applies, "{phase} {step:?}");
        }
        a.after = Some(After {
            phase: Some("unknown".into()),
            ..hold_on(&b)
        });
        assert!(a.after_applies(), "a phase not in the plan applies at once");
    }

    #[test]
    fn a_hold_without_a_phase_stores_as_before() {
        let (_, b, _) = two();
        let json = serde_json::to_value(hold_on(&b)).unwrap();
        assert!(json.get("phase").is_none(), "{json}");
        let back: After = serde_json::from_value(json).unwrap();
        assert_eq!(back, hold_on(&b));
    }
}
