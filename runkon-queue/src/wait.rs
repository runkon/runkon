//! What an item waits for, worked out from its state and plain facts.
//!
//! [`wait_for`] takes the item and [`WaitFacts`] the caller gathered (open blockers, the
//! `after` status, the runner's pause, the host's hold, the item's place in its pool's line,
//! the runner, a usage hold), so it needs no host or store, and returns the first wait in
//! this order:
//!
//! 1. a person: the item is parked (or, while a being-fixed mark counts, being fixed);
//! 2. its run is paused ([`Wait::RunPaused`]): it keeps its phase and uses no place until a
//!    person resumes it;
//! 3. a person: its run waits at a gate;
//! 4. a blocker among its `depends_on`;
//! 5. its `after` hold, once it applies to the phase the item starts next
//!    ([`QueueItem::after_applies`]);
//! 6. a base conflict the host's merge resolves at the item's turn
//!    ([`QueueItem::base_conflict`]), for an item about to start a phase;
//! 7. the runner's pause, for an item about to start a phase the pause holds;
//! 8. the host's hold on the item's start ([`QueueHost::may_start`](crate::QueueHost::may_start));
//! 9. a pool place, with its place in line;
//! 10. a stopped runner;
//! 11. the usage hold.
//!
//! These are for showing an item; the runner doesn't read them to choose what to start, so
//! a base conflict keeps the item's place and turn.
//!
//! A done or running item, or one with a live claim, waits for nothing here; a run's own
//! wait comes from runkon-flow's `WaitingOn`.

use chrono::{DateTime, Utc};
use runkon_flow::types::{GateWait, WaitingOn};
use runkon_pool::{Holder, PoolKey, PoolStatus};
use serde::{Deserialize, Serialize};

use crate::after::AfterStatus;
use crate::conflict::BaseConflict;
use crate::item::{ItemId, ItemRef, QueueItem};
use crate::park::{BeingFixed, ParkReason, RetryOption};
use crate::phase::PhaseName;
use crate::runner_store::Pause;
use crate::state::{PhaseState, PhaseStep};

runkon_pool::__schema_twin! {
    /// What an item waits for.
    ///
    /// A client must accept a `wait` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "wait", rename_all = "snake_case")]
    pub enum Wait {
        /// A person must act.
        Person(PersonRequest),
        /// Parked, but someone is fixing the cause until the mark runs out.
        BeingFixed(BeingFixed),
        /// Things it depends on that aren't done.
        Blocker {
            /// The open blockers.
            blockers: Vec<Blocker>,
        },
        /// Another item it holds on.
        After {
            /// The other item.
            item: ItemId,
            /// The phase the hold keeps back, when it names one
            /// ([`After::phase`](crate::After::phase)); `None` for a hold on whichever phase
            /// the item starts next.
            #[serde(default)]
            phase: Option<PhaseName>,
        },
        /// Merging the new base into the item's work conflicts; the host's merge resolves it
        /// at the item's turn, with no person. The item keeps its place and its turn.
        BaseConflict(BaseConflict),
        /// The runner is paused ([`RunnerStore::set_paused`](crate::RunnerStore::set_paused)),
        /// so it doesn't start the item's next phase.
        Paused {
            /// Why, in the host's words.
            reason: String,
            /// When the pause was set.
            since: DateTime<Utc>,
        },
        /// A person paused the run of the item's phase: the item keeps its phase, gives back
        /// its place, and waits until the run is resumed. Not a park.
        RunPaused(RunPause),
        /// The host doesn't let the item start its next phase yet
        /// ([`QueueHost::may_start`](crate::QueueHost::may_start)).
        Host {
            /// Why, in the host's words.
            reason: String,
        },
        /// A place in a pool.
        Slot {
            /// The pool.
            pool: PoolKey,
            /// Its place among the pool's waiters (1 is next), or `None` when it hasn't
            /// joined them yet.
            place_in_line: Option<usize>,
        },
        /// The runner that starts items is stopped.
        RunnerStopped,
        /// Agent work is held (a usage limit).
        UsageHold(UsageHold),
    }
}

/// The pause of an item's run, from its `WaitingOn::Paused`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct RunPause {
    /// The run where the pause took effect: the phase's run or a run under it.
    pub run_id: String,
    /// Who paused it.
    pub by: String,
    /// Why, when they said.
    #[serde(default)]
    pub reason: Option<String>,
    /// When the pause took effect, as an RFC 3339 UTC timestamp.
    pub since: String,
}

impl RunPause {
    /// The pause `waiting_on` shows, when it is a `Paused` wait.
    pub fn of(waiting_on: &WaitingOn) -> Option<Self> {
        match waiting_on {
            WaitingOn::Paused {
                run_id,
                by,
                reason,
                since,
                ..
            } => Some(Self {
                run_id: run_id.clone(),
                by: by.clone(),
                reason: reason.clone(),
                since: since.clone(),
            }),
            _ => None,
        }
    }
}

runkon_pool::__schema_twin! {
    /// What a person is asked to do.
    ///
    /// A client must accept a `request` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "request", rename_all = "snake_case")]
    pub enum PersonRequest {
        /// Decide about a parked item.
        Parked {
            /// Why it is parked.
            reason: ParkReason,
            /// The options, the recommended first.
            options: Vec<RetryOption>,
        },
        /// Answer the gate the item's run waits at.
        Gate {
            /// The phase.
            phase: PhaseName,
            /// The gate, when the run reported it.
            gate: Option<GateWait>,
        },
    }
}

/// One open blocker of an item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct Blocker {
    /// What the item depends on.
    pub item: ItemRef,
    /// How to show it, in the host's or the queue's words.
    pub label: String,
}

runkon_pool::__schema_twin! {
    /// Whether a dependency is done, as the host or the queue resolves it.
    ///
    /// A client must accept a `status` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "status", rename_all = "snake_case")]
    pub enum BlockerStatus {
        /// Done; it no longer blocks.
        Done,
        /// Not done.
        Open {
            /// How to show it.
            label: String,
        },
        /// The host can't tell; it counts as open.
        Unknown,
    }
}

/// An item's place in the line for a pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct PoolLine {
    /// The pool.
    pub pool: PoolKey,
    /// Its place among the waiters (1 is next), or `None` when it hasn't joined them.
    pub place_in_line: Option<usize>,
}

/// A hold on agent work.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct UsageHold {
    /// When it lifts, if known.
    pub until: Option<DateTime<Utc>>,
    /// Why, in the host's words.
    pub reason: String,
}

/// Whether the runner that starts items is going.
///
/// A client must accept a value it doesn't know.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum RunnerState {
    /// Going.
    #[default]
    Running,
    /// Stopped.
    Stopped,
}

runkon_pool::__schema_twin! {
    /// The facts [`wait_for`] needs beyond the item, gathered by the caller.
    #[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
    pub struct WaitFacts {
        /// The item's open blockers (resolved through the queue and
        /// [`QueueHost::blocker`](crate::QueueHost::blocker)); empty when none.
        pub blockers: Vec<Blocker>,
        /// Where the item's `after` hold stands, from [`after_status`](crate::after_status).
        /// `None` with a hold counts as holding.
        pub after: Option<AfterStatus>,
        /// The item's line for the pool of its next phase, when it waits for a place there
        /// ([`pool_line`], with the pool [`QueueHost::pool`](crate::QueueHost::pool)
        /// answers); `None` when it holds one or needs none.
        pub pool_line: Option<PoolLine>,
        /// Whether the runner is going.
        pub runner: RunnerState,
        /// A usage hold, set by the caller only when the item's next phase runs agents.
        pub usage_hold: Option<UsageHold>,
        /// The runner's pause, set by the caller only when it holds the item's next phase
        /// ([`Pause::holds`], which is about starts; a suspended run's own wait isn't
        /// reported here). One that isn't active at `now` is ignored.
        #[serde(default)]
        pub pause: Option<Pause>,
        /// Why the host holds the item's next phase, when it does: the reason of the
        /// [`StartGate::NotYet`](crate::StartGate::NotYet) that
        /// [`QueueHost::may_start`](crate::QueueHost::may_start) answers (or its error's
        /// text), or the item's entry, for that phase, in
        /// [`Runner::start_holds`](crate::Runner::start_holds) or, in another process, in
        /// [`RunnerRecord::start_holds_at`](crate::RunnerRecord::start_holds_at).
        #[serde(default)]
        pub host_hold: Option<String>,
        /// The pause of the run of the item's current phase, when that run is paused
        /// (`waiting` on `WaitingOn::Paused`, from [`RunPause::of`]).
        #[serde(default)]
        pub run_paused: Option<RunPause>,
    }
}

/// What `item` waits for at `now`, the first in the module's order, or `None`.
pub fn wait_for<P>(item: &QueueItem<P>, facts: &WaitFacts, now: DateTime<Utc>) -> Option<Wait> {
    if item.is_done() {
        return None;
    }
    if let Some(park) = &item.park {
        if let Some(mark) = park.being_fixed.as_ref().filter(|m| m.counts_at(now)) {
            return Some(Wait::BeingFixed(mark.clone()));
        }
        return Some(Wait::Person(PersonRequest::Parked {
            reason: park.reason.clone(),
            options: park.options.clone(),
        }));
    }
    if let (PhaseState::InPhase { .. }, Some(pause)) = (&item.phase, &facts.run_paused) {
        return Some(Wait::RunPaused(pause.clone()));
    }
    let starting = match &item.phase {
        PhaseState::InPhase {
            name,
            step: PhaseStep::Gated { gate },
            ..
        } => {
            return Some(Wait::Person(PersonRequest::Gate {
                phase: name.clone(),
                gate: gate.as_deref().cloned(),
            }));
        }
        PhaseState::InPhase {
            step: PhaseStep::Running,
            ..
        } => return None,
        PhaseState::Pending
        | PhaseState::InPhase {
            step: PhaseStep::Waiting | PhaseStep::Done,
            ..
        } => true,
        PhaseState::Done { .. } => false,
    };
    if item.has_live_claim(now) {
        return None;
    }
    if !facts.blockers.is_empty() {
        return Some(Wait::Blocker {
            blockers: facts.blockers.clone(),
        });
    }
    if let Some(after) = item.after.as_ref().filter(|_| item.after_applies()) {
        if matches!(facts.after, None | Some(AfterStatus::Holding)) {
            return Some(Wait::After {
                item: after.item,
                phase: after.phase.clone(),
            });
        }
    }
    if let (true, Some(conflict)) = (starting, &item.base_conflict) {
        return Some(Wait::BaseConflict(conflict.clone()));
    }
    if let (true, Some(pause)) = (starting, facts.pause.as_ref().filter(|p| p.is_active(now))) {
        return Some(Wait::Paused {
            reason: pause.reason.clone(),
            since: pause.since,
        });
    }
    if let (true, Some(reason)) = (starting, &facts.host_hold) {
        return Some(Wait::Host {
            reason: reason.clone(),
        });
    }
    if let (true, Some(line)) = (starting, &facts.pool_line) {
        return Some(Wait::Slot {
            pool: line.pool.clone(),
            place_in_line: line.place_in_line,
        });
    }
    if facts.runner == RunnerState::Stopped {
        return Some(Wait::RunnerStopped);
    }
    facts.usage_hold.clone().map(Wait::UsageHold)
}

/// `item`'s line in the pool `status` describes: `None` when it holds a place there,
/// else its place among the waiters (1 is next), or `None` inside the line when it hasn't
/// joined them.
pub fn place_in_line(status: &PoolStatus, item: &ItemId) -> Option<PoolLine> {
    let id = item.to_string();
    if status.places.iter().any(|p| is_item(&p.holder, &id, None)) {
        return None;
    }
    let place = status
        .waiters
        .iter()
        .position(|w| is_item(&w.holder, &id, None))
        .map(|i| i + 1);
    Some(PoolLine {
        pool: status.pool.clone(),
        place_in_line: place,
    })
}

/// Whether `item` holds a place in the pool `status` describes, or waits for one: for its
/// phase `phase` when that is given, for any phase when it is `None`.
pub fn holds_or_waits(status: &PoolStatus, item: &ItemId, phase: Option<&PhaseName>) -> bool {
    let id = item.to_string();
    status.places.iter().any(|p| is_item(&p.holder, &id, phase))
        || status
            .waiters
            .iter()
            .any(|w| is_item(&w.holder, &id, phase))
}

fn is_item(holder: &Holder, id: &str, phase: Option<&PhaseName>) -> bool {
    matches!(holder, Holder::QueueItem { item_id, phase: at }
        if item_id == id && phase.is_none_or(|p| at == p.as_str()))
}

/// `item`'s line in `pool`, the host's answer to
/// [`QueueHost::pool`](crate::QueueHost::pool) for its next phase, from a
/// [`PoolStore::status`](runkon_pool::PoolStore::status) read: as [`place_in_line`], and
/// also for a pool `statuses` doesn't list, such as a `merge:*` key nobody uses yet, where
/// the item hasn't joined the line.
pub fn pool_line(statuses: &[PoolStatus], pool: &PoolKey, item: &ItemId) -> Option<PoolLine> {
    match statuses.iter().find(|status| &status.pool == pool) {
        Some(status) => place_in_line(status, item),
        None => Some(PoolLine {
            pool: pool.clone(),
            place_in_line: None,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::after::{After, AfterEnd};
    use crate::claim::{claim_on, Claimant};
    use crate::test_util::{gate, item, t0};
    use chrono::Duration;
    use runkon_pool::{Place, Waiter};

    fn waiting() -> QueueItem<()> {
        let mut it = item();
        it.advance(t0()).unwrap();
        it
    }

    fn blocker() -> Blocker {
        Blocker {
            item: ItemRef::external("pr", "12"),
            label: "PR #12".into(),
        }
    }

    fn line(place: Option<usize>) -> PoolLine {
        PoolLine {
            pool: PoolKey::new("agent"),
            place_in_line: place,
        }
    }

    fn hold() -> UsageHold {
        UsageHold {
            until: None,
            reason: "usage at 92%".into(),
        }
    }

    fn after_on(it: &mut QueueItem<()>) -> ItemId {
        let other = ItemId::new();
        it.after = Some(After {
            item: other,
            then: None,
            phase: None,
            since: t0(),
        });
        other
    }

    /// Every fact at once: what wins is the item's own state.
    fn all_facts() -> WaitFacts {
        WaitFacts {
            blockers: vec![blocker()],
            after: Some(AfterStatus::Holding),
            pool_line: Some(line(Some(2))),
            runner: RunnerState::Stopped,
            usage_hold: Some(hold()),
            pause: Some(pause()),
            host_hold: Some("PR #7 is merging".into()),
            run_paused: None,
        }
    }

    fn held_by_host() -> Option<Wait> {
        Some(Wait::Host {
            reason: "PR #7 is merging".into(),
        })
    }

    fn pause() -> Pause {
        Pause::new("release", t0()).until(t0() + Duration::hours(1))
    }

    fn paused() -> Option<Wait> {
        Some(Wait::Paused {
            reason: "release".into(),
            since: t0(),
        })
    }

    fn park(it: &mut QueueItem<()>) {
        it.park(ParkReason::Held { note: "n".into() }, t0())
            .unwrap();
    }

    #[test]
    fn a_parked_item_waits_for_a_person() {
        let mut it = waiting();
        park(&mut it);
        assert!(matches!(
            wait_for(&it, &all_facts(), t0()),
            Some(Wait::Person(PersonRequest::Parked { .. }))
        ));
    }

    #[test]
    fn a_being_fixed_mark_replaces_the_person_request_while_it_counts() {
        let mut it = waiting();
        park(&mut it);
        let until = t0() + Duration::hours(1);
        it.mark_being_fixed("fixing", None, until, t0()).unwrap();
        assert!(matches!(
            wait_for(&it, &all_facts(), t0()),
            Some(Wait::BeingFixed(_))
        ));
        assert!(matches!(
            wait_for(&it, &all_facts(), until),
            Some(Wait::Person(PersonRequest::Parked { .. }))
        ));
    }

    #[test]
    fn a_gated_run_waits_for_a_person() {
        let mut it = waiting();
        it.phase_started("r", t0()).unwrap();
        it.phase_gated(Some(gate("r")), t0()).unwrap();
        assert_eq!(
            wait_for(&it, &all_facts(), t0()),
            Some(Wait::Person(PersonRequest::Gate {
                phase: "check".into(),
                gate: Some(gate("r"))
            }))
        );
    }

    #[test]
    fn a_paused_run_comes_before_its_gate_and_any_place() {
        let mut it = waiting();
        it.phase_started("r", t0()).unwrap();
        it.phase_gated(Some(gate("r")), t0()).unwrap();
        let pause = RunPause::of(&WaitingOn::Paused {
            run_id: "r".into(),
            by: "ann".into(),
            reason: Some("upgrade".into()),
            step: "review".into(),
            since: t0().to_rfc3339(),
        })
        .expect("a pause");
        let facts = WaitFacts {
            run_paused: Some(pause.clone()),
            ..all_facts()
        };
        assert_eq!(wait_for(&it, &facts, t0()), Some(Wait::RunPaused(pause)));
    }

    #[test]
    fn a_blocker_comes_before_after_pool_runner_and_usage() {
        let mut it = waiting();
        after_on(&mut it);
        assert_eq!(
            wait_for(&it, &all_facts(), t0()),
            Some(Wait::Blocker {
                blockers: vec![blocker()]
            })
        );
    }

    #[test]
    fn after_comes_before_pool_runner_and_usage() {
        let mut it = waiting();
        let other = after_on(&mut it);
        let facts = WaitFacts {
            blockers: vec![],
            ..all_facts()
        };
        assert_eq!(
            wait_for(&it, &facts, t0()),
            Some(Wait::After {
                item: other,
                phase: None
            })
        );
        let unknown = WaitFacts {
            after: None,
            ..facts.clone()
        };
        assert_eq!(
            wait_for(&it, &unknown, t0()),
            Some(Wait::After {
                item: other,
                phase: None
            }),
            "a hold with no status counts as holding"
        );
        let released = WaitFacts {
            after: Some(AfterStatus::Released),
            ..facts
        };
        assert_eq!(wait_for(&it, &released, t0()), paused());
    }

    #[test]
    fn a_hold_on_a_phase_names_it_once_it_applies() {
        let mut it = item();
        let other = after_on(&mut it);
        it.after.as_mut().unwrap().phase = Some("run".into());
        let facts = WaitFacts {
            after: Some(AfterStatus::Holding),
            ..WaitFacts::default()
        };
        assert_eq!(
            wait_for(&it, &facts, t0()),
            None,
            "pending: its first phase runs"
        );
        it.advance(t0()).unwrap();
        assert_eq!(wait_for(&it, &facts, t0()), None, "waiting in check");
        let pooled = WaitFacts {
            pool_line: Some(line(Some(1))),
            ..facts.clone()
        };
        assert!(
            matches!(wait_for(&it, &pooled, t0()), Some(Wait::Slot { .. })),
            "a hold that doesn't apply yet hides no later wait"
        );
        it.phase_started("r", t0()).unwrap();
        it.phase_done(t0()).unwrap();
        let held = Wait::After {
            item: other,
            phase: Some("run".into()),
        };
        assert_eq!(
            wait_for(&it, &facts, t0()),
            Some(held.clone()),
            "check is done"
        );
        it.advance(t0()).unwrap();
        assert_eq!(
            wait_for(&it, &facts, t0()),
            Some(held.clone()),
            "waiting in run"
        );
        let json = serde_json::to_value(&held).unwrap();
        assert_eq!(json["wait"], "after");
        assert_eq!(json["phase"], "run");
    }

    #[test]
    fn an_ended_hold_no_longer_waits_on_the_other_item() {
        let mut it = waiting();
        after_on(&mut it);
        let facts = WaitFacts {
            after: Some(AfterStatus::Ended(AfterEnd::OtherLeft)),
            ..WaitFacts::default()
        };
        assert_eq!(wait_for(&it, &facts, t0()), None);
    }

    fn conflicted(mut it: QueueItem<()>) -> QueueItem<()> {
        it.set_base_conflict(vec!["src/lib.rs".into()], t0())
            .unwrap();
        it
    }

    fn base_conflict() -> Option<Wait> {
        Some(Wait::BaseConflict(BaseConflict {
            files: vec!["src/lib.rs".into()],
            since: t0(),
        }))
    }

    #[test]
    fn a_base_conflict_comes_after_the_items_own_holds_and_before_the_queues() {
        let it = conflicted(waiting());
        let queue_wide = WaitFacts {
            blockers: vec![],
            after: None,
            ..all_facts()
        };
        assert_eq!(wait_for(&it, &queue_wide, t0()), base_conflict());
        assert_eq!(
            wait_for(&conflicted(item()), &queue_wide, t0()),
            base_conflict(),
            "a pending item too"
        );
        assert_eq!(
            wait_for(&it, &WaitFacts::default(), t0()),
            base_conflict(),
            "with nothing else in the way"
        );
        assert_eq!(
            wait_for(&it, &all_facts(), t0()),
            Some(Wait::Blocker {
                blockers: vec![blocker()]
            })
        );
        let mut held = it.clone();
        let other = after_on(&mut held);
        assert_eq!(
            wait_for(&held, &queue_wide, t0()),
            Some(Wait::After {
                item: other,
                phase: None
            })
        );
    }

    #[test]
    fn a_running_gated_or_claimed_item_shows_no_base_conflict() {
        let mut running = conflicted(waiting());
        running.phase_started("r", t0()).unwrap();
        assert_eq!(wait_for(&running, &WaitFacts::default(), t0()), None);
        running.phase_gated(None, t0()).unwrap();
        assert!(matches!(
            wait_for(&running, &WaitFacts::default(), t0()),
            Some(Wait::Person(PersonRequest::Gate { .. }))
        ));

        let mut claimed = conflicted(waiting());
        claim_on(
            &mut claimed,
            &Claimant::agent("a"),
            Duration::seconds(60),
            t0(),
        )
        .unwrap();
        assert_eq!(wait_for(&claimed, &WaitFacts::default(), t0()), None);
    }

    #[test]
    fn a_parked_or_done_item_with_a_base_conflict_shows_its_park_or_nothing() {
        let mut parked = conflicted(waiting());
        park(&mut parked);
        assert!(matches!(
            wait_for(&parked, &WaitFacts::default(), t0()),
            Some(Wait::Person(PersonRequest::Parked { .. }))
        ));
        let mut done = conflicted(waiting());
        done.close_as_done(t0()).unwrap();
        assert_eq!(wait_for(&done, &WaitFacts::default(), t0()), None);
    }

    #[test]
    fn a_base_conflict_wait_serializes_with_its_tag() {
        let json = serde_json::to_value(base_conflict().unwrap()).unwrap();
        assert_eq!(json["wait"], "base_conflict");
        assert_eq!(json["files"], serde_json::json!(["src/lib.rs"]));
    }

    #[test]
    fn the_pause_comes_before_pool_runner_and_usage() {
        let facts = WaitFacts {
            blockers: vec![],
            after: None,
            ..all_facts()
        };
        assert_eq!(wait_for(&waiting(), &facts, t0()), paused());
        assert_eq!(
            wait_for(&item(), &facts, t0()),
            paused(),
            "a pending item too"
        );
    }

    #[test]
    fn a_pause_that_ran_out_is_ignored() {
        let facts = WaitFacts {
            blockers: vec![],
            after: None,
            host_hold: None,
            ..all_facts()
        };
        let until = t0() + Duration::hours(1);
        assert!(matches!(
            wait_for(&waiting(), &facts, until),
            Some(Wait::Slot { .. })
        ));
    }

    #[test]
    fn a_running_or_gated_item_is_not_paused() {
        let facts = WaitFacts {
            pause: Some(pause()),
            ..WaitFacts::default()
        };
        let mut running = waiting();
        running.phase_started("r", t0()).unwrap();
        assert_eq!(wait_for(&running, &facts, t0()), None);
        running.phase_gated(None, t0()).unwrap();
        assert!(matches!(
            wait_for(&running, &facts, t0()),
            Some(Wait::Person(PersonRequest::Gate { .. }))
        ));
    }

    #[test]
    fn the_hosts_hold_comes_after_the_pause_and_before_the_pool() {
        let facts = WaitFacts {
            blockers: vec![],
            after: None,
            ..all_facts()
        };
        assert_eq!(wait_for(&waiting(), &facts, t0()), paused());
        let unpaused = WaitFacts {
            pause: None,
            ..facts
        };
        assert_eq!(wait_for(&waiting(), &unpaused, t0()), held_by_host());
        assert_eq!(
            wait_for(&item(), &unpaused, t0()),
            held_by_host(),
            "a pending item too"
        );
    }

    #[test]
    fn a_running_gated_or_claimed_item_is_not_held_by_the_host() {
        let facts = WaitFacts {
            host_hold: Some("not yet".into()),
            ..WaitFacts::default()
        };
        let mut running = waiting();
        running.phase_started("r", t0()).unwrap();
        assert_eq!(wait_for(&running, &facts, t0()), None);
        running.phase_gated(None, t0()).unwrap();
        assert!(matches!(
            wait_for(&running, &facts, t0()),
            Some(Wait::Person(PersonRequest::Gate { .. }))
        ));

        let mut claimed = waiting();
        claim_on(
            &mut claimed,
            &Claimant::agent("a"),
            Duration::seconds(60),
            t0(),
        )
        .unwrap();
        assert_eq!(wait_for(&claimed, &facts, t0()), None);
    }

    #[test]
    fn a_pool_slot_comes_before_runner_and_usage() {
        let it = waiting();
        let facts = WaitFacts {
            blockers: vec![],
            after: None,
            pause: None,
            host_hold: None,
            ..all_facts()
        };
        assert_eq!(
            wait_for(&it, &facts, t0()),
            Some(Wait::Slot {
                pool: PoolKey::new("agent"),
                place_in_line: Some(2)
            })
        );
        // A pending item waits for its first phase's pool too.
        assert!(matches!(
            wait_for(&item(), &facts, t0()),
            Some(Wait::Slot { .. })
        ));
    }

    #[test]
    fn a_stopped_runner_comes_before_usage() {
        let facts = WaitFacts {
            runner: RunnerState::Stopped,
            usage_hold: Some(hold()),
            ..WaitFacts::default()
        };
        assert_eq!(
            wait_for(&waiting(), &facts, t0()),
            Some(Wait::RunnerStopped)
        );
    }

    #[test]
    fn the_usage_hold_comes_last() {
        let facts = WaitFacts {
            usage_hold: Some(hold()),
            ..WaitFacts::default()
        };
        assert_eq!(
            wait_for(&waiting(), &facts, t0()),
            Some(Wait::UsageHold(hold()))
        );
        assert_eq!(wait_for(&waiting(), &WaitFacts::default(), t0()), None);
    }

    #[test]
    fn done_running_and_claimed_items_wait_for_nothing() {
        let mut done = item();
        done.close_as_done(t0()).unwrap();
        assert_eq!(wait_for(&done, &all_facts(), t0()), None);

        let mut running = waiting();
        running.phase_started("r", t0()).unwrap();
        assert_eq!(wait_for(&running, &all_facts(), t0()), None);

        let mut claimed = waiting();
        claim_on(
            &mut claimed,
            &Claimant::agent("a"),
            Duration::seconds(60),
            t0(),
        )
        .unwrap();
        assert_eq!(wait_for(&claimed, &all_facts(), t0()), None);
        assert!(
            wait_for(&claimed, &all_facts(), t0() + Duration::seconds(61)).is_some(),
            "an expired claim no longer counts"
        );
    }

    fn status(places: &[&str], waiters: &[&str]) -> PoolStatus {
        PoolStatus {
            pool: PoolKey::new("agent"),
            size: runkon_pool::PoolCapacity::Limited {
                places: 1,
                default: Some(1),
                live: None,
            },
            sized_by: Some(PoolKey::new("agent")),
            places: places
                .iter()
                .map(|id| Place {
                    pool: PoolKey::new("agent"),
                    holder: Holder::queue_item(*id, "run"),
                    token: "t".into(),
                    generation: 1,
                    lease_until: t0(),
                    granted_at: t0(),
                    external: false,
                })
                .collect(),
            waiters: waiters
                .iter()
                .map(|id| Waiter {
                    holder: Holder::queue_item(*id, "run"),
                    priority: 0,
                    waiting_since: t0(),
                    lease_until: None,
                })
                .collect(),
        }
    }

    #[test]
    fn place_in_line_counts_from_one() {
        let me = ItemId::new();
        let other = ItemId::new().to_string();
        let mine = me.to_string();
        assert_eq!(
            place_in_line(&status(&[&other], &[&other, &mine]), &me),
            Some(line(Some(2)))
        );
        assert_eq!(
            place_in_line(&status(&[], &[&mine]), &me),
            Some(line(Some(1)))
        );
        assert_eq!(
            place_in_line(&status(&[&other], &[]), &me),
            Some(line(None))
        );
        assert_eq!(place_in_line(&status(&[&mine], &[]), &me), None);
    }

    #[test]
    fn holds_or_waits_filters_by_phase() {
        let me = ItemId::new();
        let mine = me.to_string();
        let other = ItemId::new().to_string();
        let mut held = status(&[&mine], &[]);
        let mut waits = status(&[], &[&mine]);
        let run = PhaseName::new("run");
        let merge = PhaseName::new("merge");
        for s in [&held, &waits] {
            assert!(holds_or_waits(s, &me, Some(&run)));
            assert!(holds_or_waits(s, &me, None));
            assert!(!holds_or_waits(s, &me, Some(&merge)));
        }
        assert!(!holds_or_waits(&status(&[&other], &[&other]), &me, None));
        held.places[0].holder = Holder::run("r1", "s");
        waits.waiters[0].holder = Holder::run("r1", "s");
        for s in [&held, &waits] {
            assert!(!holds_or_waits(s, &me, None));
        }
    }

    #[test]
    fn pool_line_names_a_pool_that_is_listed_or_not() {
        let me = ItemId::new();
        let mine = me.to_string();
        let agent = PoolKey::new("agent");
        let waits = [status(&["other"], &[&mine])];
        assert_eq!(pool_line(&waits, &agent, &me), Some(line(Some(1))));
        let holds = [status(&[&mine], &[])];
        assert_eq!(pool_line(&holds, &agent, &me), None);

        let unused = PoolKey::new("merge:a");
        let expected = PoolLine {
            pool: unused.clone(),
            place_in_line: None,
        };
        assert_eq!(pool_line(&holds, &unused, &me), Some(expected));
    }

    #[test]
    fn a_run_with_the_same_id_is_not_the_item() {
        let me = ItemId::new();
        let mut s = status(&[], &[]);
        s.waiters.push(Waiter {
            holder: Holder::run(me.to_string(), "step"),
            priority: 0,
            waiting_since: t0(),
            lease_until: None,
        });
        assert_eq!(place_in_line(&s, &me), Some(line(None)));
    }
}
