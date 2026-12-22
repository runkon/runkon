//! A base conflict the host found on an item, for its merge to resolve at its turn.
//!
//! When merging the new base into an item's work conflicts, the host may leave the item in
//! its place and let its own merge resolve the conflict when the item's turn comes, with no
//! person. It says so with a [`BaseConflict`] mark on the item
//! ([`QueueItem::set_base_conflict`]), written with
//! [`QueueStore::update`](crate::QueueStore::update). The mark never parks the item and
//! never changes its position, phase, claim or turn; [`wait_for`](crate::wait_for) shows it
//! as [`Wait::BaseConflict`](crate::Wait::BaseConflict) while the item waits to start a
//! phase. The host owns it: no queue transition sets or clears it. When the host's merge
//! fails to resolve the conflict, the host parks the item with the files in the reason and
//! clears the mark in the same write.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::QueueError;
use crate::item::{truncate, QueueItem};

/// Merging the new base into the item's work conflicts; the host's merge resolves it at the
/// item's turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct BaseConflict {
    /// The conflicting files, in the host's order.
    pub files: Vec<String>,
    /// When the host found the conflict.
    pub since: DateTime<Utc>,
}

impl<P> QueueItem<P> {
    /// Mark the item's base as conflicting in `files`, found at `now`, replacing any earlier
    /// mark. The item keeps its place, phase, claim and turn. Write the item with
    /// [`QueueStore::update`](crate::QueueStore::update).
    ///
    /// Errors: [`QueueError::InvalidTransition`] when the item is done or parked (a parked
    /// item already waits for a person). Nothing changes on error.
    pub fn set_base_conflict(
        &mut self,
        files: Vec<String>,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        self.ensure_movable("be marked as having a base conflict")?;
        self.base_conflict = Some(BaseConflict {
            files,
            since: truncate(now),
        });
        Ok(())
    }

    /// Remove the item's base-conflict mark, in any state. Returns whether there was one.
    pub fn clear_base_conflict(&mut self) -> bool {
        self.base_conflict.take().is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::park::ParkReason;
    use crate::state::{PhaseState, PhaseStep};
    use crate::test_util::{item, t0};
    use chrono::Duration;

    fn files(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    #[test]
    fn a_mark_is_set_replaced_and_cleared() {
        let mut it = item();
        it.advance(t0()).unwrap();
        let before = it.clone();
        it.set_base_conflict(files(&["a.rs", "b.rs"]), t0())
            .unwrap();
        assert_eq!(
            it.base_conflict,
            Some(BaseConflict {
                files: files(&["a.rs", "b.rs"]),
                since: t0(),
            })
        );
        let later = t0() + Duration::minutes(5);
        it.set_base_conflict(files(&["c.rs"]), later).unwrap();
        assert_eq!(
            it.base_conflict,
            Some(BaseConflict {
                files: files(&["c.rs"]),
                since: later,
            })
        );
        assert_eq!(it.position, before.position);
        assert_eq!(it.phase, before.phase);
        assert_eq!(it.claim, before.claim);
        assert!(it.clear_base_conflict());
        assert!(!it.clear_base_conflict());
        assert_eq!(it, before);
    }

    #[test]
    fn a_mark_is_refused_on_a_done_or_parked_item() {
        let mut parked = item();
        parked
            .park(ParkReason::Held { note: "n".into() }, t0())
            .unwrap();
        assert!(matches!(
            parked.set_base_conflict(files(&["a.rs"]), t0()),
            Err(QueueError::InvalidTransition { .. })
        ));
        assert_eq!(parked.base_conflict, None);

        let mut done = item();
        done.close_as_done(t0()).unwrap();
        assert!(matches!(
            done.set_base_conflict(files(&["a.rs"]), t0()),
            Err(QueueError::InvalidTransition { .. })
        ));
        assert_eq!(done.base_conflict, None);
    }

    #[test]
    fn a_mark_can_be_cleared_after_parking_or_closing() {
        let mut it = item();
        it.set_base_conflict(files(&["a.rs"]), t0()).unwrap();
        it.park(ParkReason::Held { note: "n".into() }, t0())
            .unwrap();
        assert!(it.base_conflict.is_some(), "no transition clears the mark");
        assert!(it.clear_base_conflict());

        let mut done = item();
        done.set_base_conflict(files(&["a.rs"]), t0()).unwrap();
        done.close_as_done(t0()).unwrap();
        assert!(
            done.base_conflict.is_some(),
            "no transition clears the mark"
        );
        assert!(done.clear_base_conflict());
    }

    #[test]
    fn a_mark_is_kept_across_phase_moves() {
        let mut it = item();
        it.set_base_conflict(files(&["a.rs"]), t0()).unwrap();
        it.advance(t0()).unwrap();
        it.phase_started("r", t0()).unwrap();
        assert!(matches!(
            it.phase,
            PhaseState::InPhase {
                step: PhaseStep::Running,
                ..
            }
        ));
        assert!(it.base_conflict.is_some());
    }

    #[test]
    fn the_time_is_truncated_to_microseconds() {
        let mut it = item();
        let now = t0() + Duration::nanoseconds(1_234_567);
        it.set_base_conflict(files(&["a.rs"]), now).unwrap();
        let since = it.base_conflict.expect("set").since;
        assert_eq!(since.timestamp_subsec_nanos(), 1_234_000);
    }

    #[test]
    fn a_mark_round_trips_through_json() {
        let mark = BaseConflict {
            files: files(&["a.rs"]),
            since: t0(),
        };
        let json = serde_json::to_string(&mark).unwrap();
        assert_eq!(serde_json::from_str::<BaseConflict>(&json).unwrap(), mark);
    }
}
