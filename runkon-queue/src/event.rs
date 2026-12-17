//! Queue events, named `queue.*`.

use runkon_flow::types::GateWait;
use serde::{Deserialize, Serialize};

use crate::claim::{Attempt, Claimant};
use crate::item::ItemId;
use crate::park::{ParkReason, RetryOption};
use crate::phase::PhaseName;

/// Something that happened in the queue, for the host to deliver
/// ([`QueueHost::notify`](crate::QueueHost::notify)).
///
/// The transition methods on [`QueueItem`](crate::QueueItem) return the events their move
/// makes; a store records none. Each event serializes with its [`name`](Self::name) in the
/// `event` field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event")]
#[non_exhaustive]
pub enum QueueEvent {
    /// An item was enqueued.
    #[serde(rename = "queue.item_added")]
    ItemAdded {
        /// The item.
        item: ItemId,
    },
    /// An item's phase started a run.
    #[serde(rename = "queue.phase_started")]
    PhaseStarted {
        /// The item.
        item: ItemId,
        /// The phase.
        phase: PhaseName,
        /// The run it started.
        run_id: String,
    },
    /// An item finished a phase.
    #[serde(rename = "queue.phase_done")]
    PhaseDone {
        /// The item.
        item: ItemId,
        /// The phase.
        phase: PhaseName,
    },
    /// An item's run waits at a gate.
    #[serde(rename = "queue.item_gated")]
    ItemGated {
        /// The item.
        item: ItemId,
        /// The phase.
        phase: PhaseName,
        /// The gate, when the run reported it.
        gate: Option<GateWait>,
    },
    /// An item was parked for a person.
    #[serde(rename = "queue.item_parked")]
    ItemParked {
        /// The item.
        item: ItemId,
        /// Why.
        reason: ParkReason,
        /// What a person may do, the recommended option first.
        options: Vec<RetryOption>,
    },
    /// A person retried a parked item.
    #[serde(rename = "queue.item_retried")]
    ItemRetried {
        /// The item.
        item: ItemId,
        /// The option they chose.
        option: RetryOption,
    },
    /// An item is done: it finished its last phase, or a person closed it.
    #[serde(rename = "queue.item_done")]
    ItemDone {
        /// The item.
        item: ItemId,
        /// Whether a person closed it.
        closed_by_person: bool,
    },
    /// An item left the queue.
    #[serde(rename = "queue.item_removed")]
    ItemRemoved {
        /// The item.
        item: ItemId,
    },
    /// Someone claimed an item.
    #[serde(rename = "queue.claim_started")]
    ClaimStarted {
        /// The item.
        item: ItemId,
        /// Who claimed it.
        claimant: Claimant,
    },
    /// A claim ended.
    #[serde(rename = "queue.claim_ended")]
    ClaimEnded {
        /// The item.
        item: ItemId,
        /// Who held the claim.
        claimant: Claimant,
        /// The attempt it counts as, when it failed or expired.
        attempt: Option<Attempt>,
    },
    /// Items wait on something that isn't ready (a blocker, a pool, a hold).
    #[serde(rename = "queue.items_not_ready")]
    ItemsNotReady {
        /// The items.
        items: Vec<ItemId>,
    },
    /// The queue has nothing left to run.
    #[serde(rename = "queue.empty")]
    Empty,
}

impl QueueEvent {
    /// The event's name, such as `queue.item_parked`.
    pub fn name(&self) -> &'static str {
        match self {
            Self::ItemAdded { .. } => "queue.item_added",
            Self::PhaseStarted { .. } => "queue.phase_started",
            Self::PhaseDone { .. } => "queue.phase_done",
            Self::ItemGated { .. } => "queue.item_gated",
            Self::ItemParked { .. } => "queue.item_parked",
            Self::ItemRetried { .. } => "queue.item_retried",
            Self::ItemDone { .. } => "queue.item_done",
            Self::ItemRemoved { .. } => "queue.item_removed",
            Self::ClaimStarted { .. } => "queue.claim_started",
            Self::ClaimEnded { .. } => "queue.claim_ended",
            Self::ItemsNotReady { .. } => "queue.items_not_ready",
            Self::Empty => "queue.empty",
        }
    }

    /// The item the event is about, when it is about one item.
    pub fn item(&self) -> Option<&ItemId> {
        match self {
            Self::ItemAdded { item }
            | Self::PhaseStarted { item, .. }
            | Self::PhaseDone { item, .. }
            | Self::ItemGated { item, .. }
            | Self::ItemParked { item, .. }
            | Self::ItemRetried { item, .. }
            | Self::ItemDone { item, .. }
            | Self::ItemRemoved { item }
            | Self::ClaimStarted { item, .. }
            | Self::ClaimEnded { item, .. } => Some(item),
            Self::ItemsNotReady { .. } | Self::Empty => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn every_event() -> Vec<QueueEvent> {
        let item = ItemId::new();
        let phase = PhaseName::new("run");
        vec![
            QueueEvent::ItemAdded { item },
            QueueEvent::PhaseStarted {
                item,
                phase: phase.clone(),
                run_id: "r".into(),
            },
            QueueEvent::PhaseDone {
                item,
                phase: phase.clone(),
            },
            QueueEvent::ItemGated {
                item,
                phase,
                gate: None,
            },
            QueueEvent::ItemParked {
                item,
                reason: ParkReason::Held { note: "n".into() },
                options: vec![RetryOption::RunPhaseAgain],
            },
            QueueEvent::ItemRetried {
                item,
                option: RetryOption::StartOver,
            },
            QueueEvent::ItemDone {
                item,
                closed_by_person: false,
            },
            QueueEvent::ItemRemoved { item },
            QueueEvent::ClaimStarted {
                item,
                claimant: Claimant::agent("a"),
            },
            QueueEvent::ClaimEnded {
                item,
                claimant: Claimant::agent("a"),
                attempt: None,
            },
            QueueEvent::ItemsNotReady { items: vec![item] },
            QueueEvent::Empty,
        ]
    }

    #[test]
    fn every_event_is_named_queue_something_and_serializes_its_name() {
        let events = every_event();
        let names: std::collections::HashSet<_> = events.iter().map(QueueEvent::name).collect();
        assert_eq!(names.len(), events.len(), "names are unique");
        for event in events {
            assert!(event.name().starts_with("queue."), "{}", event.name());
            let json = serde_json::to_value(&event).unwrap();
            assert_eq!(json["event"], event.name());
            let back: QueueEvent = serde_json::from_value(json).unwrap();
            assert_eq!(back, event);
        }
    }

    #[test]
    fn conductor_names_are_kept() {
        let item = ItemId::new();
        assert_eq!(
            QueueEvent::ItemParked {
                item,
                reason: ParkReason::Held { note: "n".into() },
                options: vec![],
            }
            .name(),
            "queue.item_parked"
        );
        assert_eq!(QueueEvent::Empty.name(), "queue.empty");
        assert_eq!(
            QueueEvent::ItemsNotReady { items: vec![] }.name(),
            "queue.items_not_ready"
        );
    }

    #[test]
    fn item_names_the_event_subject() {
        let item = ItemId::new();
        assert_eq!(QueueEvent::ItemAdded { item }.item(), Some(&item));
        assert_eq!(QueueEvent::Empty.item(), None);
    }
}
