//! Queue events, named `queue.*`.

use chrono::{DateTime, Utc};
use runkon_flow::types::GateWait;
use runkon_pool::{Holder, PoolKey};
use serde::{Deserialize, Serialize};

use crate::claim::{Attempt, Claimant};
use crate::host::ResumeReason;
use crate::item::ItemId;
use crate::park::{BeingFixed, ParkReason, RetryOption};
use crate::phase::PhaseName;
use crate::remember::RememberedOutcome;
use crate::runner_store::PauseAllow;
use crate::send_back::SendBack;

runkon_pool::__schema_twin! {
    /// Something that happened in the queue, for the host to deliver
    /// ([`QueueHost::notify`](crate::QueueHost::notify)).
    ///
    /// The transition methods on [`QueueItem`](crate::QueueItem) return the events their move
    /// makes; a store records none. Each event serializes with its [`name`](Self::name) in the
    /// `event` field. Items' events are named `queue.*` (conductor's names); the
    /// [runner](crate::Runner)'s pool and run events are `pool.*` and `run.*`.
    ///
    /// A client must accept an `event` it doesn't know.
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
        /// An item went past a phase whose run could not be started, because the host said to
        /// ([`StartVerdict::Skip`](crate::StartVerdict::Skip)). Comes instead of
        /// [`PhaseDone`](Self::PhaseDone): the phase's work wasn't done.
        #[serde(rename = "queue.phase_skipped")]
        PhaseSkipped {
            /// The item.
            item: ItemId,
            /// The phase.
            phase: PhaseName,
            /// The run that was created, never started and cancelled, if there was one.
            run_id: Option<String>,
            /// Why the run could not be started.
            error: String,
            /// The host's note for people, if it gave one.
            note: Option<String>,
        },
        /// A remembered phase's stored ending was reused, so no run started. Comes before the
        /// [`PhaseDone`](Self::PhaseDone) or [`ItemParked`](Self::ItemParked) it causes.
        #[serde(rename = "queue.phase_reused")]
        PhaseReused {
            /// The item.
            item: ItemId,
            /// The phase.
            phase: PhaseName,
            /// What the item works on ([`QueueHost::subject`](crate::QueueHost::subject)).
            subject: String,
            /// The fingerprint that matched.
            fingerprint: String,
            /// The ending reused.
            outcome: RememberedOutcome,
            /// The run that first ended so, when known.
            run_id: Option<String>,
        },
        /// The input of an item parked on a remembered answer changed, so the item went back
        /// to the phase.
        #[serde(rename = "queue.phase_rechecked")]
        PhaseRechecked {
            /// The item.
            item: ItemId,
            /// The phase.
            phase: PhaseName,
            /// The input's new fingerprint.
            fingerprint: String,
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
        /// A being-fixed mark on a parked item ran out, and the [runner](crate::Runner)
        /// cleared it: the item needs a person again. Sent after the write, at the first poll
        /// at or after the mark's `until`, also while the queue is paused. Not sent when a
        /// person clears the mark, or when a retry, a close or a removal ends it.
        #[serde(rename = "queue.being_fixed_ended")]
        BeingFixedEnded {
            /// The item.
            item: ItemId,
            /// The mark that ran out.
            mark: BeingFixed,
            /// Why the item is parked, as [`ItemParked`](Self::ItemParked) has it.
            reason: ParkReason,
            /// What a person may do, the recommended option first, as
            /// [`ItemParked`](Self::ItemParked) has them.
            options: Vec<RetryOption>,
        },
        /// An item was sent back to an earlier phase, where it waits with no run
        /// ([`RunVerdict::SendBack`](crate::RunVerdict::SendBack),
        /// [`QueueItem::send_back`](crate::QueueItem::send_back)). Not sent for a send-back
        /// past its phase's limit, which parks the item ([`ItemParked`](Self::ItemParked)).
        #[serde(rename = "queue.item_sent_back")]
        ItemSentBack {
            /// The item.
            item: ItemId,
            /// The phase it was in.
            from: PhaseName,
            /// The phase it waits in now.
            to: PhaseName,
            /// The record stored on the item, the last of its
            /// [`send_backs`](crate::QueueItem::send_backs).
            record: SendBack,
        },
        /// A parked item was retried, by a person or by the host.
        #[serde(rename = "queue.item_retried")]
        ItemRetried {
            /// The item.
            item: ItemId,
            /// The option chosen.
            option: RetryOption,
            /// Whether a person retried it: `false` for a retry the host made by itself
            /// ([`QueueItem::retry_automatically`](crate::QueueItem::retry_automatically)).
            /// `true` when absent from JSON.
            #[serde(default = "crate::send_back::default_true")]
            by_person: bool,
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
        /// The runner granted a place in a pool to a holder: a queue item starting a phase,
        /// or a suspended run it then resumes.
        #[serde(rename = "pool.granted")]
        PoolGranted {
            /// The pool.
            pool: PoolKey,
            /// Who got the place.
            holder: Holder,
            /// The queue item the holder is or whose phase run it belongs to, if any.
            item: Option<ItemId>,
        },
        /// A holder joined a pool's line: a queue item ready to start a phase, or a run that
        /// suspended on a full pool.
        #[serde(rename = "pool.waiting")]
        PoolWaiting {
            /// The pool.
            pool: PoolKey,
            /// Who waits.
            holder: Holder,
            /// The queue item the holder is or whose phase run it belongs to, if any.
            item: Option<ItemId>,
        },
        /// A run suspended because the pool its next step needs was full.
        #[serde(rename = "run.suspended")]
        RunSuspended {
            /// The run that waits (a descendant of the item's run, in a run tree).
            run_id: String,
            /// The pool.
            pool: PoolKey,
            /// The step that waits.
            step: String,
            /// The queue item whose phase run it belongs to, if any.
            item: Option<ItemId>,
        },
        /// The runner resumed a run (the root of its run tree) through the host.
        #[serde(rename = "run.resumed")]
        RunResumed {
            /// The run resumed.
            run_id: String,
            /// Why.
            reason: ResumeReason,
            /// The queue item whose phase run it is, if any.
            item: Option<ItemId>,
        },
        /// A runner started on the queue's database.
        #[serde(rename = "queue.runner_started")]
        RunnerStarted {
            /// The runner's id.
            runner: String,
        },
        /// A runner stopped. Runs it started go on.
        #[serde(rename = "queue.runner_stopped")]
        RunnerStopped {
            /// The runner's id.
            runner: String,
        },
        /// The runner saw a pause
        /// ([`RunnerStore::set_paused`](crate::RunnerStore::set_paused)): at its start, or at
        /// the poll after the pause was set or changed. It starts nothing new, except what
        /// `allow` permits, but keeps the queue's books.
        #[serde(rename = "queue.paused")]
        Paused {
            /// The runner's id.
            runner: String,
            /// Why, in the host's words.
            reason: String,
            /// When the pause was set.
            since: DateTime<Utc>,
            /// When it lifts by itself, if it does.
            until: Option<DateTime<Utc>>,
            /// What may still go on.
            allow: PauseAllow,
        },
        /// The runner saw the pause cleared, or its `until` pass, and starts work again.
        #[serde(rename = "queue.resumed")]
        Resumed {
            /// The runner's id.
            runner: String,
        },
    }
}

impl QueueEvent {
    /// The event's name, such as `queue.item_parked`.
    pub fn name(&self) -> &'static str {
        match self {
            Self::ItemAdded { .. } => "queue.item_added",
            Self::PhaseStarted { .. } => "queue.phase_started",
            Self::PhaseDone { .. } => "queue.phase_done",
            Self::PhaseSkipped { .. } => "queue.phase_skipped",
            Self::PhaseReused { .. } => "queue.phase_reused",
            Self::PhaseRechecked { .. } => "queue.phase_rechecked",
            Self::ItemGated { .. } => "queue.item_gated",
            Self::ItemParked { .. } => "queue.item_parked",
            Self::BeingFixedEnded { .. } => "queue.being_fixed_ended",
            Self::ItemSentBack { .. } => "queue.item_sent_back",
            Self::ItemRetried { .. } => "queue.item_retried",
            Self::ItemDone { .. } => "queue.item_done",
            Self::ItemRemoved { .. } => "queue.item_removed",
            Self::ClaimStarted { .. } => "queue.claim_started",
            Self::ClaimEnded { .. } => "queue.claim_ended",
            Self::ItemsNotReady { .. } => "queue.items_not_ready",
            Self::Empty => "queue.empty",
            Self::PoolGranted { .. } => "pool.granted",
            Self::PoolWaiting { .. } => "pool.waiting",
            Self::RunSuspended { .. } => "run.suspended",
            Self::RunResumed { .. } => "run.resumed",
            Self::RunnerStarted { .. } => "queue.runner_started",
            Self::RunnerStopped { .. } => "queue.runner_stopped",
            Self::Paused { .. } => "queue.paused",
            Self::Resumed { .. } => "queue.resumed",
        }
    }

    /// The item the event is about, when it is about one item.
    pub fn item(&self) -> Option<&ItemId> {
        match self {
            Self::ItemAdded { item }
            | Self::PhaseStarted { item, .. }
            | Self::PhaseDone { item, .. }
            | Self::PhaseSkipped { item, .. }
            | Self::PhaseReused { item, .. }
            | Self::PhaseRechecked { item, .. }
            | Self::ItemGated { item, .. }
            | Self::ItemParked { item, .. }
            | Self::BeingFixedEnded { item, .. }
            | Self::ItemSentBack { item, .. }
            | Self::ItemRetried { item, .. }
            | Self::ItemDone { item, .. }
            | Self::ItemRemoved { item }
            | Self::ClaimStarted { item, .. }
            | Self::ClaimEnded { item, .. } => Some(item),
            Self::PoolGranted { item, .. }
            | Self::PoolWaiting { item, .. }
            | Self::RunSuspended { item, .. }
            | Self::RunResumed { item, .. } => item.as_ref(),
            Self::ItemsNotReady { .. }
            | Self::Empty
            | Self::RunnerStarted { .. }
            | Self::RunnerStopped { .. }
            | Self::Paused { .. }
            | Self::Resumed { .. } => None,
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
            QueueEvent::PhaseSkipped {
                item,
                phase: phase.clone(),
                run_id: Some("r".into()),
                error: "no such workflow".into(),
                note: Some("going on without it".into()),
            },
            QueueEvent::PhaseReused {
                item,
                phase: phase.clone(),
                subject: "ticket-1".into(),
                fingerprint: "v1".into(),
                outcome: RememberedOutcome::Park {
                    kind: "questions".into(),
                    reason: "which page?".into(),
                },
                run_id: Some("r".into()),
            },
            QueueEvent::PhaseRechecked {
                item,
                phase: phase.clone(),
                fingerprint: "v2".into(),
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
            QueueEvent::BeingFixedEnded {
                item,
                mark: BeingFixed {
                    note: "fixing CI".into(),
                    by: None,
                    since: crate::test_util::t0(),
                    until: crate::test_util::t0() + chrono::Duration::hours(1),
                },
                reason: ParkReason::Held { note: "n".into() },
                options: vec![RetryOption::RunPhaseAgain, RetryOption::CloseAsDone],
            },
            QueueEvent::ItemSentBack {
                item,
                from: PhaseName::new("finish"),
                to: PhaseName::new("run"),
                record: crate::send_back::SendBack::record(
                    PhaseName::new("finish"),
                    PhaseName::new("run"),
                    Some("r".into()),
                    crate::test_util::t0(),
                    crate::send_back::SendBackReason::new("base_moved", "the base moved")
                        .with_details(serde_json::json!({ "files": ["a.rs"] })),
                ),
            },
            QueueEvent::ItemRetried {
                item,
                option: RetryOption::StartOver,
                by_person: false,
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
            QueueEvent::PoolGranted {
                pool: PoolKey::new("agent"),
                holder: Holder::queue_item(item.to_string(), "run"),
                item: Some(item),
            },
            QueueEvent::PoolWaiting {
                pool: PoolKey::new("agent"),
                holder: Holder::run("r", "build"),
                item: None,
            },
            QueueEvent::RunSuspended {
                run_id: "r".into(),
                pool: PoolKey::new("agent"),
                step: "build".into(),
                item: Some(item),
            },
            QueueEvent::RunResumed {
                run_id: "r".into(),
                reason: ResumeReason::Granted {
                    pool: PoolKey::new("agent"),
                },
                item: None,
            },
            QueueEvent::RunnerStarted {
                runner: "runner-1".into(),
            },
            QueueEvent::RunnerStopped {
                runner: "runner-1".into(),
            },
            QueueEvent::Paused {
                runner: "runner-1".into(),
                reason: "release".into(),
                since: crate::test_util::t0(),
                until: None,
                allow: PauseAllow::FinishPhases,
            },
            QueueEvent::Resumed {
                runner: "runner-1".into(),
            },
        ]
    }

    #[test]
    fn every_event_is_named_and_serializes_its_name() {
        let events = every_event();
        let names: std::collections::HashSet<_> = events.iter().map(QueueEvent::name).collect();
        assert_eq!(names.len(), events.len(), "names are unique");
        for event in events {
            assert!(
                ["queue.", "pool.", "run."]
                    .iter()
                    .any(|prefix| event.name().starts_with(prefix)),
                "{}",
                event.name()
            );
            let json = serde_json::to_value(&event).unwrap();
            assert_eq!(json["event"], event.name());
            let back: QueueEvent = serde_json::from_value(json).unwrap();
            assert_eq!(back, event);
        }
    }

    #[test]
    fn an_item_retried_event_without_by_person_reads_as_a_persons_retry() {
        let item = ItemId::new();
        let json = serde_json::json!({
            "event": "queue.item_retried",
            "item": item,
            "option": { "option": "run_phase_again" },
        });
        let event: QueueEvent = serde_json::from_value(json).unwrap();
        assert_eq!(
            event,
            QueueEvent::ItemRetried {
                item,
                option: RetryOption::RunPhaseAgain,
                by_person: true,
            }
        );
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
        assert_eq!(
            QueueEvent::RunResumed {
                run_id: "r".into(),
                reason: ResumeReason::Died,
                item: Some(item),
            }
            .item(),
            Some(&item)
        );
        assert_eq!(
            QueueEvent::RunnerStopped { runner: "r".into() }.item(),
            None
        );
        assert_eq!(QueueEvent::Resumed { runner: "r".into() }.item(), None);
    }

    #[test]
    fn pause_events_are_named_queue_paused_and_resumed() {
        let paused = QueueEvent::Paused {
            runner: "r".into(),
            reason: "release".into(),
            since: crate::test_util::t0(),
            until: None,
            allow: PauseAllow::Nothing,
        };
        assert_eq!(paused.name(), "queue.paused");
        assert_eq!(paused.item(), None);
        assert_eq!(
            QueueEvent::Resumed { runner: "r".into() }.name(),
            "queue.resumed"
        );
    }

    #[test]
    fn pool_and_run_events_use_the_design_names() {
        let pool = PoolKey::new("agent");
        let holder = Holder::run("r", "s");
        assert_eq!(
            QueueEvent::PoolGranted {
                pool: pool.clone(),
                holder: holder.clone(),
                item: None
            }
            .name(),
            "pool.granted"
        );
        assert_eq!(
            QueueEvent::PoolWaiting {
                pool,
                holder,
                item: None
            }
            .name(),
            "pool.waiting"
        );
    }
}
