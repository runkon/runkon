//! A queue of work items that move through host-defined phases, one workflow run per
//! phase: the milestone queue as a library, with no host types.
//!
//! - **Items.** A [`QueueItem<P>`] carries the host's data `P` (stored as JSON), its
//!   position, its own phase plan, where it is ([`PhaseState`]), what it depends on, an
//!   optional [`After`] hold on another item, a [`Park`] when a person must act, and its
//!   [`Claim`] and [`Attempt`]s. [`QueueStore::reposition`] moves a block of items
//!   before or after another, or to the front or the end, in one atomic step, and
//!   [`QueueStore::enqueue_at`] places a batch of new items the same way ([`Placement`]).
//!   [`Placement::BeforeUnstarted`] puts them ahead of every item that hasn't started.
//! - **Unique keys.** An item may carry a key for the work it stands for
//!   ([`NewItem::with_unique_key`]). At most one item that isn't done has a given key:
//!   enqueuing another returns the one that has it.
//! - **Removing.** [`QueueStore::remove_unchanged`] removes several items in one atomic
//!   step, or none when any of them changed, is gone or is claimed ([`RemoveOutcome`]).
//!   [`QueueStore::remove`] removes one whatever its state.
//! - **Phases.** The host defines its [`Phases`], each with a workflow and the pool its
//!   start needs; an item may skip the optional ones. An item goes pending → each phase
//!   (waiting, running, gated, done) → done, or is parked. The transition methods on
//!   [`QueueItem`] take the caller's `now`, refuse illegal moves and return the
//!   [`QueueEvent`]s they make (named `queue.*`).
//! - **Parking.** A [`ParkReason`] and [`RetryOption`]s, the recommended first: resume
//!   from a step, run the phase again, start over, close as done. A [`BeingFixed`] mark
//!   says someone is on it, until it runs out.
//! - **Base conflicts.** A [`BaseConflict`] mark says merging the new base into an item's
//!   work conflicts, and the host's merge resolves it at the item's turn, with no person.
//!   The host sets and clears it ([`QueueItem::set_base_conflict`]) and writes the item with
//!   [`QueueStore::update`]; the item keeps its place and its turn.
//! - **Sending back.** A phase's run may end with the item sent back to an earlier phase
//!   ([`RunVerdict::SendBack`]), or the host sends back an item that waits
//!   ([`QueueItem::send_back`]). The item waits in that phase with no run and is never
//!   parked on the way; it keeps a [`SendBack`] record of why, which the host hands to the
//!   phase's next run. [`PhaseDef::max_send_backs`] limits how often it goes back to a
//!   phase.
//! - **Remembered phases.** A phase marked [`PhaseDef::remembered`](PhaseDef::remembered())
//!   has its completed run's ending stored by the host's [`subject`](QueueHost::subject)
//!   and [`fingerprint`](QueueHost::fingerprint) ([`RememberedResult`]), and reused with no
//!   run until the fingerprint changes.
//! - **`after` holds.** An item waits until another is done; the hold ends with an
//!   [`AfterEnd`] when the other item fails, leaves or needs a person, and the waiting
//!   item's [`ParkReason::AfterEnded`] keeps a copy of the other item's park reason.
//! - **Claims.** One claimant per item, with a lease and fencing; a failed or expired claim
//!   is an attempt, and at the item's cap (default 1) the item goes to a person with the
//!   attempts listed. An agent's claim goes through the host's admission check
//!   ([`claim_with_admission`]).
//! - **Waits.** [`wait_for`] works out what an item waits for, in a fixed order, from plain
//!   [`WaitFacts`]; [`pool_line`] finds its place in a pool's line.
//! - **The host.** [`QueueHost`] is what the queue asks of the application that embeds it.
//!   It may choose the pool an item takes its place in ([`QueueHost::pool`]), and hold one
//!   item's start ([`QueueHost::may_start`]) without holding the pool.
//! - **The runner.** [`Runner`] is the one scheduler per database: each poll it reaps
//!   expired places, claims and dead runs (resuming a dead run up to
//!   [`RunnerConfig::max_resumes`] times, not counting the deaths of a run that waits at a
//!   gate for a person), grants free pool places in queue order (starting an item's phase,
//!   or resuming a suspended run, through the host and its admission check), and moves items
//!   whose run ended to their next phase, done or parked. Its lease, stop flag, [`Pause`],
//!   resume counts and gate deaths live in a [`RunnerStore`]. A paused runner keeps the
//!   queue's books but starts nothing new, except what its [`PauseAllow`] permits;
//!   [`queue_busy`] says when a paused queue is idle. Its record also says which items'
//!   start the host holds, and why, for any process to read
//!   ([`RunnerRecord::start_holds_at`]). It polls on an interval, and at once when a
//!   [watched](Runner::watch) [`WakeSignal`] goes up: the stores raise one when something
//!   can start (an item added or retried, a place given back, a run ended).
//!   `docs/queue-runner.md` is the guide for a host adopting it.
//!
//! # Storage boundary
//!
//! [`QueueStore`] (with [`SchemaStore`]) is the whole interface to a backend; its module
//! documents the backend contract. Times come from the caller's `now`; ids and claim tokens
//! are ULIDs the crate makes; payloads are JSON; no backend type appears in the trait, the
//! types or [`QueueError`]. [`InMemoryQueueStore`] is always available, and
//! `runkon_test_support::queue_store_conformance!` checks a backend. [`RunnerStore`] is the
//! runner's own interface, implemented by both stores and checked by
//! `runkon_test_support::runner_store_conformance!`.
//!
//! With the `sqlite` feature, `SqliteQueueStore` keeps the queue in SQLite tables prefixed
//! `runkon_queue_` (`QUEUE_SCHEMA_DDL`). It opens with `open(path)`, or with
//! `open_checked` on a connection the host shares with runkon-flow's and runkon-pool's
//! SQLite stores; opening refuses a newer schema and never migrates, and the host calls
//! [`SchemaStore::migrate`] at startup. `docs/storage/queue-tables.md` describes the
//! tables in neutral terms, for a backend that writes its own DDL.
//!
//! With the `utoipa` feature, the serializable types derive `utoipa::ToSchema`, for a host
//! that describes them in an OpenAPI document.
//!
//! ```
//! use chrono::{Duration, Utc};
//! use runkon_queue::{
//!     ClaimEnd, ClaimRefusal, Claimant, InMemoryQueueStore, NewItem, PhaseDef, Phases,
//!     QueueStore,
//! };
//!
//! # fn main() -> Result<(), runkon_queue::QueueError> {
//! let phases = Phases::new(vec![
//!     PhaseDef::new("run", "ticket-to-pr", "agent").running_agents(),
//!     PhaseDef::new("finish", "verify-and-merge", "merge:repo/main"),
//! ])?;
//! let store = InMemoryQueueStore::new();
//! let now = Utc::now();
//!
//! let item = store.enqueue(
//!     NewItem::new(serde_json::json!({ "ticket": 42 }), phases.plan(&[])?),
//!     now,
//! )?;
//! let claim = store
//!     .claim(&item.id, &Claimant::agent("runner-1"), Duration::minutes(10), now)?
//!     .into_granted()
//!     .expect("the item is free");
//!
//! // One claimant per item: a second one is refused while the lease holds.
//! let second = store.claim(&item.id, &Claimant::agent("runner-2"), Duration::minutes(10), now)?;
//! assert!(matches!(second.refusal(), Some(ClaimRefusal::Held { .. })));
//!
//! assert!(store.end_claim(&claim, ClaimEnd::Succeeded, now)?.is_applied());
//! # Ok(())
//! # }
//! ```

pub mod after;
pub mod cancel;
pub mod claim;
pub mod conflict;
pub mod error;
pub mod event;
pub mod host;
pub mod item;
pub mod memory;
pub mod park;
pub mod phase;
pub mod placement;
pub mod remember;
pub mod remove;
pub mod runner;
pub mod runner_store;
pub mod schema;
pub mod send_back;
#[cfg(feature = "sqlite")]
pub mod sqlite;
pub mod state;
pub mod store;
pub mod wait;

pub use after::{
    after_status, find_after_target, After, AfterEnd, AfterHold, AfterStatus, AfterTarget,
};
pub use cancel::{CancelFinished, RunEnder};
pub use claim::{
    claim_on, claim_with_admission, end_claim_on, expire_claim_on, holds_claim, lease_until,
    Attempt, AttemptEnd, Claim, ClaimEnd, ClaimEnded, ClaimOutcome, ClaimRefusal, Claimant,
    ClaimantKind, Claimed,
};
pub use conflict::BaseConflict;
pub use error::QueueError;
pub use event::QueueEvent;
pub use host::{
    Admission, ItemLabel, PhaseLaunch, QueueHost, ResumeReason, RunResume, RunStart, RunVerdict,
    StartGate, StartVerdict, HOST_PRIORITY_MIN,
};
pub use item::{ItemId, ItemRef, NewItem, QueueItem, StoredItem, DEFAULT_MAX_ATTEMPTS};
pub use memory::InMemoryQueueStore;
pub use park::{recommended_options, BeingFixed, Park, ParkReason, RetryOption};
pub use phase::{PhaseDef, PhaseName, Phases, DEFAULT_MAX_SEND_BACKS};
pub use placement::Placement;
pub use remember::{PhaseMemo, RememberedOutcome, RememberedResult, StartTries};
pub use remove::{ItemRevision, RemoveBlock, RemoveBlocked, RemoveOutcome};
pub use runkon_pool::{Fenced, PoolKey, WakeCounter, WakeMark, WakeSignal};
pub use runner::{
    queue_busy, queue_busy_in, PollReport, Runner, RunnerConfig, RunnerStop, RunnerStores,
    RUNNER_CLAIMANT,
};
pub use runner_store::{
    GateDeath, HoldLogEntry, Pause, PauseAllow, PoolHold, RunnerBeat, RunnerClaim, RunnerInfo,
    RunnerLease, RunnerRecord, RunnerStore, StartHold,
};
pub use schema::{SchemaStore, SchemaVersions, QUEUE_SCHEMA_VERSION};
pub use send_back::{SendBack, SendBackReason, SendBackStart};
#[cfg(feature = "sqlite")]
pub use sqlite::{SqliteQueueStore, QUEUE_SCHEMA_DDL};
pub use state::{PhaseState, PhaseStep, ResumeFrom};
pub use store::QueueStore;
pub use wait::{
    holds_or_waits, place_in_line, pool_line, wait_for, Blocker, BlockerStatus, PersonRequest,
    PoolLine, RunPause, RunnerState, UsageHold, Wait, WaitFacts,
};

/// Fixtures for the unit tests: plain values, no host or store.
#[cfg(test)]
pub(crate) mod test_util {
    use chrono::{DateTime, TimeZone, Utc};
    use runkon_flow::dsl::GateKind;
    use runkon_flow::types::GateWait;
    use serde::{Deserialize, Serialize};

    use crate::claim::{Claim, Claimant};
    use crate::item::{NewItem, QueueItem};

    /// A host payload.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct TestPayload {
        pub title: String,
        pub number: u32,
    }

    /// A fixed time far from the real clock.
    pub fn t0() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2031, 1, 1, 0, 0, 0)
            .single()
            .expect("a valid, unambiguous UTC time")
    }

    /// A pending item planned through `check`, `run` and `finish`.
    pub fn item() -> QueueItem<()> {
        NewItem::new((), vec!["check".into(), "run".into(), "finish".into()]).into_item(0, t0())
    }

    /// A human approval gate in `run_id`.
    pub fn gate(run_id: &str) -> GateWait {
        GateWait {
            run_id: run_id.into(),
            step_id: None,
            gate_name: "approve".into(),
            kind: GateKind::HumanApproval,
            prompt: Some("ship it?".into()),
            options: vec![],
            approvals_needed: None,
            since: "2031-01-01T00:00:00Z".into(),
        }
    }

    /// A claim on `item` whose lease holds until `until`.
    pub fn claim_until<P>(item: &QueueItem<P>, until: DateTime<Utc>) -> Claim {
        Claim {
            item: item.id,
            claimant: Claimant::agent("a"),
            token: ulid::Ulid::new().to_string(),
            generation: 1,
            lease_until: until,
            since: t0(),
            run_id: None,
        }
    }
}
