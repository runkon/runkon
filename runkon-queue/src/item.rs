//! Queue items: the host's data, its phase plan and where the item is.

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, DurationRound, Utc};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::after::After;
use crate::claim::{Attempt, Claim};
use crate::conflict::BaseConflict;
use crate::error::QueueError;
use crate::park::Park;
use crate::phase::PhaseName;
use crate::send_back::SendBack;
use crate::state::{PhaseState, PhaseStep};

/// How many claims an item may fail or let expire before it goes to a person, unless the
/// item says otherwise.
pub const DEFAULT_MAX_ATTEMPTS: u32 = 1;

/// A queue item's id: a ULID the crate makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "utoipa", schema(value_type = String))]
#[serde(transparent)]
pub struct ItemId(Ulid);

impl ItemId {
    /// A new, unique id.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self(Ulid::new())
    }

    /// The id wrapping `ulid`.
    pub fn from_ulid(ulid: Ulid) -> Self {
        Self(ulid)
    }

    /// The id's ULID.
    pub fn ulid(&self) -> Ulid {
        self.0
    }
}

impl fmt::Display for ItemId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl FromStr for ItemId {
    type Err = QueueError;

    /// Parse an id from its 26-character ULID text.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ulid::from_string(s)
            .map(Self)
            .map_err(|_| QueueError::InvalidId(s.to_string()))
    }
}

runkon_pool::__schema_twin! {
    /// Something an item depends on: another queue item, which the queue resolves itself, or
    /// something outside the queue (a pull request, an issue in another tracker), which the
    /// host resolves through [`QueueHost::blocker`](crate::QueueHost::blocker).
    ///
    /// A client must accept a value it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum ItemRef {
        /// Another item in this queue.
        Item(ItemId),
        /// Something the host knows about, named by a kind and an id of the host's choosing.
        External {
            /// What it is, such as `pr` or `issue`.
            kind: String,
            /// Its id, in the host's terms.
            id: String,
        },
    }
}

impl ItemRef {
    /// A reference to something outside the queue.
    pub fn external(kind: impl Into<String>, id: impl Into<String>) -> Self {
        Self::External {
            kind: kind.into(),
            id: id.into(),
        }
    }
}

runkon_pool::__schema_twin! {
    omitted("base_conflict");
    derive(::utoipa::ToSchema);
    /// One item in the queue, with the host's data `P`.
    ///
    /// Stores keep `P` as JSON ([`StoredItem`]); [`encode`](Self::encode) and
    /// [`StoredItem::decode`] convert. `claim`, `claim_generation` and `revision` belong to
    /// the store: [`QueueStore::update`](crate::QueueStore::update) ignores the caller's
    /// copies.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct QueueItem<P> {
        /// The item's id.
        pub id: ItemId,
        /// The item's place in the queue, lower first; also its priority in the pools it
        /// waits for, unless the host's [`pool_priority`](crate::QueueHost::pool_priority)
        /// says otherwise.
        pub position: i64,
        /// The host's data.
        pub payload: P,
        /// This item's phases, in order: the host's phases minus the optional ones it skips.
        pub phases: Vec<PhaseName>,
        /// Which phase the item is in, and how far it got.
        pub phase: PhaseState,
        /// What must be done before the item starts. Resolved by the queue for
        /// [`ItemRef::Item`] and by the host otherwise.
        pub depends_on: Vec<ItemRef>,
        /// Another item this one waits for, and what to do when it is done.
        pub after: Option<After>,
        /// Why the item is parked and what a person may do, when it is parked.
        pub park: Option<Park>,
        /// The current claim. Store-owned.
        pub claim: Option<Claim>,
        /// Claims that failed or expired since the item was enqueued or a person last
        /// retried it, oldest first.
        pub attempts: Vec<Attempt>,
        /// How many failed or expired claims park the item for a person. At least 1.
        pub max_attempts: u32,
        /// The host's key for the work the item stands for, if it gave one. At most one item
        /// that isn't done has a given key; a done item keeps its key as history, and no
        /// longer counts. See [`QueueStore::enqueue`](crate::QueueStore::enqueue).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub unique_key: Option<String>,
        /// The host's mark that merging the new base conflicts, for its merge to resolve at
        /// the item's turn. Set and cleared by the host only
        /// ([`set_base_conflict`](Self::set_base_conflict),
        /// [`clear_base_conflict`](Self::clear_base_conflict)); no transition touches it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub base_conflict: Option<BaseConflict>,
        /// Every time the item was sent back to an earlier phase, oldest first: where from
        /// and to, the run, when, and the host's reason
        /// ([`RunVerdict::SendBack`](crate::RunVerdict::SendBack),
        /// [`send_back`](Self::send_back)). The host passes them to the run it creates for
        /// the phase. A person's retry keeps them, no longer [counted](SendBack::counted).
        /// The queue's to change: [`QueueStore::update`](crate::QueueStore::update) writes
        /// the caller's copy, so a host keeps the records it read.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub send_backs: Vec<SendBack>,
        /// The highest claim generation granted on this item. Store-owned.
        pub claim_generation: u64,
        /// The item's revision, which fences
        /// [`QueueStore::update`](crate::QueueStore::update). Store-owned.
        pub revision: u64,
        /// The caller's `now` when the item was enqueued.
        pub created_at: DateTime<Utc>,
        /// The caller's `now` at the item's last write.
        pub updated_at: DateTime<Utc>,
    }
}

/// A queue item as a store keeps it: the payload as JSON.
pub type StoredItem = QueueItem<serde_json::Value>;

impl<P> QueueItem<P> {
    /// Whether the item is parked for a person.
    pub fn is_parked(&self) -> bool {
        self.park.is_some()
    }

    /// Whether the item is done.
    pub fn is_done(&self) -> bool {
        matches!(self.phase, PhaseState::Done { .. })
    }

    /// The item's unique key while it counts: `None` when it has none or is done.
    pub(crate) fn open_key(&self) -> Option<&str> {
        self.unique_key.as_deref().filter(|_| !self.is_done())
    }

    /// The phase the item is in, or `None` when pending or done.
    pub fn current_phase(&self) -> Option<&PhaseName> {
        match &self.phase {
            PhaseState::InPhase { name, .. } => Some(name),
            _ => None,
        }
    }

    /// The phase the item works in next: the first planned phase when pending, the phase
    /// after the current one when that is done, else the current phase. `None` when the
    /// item is done or has finished its last phase.
    pub fn next_phase(&self) -> Option<&PhaseName> {
        match &self.phase {
            PhaseState::Pending => self.phases.first(),
            PhaseState::InPhase {
                name,
                step: PhaseStep::Done,
                ..
            } => {
                let index = self.phases.iter().position(|p| p == name)?;
                self.phases.get(index + 1)
            }
            PhaseState::InPhase { name, .. } => Some(name),
            PhaseState::Done { .. } => None,
        }
    }

    /// Whether the item has a claim whose lease still holds at `now` (a lease holds up to
    /// and including `lease_until`).
    pub fn has_live_claim(&self, now: DateTime<Utc>) -> bool {
        self.claim.as_ref().is_some_and(|c| c.is_live(now))
    }

    /// Whether the item has started, for
    /// [`Placement::BeforeUnstarted`](crate::Placement::BeforeUnstarted): worked out from
    /// what is stored now, not from the item's history. The phases in `preparatory` don't
    /// count as a start; every other phase does.
    ///
    /// An item has *not* started when it has no live claim at `now` to work in a phase that
    /// counts ([`next_phase`](Self::next_phase)), and it is:
    ///
    /// - pending;
    /// - in a preparatory phase ahead of the first planned phase that counts, at any step; or
    /// - waiting in that first phase that counts, with no run and nothing to resume. An item
    ///   started over, or put back to waiting after a failed start or run, hasn't started.
    ///
    /// Everything else has started: a run or a gate in a phase that counts, a chosen resume,
    /// any later phase (a preparatory one too), and a done item, also one a person closed. A
    /// park changes nothing: a parked item follows the phase state it keeps. An item
    /// [sent back](Self::send_backs) from a phase that counts has started too, wherever it
    /// waits, until a person's retry; so it keeps its place ahead of new items.
    ///
    /// The runner moves an item from its last preparatory phase to the next phase just before
    /// it ends its claim. In between, the item reads as started, as one about to start does.
    ///
    /// An outside [`QueueStore`](crate::QueueStore) calls this on the items it reads inside
    /// its atomic step.
    pub fn has_started(&self, preparatory: &[PhaseName], now: DateTime<Utc>) -> bool {
        let counts = |phase: &PhaseName| !preparatory.contains(phase);
        if self.has_live_claim(truncate(now)) && self.next_phase().is_some_and(counts) {
            return true;
        }
        if self
            .send_backs
            .iter()
            .any(|record| record.counted && counts(&record.from))
        {
            return true;
        }
        match &self.phase {
            PhaseState::Pending => false,
            PhaseState::Done { .. } => true,
            PhaseState::InPhase {
                name,
                step,
                run_id,
                resume,
                ..
            } => {
                let Some(current) = self.phases.iter().position(|p| p == name) else {
                    // Not in the plan: never put a block ahead of an item we can't place.
                    return true;
                };
                match self.phases.iter().position(counts) {
                    None => false,
                    Some(first) if current == first => {
                        *step != PhaseStep::Waiting || run_id.is_some() || resume.is_some()
                    }
                    Some(first) => current > first,
                }
            }
        }
    }

    /// Check the item's shape: a non-empty phase plan, a `max_attempts` of at least 1, and
    /// a `unique_key` that isn't empty.
    ///
    /// Errors: [`QueueError::InvalidItem`].
    pub fn validate(&self) -> Result<(), QueueError> {
        check_shape(&self.phases, self.max_attempts, self.unique_key.as_deref())
    }

    /// The item with `payload` in place of its own.
    pub fn with_payload<Q>(&self, payload: Q) -> QueueItem<Q> {
        QueueItem {
            id: self.id,
            position: self.position,
            payload,
            phases: self.phases.clone(),
            phase: self.phase.clone(),
            depends_on: self.depends_on.clone(),
            after: self.after.clone(),
            park: self.park.clone(),
            claim: self.claim.clone(),
            attempts: self.attempts.clone(),
            max_attempts: self.max_attempts,
            unique_key: self.unique_key.clone(),
            base_conflict: self.base_conflict.clone(),
            send_backs: self.send_backs.clone(),
            claim_generation: self.claim_generation,
            revision: self.revision,
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}

impl<P: Serialize> QueueItem<P> {
    /// The item as a store keeps it, with the payload as JSON.
    ///
    /// Errors: [`QueueError::Payload`] when the payload doesn't serialize.
    pub fn encode(&self) -> Result<StoredItem, QueueError> {
        let payload = serde_json::to_value(&self.payload).map_err(QueueError::payload(self.id))?;
        Ok(self.with_payload(payload))
    }
}

impl StoredItem {
    /// The item with its JSON payload read as `P`.
    ///
    /// Errors: [`QueueError::Payload`] when the JSON isn't a `P`.
    pub fn decode<P: DeserializeOwned>(&self) -> Result<QueueItem<P>, QueueError> {
        let payload =
            serde_json::from_value(self.payload.clone()).map_err(QueueError::payload(self.id))?;
        Ok(self.with_payload(payload))
    }

    /// The run of the item's current phase, if it has started one.
    pub fn phase_run(&self) -> Option<&str> {
        match &self.phase {
            PhaseState::InPhase {
                run_id: Some(run_id),
                ..
            } => Some(run_id),
            _ => None,
        }
    }
}

/// An item to enqueue. Build one with [`NewItem::new`], whose id is fresh and whose
/// position is "at the end".
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct NewItem<P> {
    /// The item's id. Enqueuing an id already in the store returns that item unchanged.
    pub id: ItemId,
    /// Where it goes; `None` puts it after every item in the store.
    pub position: Option<i64>,
    /// The host's data.
    pub payload: P,
    /// Its phase plan, usually from [`Phases::plan`](crate::Phases::plan).
    pub phases: Vec<PhaseName>,
    /// What must be done before it starts.
    pub depends_on: Vec<ItemRef>,
    /// How many failed or expired claims park it for a person. At least 1.
    pub max_attempts: u32,
    /// The host's key for the work it stands for. Enqueuing an item whose key an item that
    /// isn't done already has stores nothing and returns that item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unique_key: Option<String>,
}

impl<P> NewItem<P> {
    /// A new item with a fresh id, placed at the end, with no dependencies, no unique key
    /// and [`DEFAULT_MAX_ATTEMPTS`].
    pub fn new(payload: P, phases: Vec<PhaseName>) -> Self {
        Self {
            id: ItemId::new(),
            position: None,
            payload,
            phases,
            depends_on: Vec::new(),
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            unique_key: None,
        }
    }

    /// The item with `id`.
    pub fn with_id(mut self, id: ItemId) -> Self {
        self.id = id;
        self
    }

    /// The item at `position`.
    pub fn at_position(mut self, position: i64) -> Self {
        self.position = Some(position);
        self
    }

    /// The item depending on `refs`.
    pub fn depending_on(mut self, refs: Vec<ItemRef>) -> Self {
        self.depends_on = refs;
        self
    }

    /// The item with an attempt cap of `max_attempts`.
    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts;
        self
    }

    /// The item with the unique key `key`.
    pub fn with_unique_key(mut self, key: impl Into<String>) -> Self {
        self.unique_key = Some(key.into());
        self
    }

    /// Check the item's shape: a non-empty phase plan, a `max_attempts` of at least 1, and
    /// a `unique_key` that isn't empty.
    ///
    /// Errors: [`QueueError::InvalidItem`].
    pub fn validate(&self) -> Result<(), QueueError> {
        check_shape(&self.phases, self.max_attempts, self.unique_key.as_deref())
    }

    /// The queue item a store writes for this one: pending, at `position`, revision 1, with
    /// `created_at` and `updated_at` set to `now` truncated to whole microseconds. For
    /// backends; a host enqueues through [`QueueStore::enqueue`](crate::QueueStore::enqueue).
    pub fn into_item(self, position: i64, now: DateTime<Utc>) -> QueueItem<P> {
        let now = truncate(now);
        QueueItem {
            id: self.id,
            position,
            payload: self.payload,
            phases: self.phases,
            phase: PhaseState::Pending,
            depends_on: self.depends_on,
            after: None,
            park: None,
            claim: None,
            attempts: Vec::new(),
            max_attempts: self.max_attempts,
            unique_key: self.unique_key,
            base_conflict: None,
            send_backs: Vec::new(),
            claim_generation: 0,
            revision: 1,
            created_at: now,
            updated_at: now,
        }
    }
}

impl<P: Serialize> NewItem<P> {
    /// The item with its payload as JSON, as [`QueueStore::enqueue`](crate::QueueStore::enqueue)
    /// takes it.
    ///
    /// Errors: [`QueueError::Payload`] when the payload doesn't serialize.
    pub fn encode(self) -> Result<NewItem<serde_json::Value>, QueueError> {
        Ok(NewItem {
            id: self.id,
            position: self.position,
            payload: serde_json::to_value(&self.payload).map_err(QueueError::payload(self.id))?,
            phases: self.phases,
            depends_on: self.depends_on,
            max_attempts: self.max_attempts,
            unique_key: self.unique_key,
        })
    }
}

fn check_shape(
    phases: &[PhaseName],
    max_attempts: u32,
    unique_key: Option<&str>,
) -> Result<(), QueueError> {
    if phases.is_empty() {
        return Err(QueueError::InvalidItem("the phase plan is empty".into()));
    }
    if max_attempts == 0 {
        return Err(QueueError::InvalidItem(
            "max_attempts must be at least 1".into(),
        ));
    }
    if unique_key.is_some_and(str::is_empty) {
        return Err(QueueError::InvalidItem("the unique key is empty".into()));
    }
    Ok(())
}

/// Whether writing `next` over `stored` can let something start, so a store raises the
/// wake counter in the same write: it clears a park (a retry, or an `after` hold set on a
/// parked item), clears or changes an `after` hold, reopens a done item, changes the
/// dependencies, moves the item or sends it back to an earlier phase. The runner's own
/// writes (a phase started, ended or moved, a park, an attempt) match none of these, except
/// clearing an `after` hold whose other item is done and a send-back, which give at most
/// one more poll.
pub(crate) fn wakes<P>(stored: &QueueItem<P>, next: &QueueItem<P>) -> bool {
    (stored.park.is_some() && next.park.is_none())
        || next.send_backs.len() > stored.send_backs.len()
        || (stored.after.is_some() && stored.after != next.after)
        || (stored.is_done() && !next.is_done())
        || stored.depends_on != next.depends_on
        || stored.position != next.position
}

/// `t` truncated to whole microseconds, as every store keeps its times.
pub(crate) fn truncate(t: DateTime<Utc>) -> DateTime<Utc> {
    // Truncating to a microsecond only fails for times near the representable limits;
    // fall back to the time as given rather than fail.
    t.duration_trunc(chrono::Duration::microseconds(1))
        .unwrap_or(t)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::park::ParkReason;
    use crate::state::ResumeFrom;
    use crate::test_util::{claim_until, item, t0, TestPayload};

    #[test]
    fn item_ids_are_ulids_and_parse_back() {
        let id = ItemId::new();
        let text = id.to_string();
        assert_eq!(text.len(), 26);
        assert_eq!(text.parse::<ItemId>().unwrap(), id);
        assert_eq!(ItemId::from_ulid(id.ulid()), id);
        assert!(matches!(
            "not-a-ulid".parse::<ItemId>(),
            Err(QueueError::InvalidId(_))
        ));
    }

    #[test]
    fn item_ids_serialize_as_text() {
        let id = ItemId::new();
        assert_eq!(
            serde_json::to_value(id).unwrap(),
            serde_json::json!(id.to_string())
        );
    }

    #[test]
    fn item_refs_round_trip() {
        for r in [ItemRef::Item(ItemId::new()), ItemRef::external("pr", "42")] {
            let json = serde_json::to_string(&r).unwrap();
            assert_eq!(serde_json::from_str::<ItemRef>(&json).unwrap(), r);
        }
    }

    #[test]
    fn a_new_item_is_pending_at_revision_one() {
        let it = item();
        assert_eq!(it.phase, PhaseState::Pending);
        assert_eq!(it.revision, 1);
        assert_eq!(it.claim_generation, 0);
        assert_eq!(it.max_attempts, DEFAULT_MAX_ATTEMPTS);
        assert_eq!(it.created_at, t0());
        assert!(!it.is_parked() && !it.is_done());
        assert_eq!(it.next_phase().map(PhaseName::as_str), Some("check"));
        assert_eq!(it.current_phase(), None);
    }

    #[test]
    fn into_item_truncates_times() {
        let now = t0() + chrono::Duration::nanoseconds(1_234_567);
        let it = NewItem::new((), vec!["a".into()]).into_item(0, now);
        assert_eq!(it.created_at.timestamp_subsec_nanos(), 1_234_000);
        assert_eq!(it.updated_at, it.created_at);
    }

    #[test]
    fn next_phase_follows_the_plan() {
        let mut it = item();
        it.phase = PhaseState::in_phase("check", PhaseStep::Running);
        assert_eq!(it.next_phase().map(PhaseName::as_str), Some("check"));
        it.phase = PhaseState::in_phase("check", PhaseStep::Done);
        assert_eq!(it.next_phase().map(PhaseName::as_str), Some("run"));
        it.phase = PhaseState::in_phase("finish", PhaseStep::Done);
        assert_eq!(it.next_phase(), None);
        it.phase = PhaseState::Done {
            closed_by_person: false,
            at: t0(),
        };
        assert_eq!(it.next_phase(), None);
        assert!(it.is_done());
    }

    #[test]
    fn shape_is_validated() {
        assert!(matches!(
            NewItem::new((), vec![]).validate(),
            Err(QueueError::InvalidItem(_))
        ));
        assert!(matches!(
            NewItem::new((), vec!["a".into()])
                .with_max_attempts(0)
                .validate(),
            Err(QueueError::InvalidItem(_))
        ));
        assert!(matches!(
            NewItem::new((), vec!["a".into()])
                .with_unique_key("")
                .validate(),
            Err(QueueError::InvalidItem(_))
        ));
        let mut it = item();
        assert!(it.validate().is_ok());
        it.unique_key = Some(String::new());
        assert!(matches!(it.validate(), Err(QueueError::InvalidItem(_))));
    }

    #[test]
    fn a_unique_key_is_carried_and_counts_until_the_item_is_done() {
        let new = NewItem::new(1u8, vec!["a".into()]).with_unique_key("ticket-1");
        let mut stored = new.encode().unwrap().into_item(0, t0());
        assert_eq!(stored.open_key(), Some("ticket-1"));
        let decoded: QueueItem<u8> = stored.decode().unwrap();
        assert_eq!(decoded.unique_key.as_deref(), Some("ticket-1"));
        stored.phase = PhaseState::Done {
            closed_by_person: false,
            at: t0(),
        };
        assert_eq!(stored.open_key(), None);
        assert_eq!(stored.unique_key.as_deref(), Some("ticket-1"));
    }

    #[test]
    fn an_item_written_without_a_unique_key_still_reads() {
        let it = item();
        let json = serde_json::to_value(&it).unwrap();
        assert!(json.get("unique_key").is_none());
        assert!(json.get("base_conflict").is_none());
        assert!(json.get("send_backs").is_none());
        assert_eq!(serde_json::from_value::<QueueItem<()>>(json).unwrap(), it);
        let new = NewItem::new((), vec!["a".into()]);
        let json = serde_json::to_value(&new).unwrap();
        assert!(json.get("unique_key").is_none());
        assert_eq!(serde_json::from_value::<NewItem<()>>(json).unwrap(), new);
    }

    #[test]
    fn payload_round_trips_through_json() {
        let payload = TestPayload {
            title: "fix the thing".into(),
            number: 7,
        };
        let it = NewItem::new(payload.clone(), vec!["a".into()]).into_item(3, t0());
        let stored = it.encode().unwrap();
        assert_eq!(stored.payload["title"], "fix the thing");
        let back: QueueItem<TestPayload> = stored.decode().unwrap();
        assert_eq!(back, it);
    }

    #[test]
    fn a_payload_of_the_wrong_shape_is_a_payload_error() {
        let stored = NewItem::new(serde_json::json!("text"), vec!["a".into()]).into_item(0, t0());
        assert!(matches!(
            stored.decode::<TestPayload>(),
            Err(QueueError::Payload { item, .. }) if item == stored.id
        ));
    }

    #[test]
    fn a_payload_that_does_not_serialize_names_the_item() {
        // JSON object keys must be strings, so a tuple key can't be written.
        let payload = std::collections::BTreeMap::from([((1u8, 2u8), 3u8)]);
        let new = NewItem::new(payload, vec!["a".into()]);
        let id = new.id;
        let it = new.clone().into_item(0, t0());
        assert!(matches!(
            it.encode(),
            Err(QueueError::Payload { item, .. }) if item == id
        ));
        assert!(matches!(
            new.encode(),
            Err(QueueError::Payload { item, .. }) if item == id
        ));
    }

    #[test]
    fn new_item_builders() {
        let id = ItemId::new();
        let new = NewItem::new(1u8, vec!["a".into()])
            .with_id(id)
            .at_position(5)
            .depending_on(vec![ItemRef::external("pr", "1")])
            .with_max_attempts(3);
        assert_eq!(new.id, id);
        assert_eq!(new.position, Some(5));
        assert_eq!(new.depends_on.len(), 1);
        assert_eq!(new.max_attempts, 3);
        let encoded = new.encode().unwrap();
        assert_eq!(encoded.payload, serde_json::json!(1));
    }

    #[test]
    fn a_claim_holds_up_to_its_lease() {
        let mut it = item();
        assert!(!it.has_live_claim(t0()));
        it.claim = Some(crate::test_util::claim_until(&it, t0()));
        assert!(it.has_live_claim(t0()));
        assert!(!it.has_live_claim(t0() + chrono::Duration::microseconds(1)));
    }

    /// `item()` in `phase` at `step`.
    fn at(phase: &str, step: PhaseStep) -> QueueItem<()> {
        let mut it = item();
        it.phase = PhaseState::in_phase(phase, step);
        it
    }

    #[test]
    fn started_follows_the_phase_state() {
        let check: &[PhaseName] = &["check".into()];
        let started =
            |it: &QueueItem<()>, preparatory: &[PhaseName]| it.has_started(preparatory, t0());
        assert!(!started(&item(), &[]) && !started(&item(), check));

        // In the preparatory phase, at any step.
        let gated = || PhaseStep::Gated { gate: None };
        for step in [
            PhaseStep::Waiting,
            PhaseStep::Running,
            gated(),
            PhaseStep::Done,
        ] {
            assert!(!started(&at("check", step.clone()), check), "{step:?}");
            // With no mark, `check` is the first phase that counts.
            let waiting = step == PhaseStep::Waiting;
            assert_eq!(started(&at("check", step), &[]), !waiting);
        }

        // In the first phase that counts.
        assert!(!started(&at("run", PhaseStep::Waiting), check));
        for step in [PhaseStep::Running, gated(), PhaseStep::Done] {
            assert!(started(&at("run", step.clone()), check), "{step:?}");
        }
        let with = |with_run: Option<&str>, with_resume: Option<ResumeFrom>| {
            let mut it = at("run", PhaseStep::Waiting);
            if let PhaseState::InPhase { run_id, resume, .. } = &mut it.phase {
                *run_id = with_run.map(str::to_string);
                *resume = with_resume;
            }
            it
        };
        assert!(started(&with(Some("r"), None), check));
        let resume = ResumeFrom {
            run_id: "r".into(),
            step: None,
        };
        assert!(started(&with(None, Some(resume)), check));

        // A later phase, marked or not.
        assert!(started(&at("finish", PhaseStep::Waiting), check));
        assert!(started(
            &at("finish", PhaseStep::Waiting),
            &["check".into(), "finish".into()]
        ));
        assert!(started(&at("run", PhaseStep::Waiting), &[]));

        // A plan with no phase that counts, and a phase that isn't in the plan.
        let all: &[PhaseName] = &["check".into(), "run".into(), "finish".into()];
        assert!(!started(&at("finish", PhaseStep::Running), all));
        assert!(started(&at("deploy", PhaseStep::Waiting), all));

        for closed_by_person in [false, true] {
            let mut done = item();
            done.phase = PhaseState::Done {
                closed_by_person,
                at: t0(),
            };
            assert!(started(&done, all));
        }
    }

    #[test]
    fn a_live_claim_on_a_phase_that_counts_is_a_start() {
        let check: &[PhaseName] = &["check".into()];
        let claimed = |mut it: QueueItem<()>| {
            it.claim = Some(claim_until(&it, t0()));
            it
        };
        // Pending: the claim is to work in `check`.
        assert!(claimed(item()).has_started(&[], t0()));
        assert!(!claimed(item()).has_started(check, t0()));
        assert!(!claimed(at("check", PhaseStep::Running)).has_started(check, t0()));
        // With `check` done, the claim is to work in `run`.
        assert!(claimed(at("check", PhaseStep::Done)).has_started(check, t0()));

        let waiting = claimed(at("run", PhaseStep::Waiting));
        assert!(waiting.has_started(check, t0()));
        // The lease holds through its last microsecond, then no longer counts.
        assert!(waiting.has_started(check, t0() + chrono::Duration::nanoseconds(999)));
        assert!(!waiting.has_started(check, t0() + chrono::Duration::microseconds(1)));
    }

    #[test]
    fn a_parked_item_follows_the_phase_state_it_keeps() {
        for (step, started) in [(PhaseStep::Waiting, false), (PhaseStep::Running, true)] {
            let mut it = at("run", step);
            it.park(
                ParkReason::Held {
                    note: "wait".into(),
                },
                t0(),
            )
            .unwrap();
            assert_eq!(it.has_started(&["check".into()], t0()), started);
        }
    }

    #[test]
    fn wakes_on_what_can_let_an_item_start() {
        let stored = item();
        let changed = |f: &dyn Fn(&mut QueueItem<()>)| {
            let mut next = stored.clone();
            f(&mut next);
            next
        };
        let hold = After {
            item: ItemId::new(),
            then: None,
            phase: None,
            since: t0(),
        };

        assert!(
            wakes(
                &stored,
                &changed(&|it: &mut QueueItem<()>| it.position += 1)
            ),
            "a move"
        );
        assert!(
            wakes(
                &stored,
                &changed(&|it: &mut QueueItem<()>| {
                    it.depends_on = vec![ItemRef::external("pr", "1")]
                })
            ),
            "new dependencies"
        );

        let mut parked = stored.clone();
        parked
            .park(ParkReason::Held { note: "x".into() }, t0())
            .unwrap();
        let mut retried = parked.clone();
        retried.park = None;
        assert!(wakes(&parked, &retried), "a park cleared");
        assert!(!wakes(&stored, &parked), "a park set");

        let mut held = stored.clone();
        held.after = Some(hold.clone());
        assert!(!wakes(&stored, &held), "a hold set");
        assert!(wakes(&held, &stored), "a hold cleared");
        let mut moved_hold = held.clone();
        moved_hold.after = Some(After {
            item: ItemId::new(),
            ..hold
        });
        assert!(wakes(&held, &moved_hold), "a hold changed");

        let mut done = stored.clone();
        done.phase = PhaseState::Done {
            closed_by_person: true,
            at: t0(),
        };
        assert!(wakes(&done, &stored), "a done item reopened");
        assert!(!wakes(&stored, &done), "an item done");

        assert!(
            !wakes(
                &stored,
                &changed(&|it: &mut QueueItem<()>| {
                    it.phase = PhaseState::in_phase("check", PhaseStep::Running)
                })
            ),
            "a phase started"
        );
        assert!(
            !wakes(
                &stored,
                &changed(&|it: &mut QueueItem<()>| it.max_attempts = 7)
            ),
            "another field"
        );
        assert!(!wakes(&stored, &stored.clone()), "nothing changed");
    }
}
