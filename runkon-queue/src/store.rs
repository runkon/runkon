//! The [`QueueStore`] trait: the whole interface between the queue and a backend.
//!
//! # Backend contract
//!
//! Every backend gives these guarantees, and `runkon_test_support::queue_store_conformance!`
//! checks them:
//!
//! - **Atomicity.** Each method is one atomic step: it reads the item, decides and writes
//!   without another call coming between, across threads and, for a database backend,
//!   across processes. So of two concurrent `claim`s on a free item, exactly one is granted.
//! - **Fencing.** An item's `revision` fences [`update`](QueueStore::update): it applies
//!   only when the caller's revision is the stored one, and returns [`Fenced::Stale`],
//!   changing nothing, otherwise. A claim's `token` (a ULID the crate makes on every grant)
//!   and `generation` (the item's previous claim generation plus one) fence
//!   [`renew_claim`](QueueStore::renew_claim), [`attach_run`](QueueStore::attach_run) and
//!   [`end_claim`](QueueStore::end_claim): they apply only while both match the item's
//!   current claim.
//! - **Store-owned fields.** `claim`, `claim_generation`, `revision` and `created_at` are
//!   the store's: `update` keeps the stored values, whatever the caller's copy holds.
//!   Recording an attempt (a failed or expired claim) bumps `revision`, so a host's copy
//!   read before it is stale.
//! - **Claims and attempts.** The rules of [`claim_on`](crate::claim_on),
//!   [`end_claim_on`](crate::end_claim_on) and [`expire_claim_on`](crate::expire_claim_on):
//!   one claimant per item; a failed or expired claim is an attempt; at `max_attempts`
//!   attempts the same step parks the item with
//!   [`ParkReason::AttemptsExhausted`](crate::ParkReason::AttemptsExhausted). A backend
//!   applies them by calling those functions on the item it read, inside its atomic step.
//!   A lease still holds at exactly `lease_until`.
//! - **Ordering.** [`list`](QueueStore::list) and [`list_open`](QueueStore::list_open) order
//!   items by `position`, then by id (ULID order, which is the order the ids were made in,
//!   to the millisecond).
//! - **Placement.** [`reposition`](QueueStore::reposition) and
//!   [`enqueue_at`](QueueStore::enqueue_at) are each one atomic step: the block of items
//!   ends up together, in the order given, at the [`Placement`], and every other item keeps
//!   its relative order. They change only `position`, and `revision` and `updated_at` of the
//!   items whose position changed; never a claim, a phase, a park, `after` or attempts. The
//!   store may renumber the whole queue to make room (`0, 1, 2, …` in the new order), and
//!   positions it writes are never negative. A block already in its place is a no-op.
//!   For [`Placement::BeforeUnstarted`], the same atomic step finds the first item that
//!   [hasn't started](crate::QueueItem::has_started), from the items and claims stored at
//!   that moment, so a `claim` racing it comes wholly before or wholly after.
//!   Both backends compute positions with the crate's one placement function, so they agree.
//! - **Idempotency.** Enqueuing an id already stored (with `enqueue` or `enqueue_at`)
//!   returns the stored item unchanged and doesn't move it; a second `remove` returns `false`; a second `end_claim` is `Stale`; a second
//!   `reap_expired_claims` at the same `now` returns nothing.
//! - **Unique keys.** At most one item that isn't done has a given
//!   [`unique_key`](crate::QueueItem::unique_key), across threads and processes. `enqueue`
//!   and `enqueue_at` return the item that has the key and store nothing for the duplicate;
//!   `update` returns [`QueueError::KeyTaken`] and changes nothing. A done item keeps its
//!   key but no longer counts. Items with no key are never compared.
//! - **Conditional removal.** [`remove_unchanged`](QueueStore::remove_unchanged) removes
//!   every item given or none, in one atomic step: a claim racing it either is granted, and
//!   then blocks the removal, or finds the item gone.
//! - **Remembered results.** [`remember`](QueueStore::remember),
//!   [`remembered`](QueueStore::remembered) and [`forget`](QueueStore::forget) keep at most
//!   one [`RememberedResult`] per subject and phase, replaced whole by a later `remember`.
//!   They are independent of the items: no item method reads or changes them, so a result
//!   outlives [`remove`](QueueStore::remove) and a restart. Their `recorded_at` is the
//!   caller's. [`remembered_many`](QueueStore::remembered_many) gives each distinct subject
//!   what `remembered` gives it: no entry when nothing is stored, and an error in its own
//!   entry when its result can't be read, which never hides the others. An empty list reads
//!   nothing, and a list of any length works.
//! - **Caller time.** Every time comes from the caller's `now`, truncated to whole
//!   microseconds. A backend never reads its own clock (no database time functions).
//! - **Ids** are ULIDs the crate makes ([`ItemId::new`](crate::ItemId::new)); a backend never
//!   makes its own.
//! - **Payloads** are JSON ([`StoredItem`]); a backend stores them as JSON text and returns
//!   them unchanged.
//! - **No backend types.** Nothing in the trait or [`QueueError`] names a backend type; a
//!   backend's own errors are boxed into [`QueueError::Backend`].
//! - **No transactions across stores.** A queue store's methods never join a transaction of
//!   another store (a workflow store, a pool store); a host orders the calls itself.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Duration, Utc};

use crate::claim::{Claim, ClaimEnd, ClaimEnded, Claimant, Claimed};
use crate::error::QueueError;
use crate::item::{ItemId, NewItem, StoredItem};
use crate::phase::PhaseName;
use crate::placement::Placement;
use crate::remember::RememberedResult;
use crate::remove::{ItemRevision, RemoveOutcome};
use crate::Fenced;

/// A store of queue items. See the module's [backend contract](crate::store) for what every
/// method guarantees.
///
/// Not generic over the host's payload, so it is usable as `dyn QueueStore`: items go in and
/// out as [`StoredItem`]s with JSON payloads ([`NewItem::encode`],
/// [`StoredItem::decode`](crate::QueueItem::decode)).
pub trait QueueStore: Send + Sync {
    /// Add `item` to the queue, pending, at revision 1, with `created_at = updated_at =
    /// now`.
    ///
    /// Idempotent by id: when an item with `item.id` is stored, returns it unchanged and
    /// writes nothing. A `position` of `None` puts the item after every stored item (the
    /// highest position plus one, or 0 in an empty store).
    ///
    /// Unique by key: when the id isn't stored but an item that isn't done has the same
    /// [`unique_key`](NewItem::unique_key), returns that item unchanged and writes nothing.
    /// The returned id then differs from the one given. The key is free again once that
    /// item is done or removed. An item with no key is never a duplicate.
    ///
    /// Errors: [`QueueError::InvalidItem`] for an empty phase plan, a `max_attempts` of 0
    /// or an empty unique key, changing nothing.
    fn enqueue(
        &self,
        item: NewItem<serde_json::Value>,
        now: DateTime<Utc>,
    ) -> Result<StoredItem, QueueError>;

    /// Add a batch of new items as one block, in the order given, at `place`, in one atomic
    /// step, so a crash can't leave some of them elsewhere.
    ///
    /// Each new item is stored as [`enqueue`](Self::enqueue) stores it (pending, revision
    /// 1, `created_at = updated_at = now`), except that its `position` comes from `place`:
    /// each [`NewItem::position`] is ignored. [`Placement::Last`] gives what `enqueue` with
    /// a `position` of `None` gives. [`Placement::BeforeUnstarted`] puts the batch ahead of
    /// every stored item that hasn't started, as of this step. Making room may renumber stored items, which bumps
    /// their `revision` and `updated_at`, as [`reposition`](Self::reposition) does.
    ///
    /// Idempotent by id: an item whose id is already stored is not written or moved; the
    /// others still form the block. Returns the items in the order given, each as stored
    /// after the step. An empty batch returns an empty list and writes nothing.
    ///
    /// Unique by key, as `enqueue`: an item whose key an item that isn't done has, stored
    /// or earlier in the batch, isn't stored, and the item that has the key is returned in
    /// its place. So the list has one entry per item given, and may name an item twice. The
    /// anchor may be an item that has one of the keys.
    ///
    /// Errors, changing nothing: [`QueueError::InvalidItem`] for an empty phase plan, a
    /// `max_attempts` of 0 or an empty unique key; [`QueueError::InvalidPlacement`] for an
    /// id given twice or an anchor among the items; [`QueueError::NotFound`] for an anchor
    /// not stored.
    fn enqueue_at(
        &self,
        items: Vec<NewItem<serde_json::Value>>,
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Vec<StoredItem>, QueueError>;

    /// Move `items` as one block, in the order given, to `place`: directly before or after
    /// the anchor, ahead of or behind every other item, or directly ahead of the first item
    /// that hasn't started ([`Placement::BeforeUnstarted`], worked out in this same step from
    /// what is stored). Every other item keeps its relative order.
    ///
    /// One atomic step, so no other write comes between the moves. It changes only
    /// `position`, and `revision` (plus one) and `updated_at` (`now`) of the items whose
    /// position changed. It never touches a claim, a phase, a park, `after` or attempts.
    /// The store may renumber other items to make room; positions stay non-negative.
    /// Items already in place (`First` or `Last` on the items already at that end, in
    /// that order) are a no-op, not an error.
    ///
    /// Moving ahead of a claimed or running item changes nothing for that item: order
    /// only decides which unclaimed item is granted next. A caller holding a copy of a
    /// moved item (the runner included) gets [`Fenced::Stale`] from
    /// [`update`](Self::update) and rereads, as after any `update`.
    ///
    /// Returns every item in its new order, as [`list`](Self::list) would.
    ///
    /// Errors, changing nothing: [`QueueError::InvalidPlacement`] when `items` is empty,
    /// an id repeats, or the anchor is among `items`; [`QueueError::NotFound`] for an item
    /// or an anchor not stored.
    fn reposition(
        &self,
        items: &[ItemId],
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Vec<StoredItem>, QueueError>;

    /// The item with `id`, or `None`. Reads only.
    fn get(&self, id: &ItemId) -> Result<Option<StoredItem>, QueueError>;

    /// Every item, ordered by `position` and then id. Reads only.
    fn list(&self) -> Result<Vec<StoredItem>, QueueError>;

    /// Every item that isn't done ([`is_done`](crate::QueueItem::is_done)), parked ones
    /// included, in the order of [`list`](Self::list). Reads only.
    ///
    /// The runner calls it several times per poll, so a database backend filters in its
    /// query: finished items kept in the queue must not be read and decoded here.
    fn list_open(&self) -> Result<Vec<StoredItem>, QueueError>;

    /// Write the caller's changes to `item` (its position, payload, plan, phase,
    /// dependencies, `after`, park, attempts, `max_attempts` and `unique_key`).
    ///
    /// Fenced and atomic: it applies only when `item.revision` is the stored revision, then
    /// stores the item with `revision + 1` and `updated_at = now`, keeping the stored
    /// `claim`, `claim_generation` and `created_at`, and returns [`Fenced::Applied`] with
    /// the stored item. A stale revision returns [`Fenced::Stale`] and changes nothing.
    ///
    /// A host sets a [`unique_key`](crate::QueueItem::unique_key) on an item it stored
    /// before by writing it here, and clears it with `None`.
    ///
    /// Errors, changing nothing: [`QueueError::NotFound`] when no item has `item.id`;
    /// [`QueueError::InvalidItem`] for an empty phase plan, a `max_attempts` of 0 or an
    /// empty unique key; and, at the stored revision, [`QueueError::KeyTaken`] when the
    /// item as written isn't done and another item that isn't done has its key. That goes
    /// for setting a key and for reopening a done item alike.
    fn update(
        &self,
        item: &StoredItem,
        now: DateTime<Utc>,
    ) -> Result<Fenced<StoredItem>, QueueError>;

    /// Remove the item with `id`, whatever its state and claim. Returns whether it was
    /// stored; a second call returns `false`. Items holding on it with `after` see it as
    /// gone ([`AfterEnd::OtherLeft`](crate::AfterEnd::OtherLeft)). To leave an item in
    /// flight alone, use [`remove_unchanged`](Self::remove_unchanged).
    fn remove(&self, id: &ItemId) -> Result<bool, QueueError>;

    /// Remove every item in `items`, or none of them, in one atomic step.
    ///
    /// They all go, and the outcome is [`RemoveOutcome::Removed`], when each is stored at
    /// the revision given and has no live claim at `now` (a lease holds up to and including
    /// `lease_until`). Otherwise nothing changes, and [`RemoveOutcome::Blocked`] names every
    /// item in the way, in the order given, and why
    /// ([`RemoveBlocked`](crate::RemoveBlocked)). Claiming an item or renewing its lease
    /// doesn't bump its revision, so the claim is checked by itself. An empty list is
    /// `Removed`, and an item given twice is checked twice and removed once.
    ///
    /// A claim racing the removal either is granted, and the item is then still there, or
    /// returns [`QueueError::NotFound`]. Items holding on a removed one with `after` see it
    /// as gone, as with [`remove`](Self::remove).
    ///
    /// Only a live claim counts. An expired one that hasn't been reaped doesn't block the
    /// removal, though the item's run may still be going, for example after the machine
    /// slept; a host that minds also checks the item's [`phase`](crate::QueueItem::phase)
    /// in the copy it read, which the revision then vouches for.
    fn remove_unchanged(
        &self,
        items: &[ItemRevision],
        now: DateTime<Utc>,
    ) -> Result<RemoveOutcome, QueueError>;

    /// Claim the item with `id` for `claimant`, with a lease of `lease` from `now`.
    ///
    /// Atomic, by the rules of [`claim_on`](crate::claim_on): a claim whose lease ran out
    /// (`lease_until < now`) is first ended as an expired attempt, which may park the item
    /// at its cap and is returned in [`Claimed::expired`]; then a live claim by the same
    /// claimant is returned unchanged, another claimant is refused
    /// ([`ClaimRefusal::Held`](crate::ClaimRefusal::Held)), as is a done, parked or
    /// capped item; otherwise a claim is granted with a fresh token and the next
    /// generation.
    ///
    /// This is the store's fenced write only: it doesn't ask the host's admission check
    /// ([`claim_with_admission`](crate::claim_with_admission) does).
    ///
    /// Errors: [`QueueError::NotFound`] and [`QueueError::InvalidLease`] (a lease that is
    /// not positive or runs past the year 9999), neither changing anything.
    fn claim(
        &self,
        id: &ItemId,
        claimant: &Claimant,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Claimed, QueueError>;

    /// Extend `claim`'s lease to `now + lease`.
    ///
    /// Fenced and atomic: applies only while `claim`'s token and generation match the
    /// item's current claim, returning [`Fenced::Applied`] with the updated claim; a claim
    /// ended, reaped or replaced returns [`Fenced::Stale`] and changes nothing. A claim
    /// whose lease ran out but that hasn't been ended can still be renewed. Doesn't bump
    /// the item's revision.
    ///
    /// Errors: [`QueueError::InvalidLease`], changing nothing.
    fn renew_claim(
        &self,
        claim: &Claim,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Claim>, QueueError>;

    /// Record `run_id` as the run started under `claim`, so an attempt that ends it names
    /// the run.
    ///
    /// Fenced and atomic, as [`renew_claim`](Self::renew_claim); replaces an earlier run
    /// id. Doesn't bump the item's revision.
    fn attach_run(
        &self,
        claim: &Claim,
        run_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Claim>, QueueError>;

    /// End `claim` with `end`.
    ///
    /// Fenced and atomic, by the rules of [`end_claim_on`](crate::end_claim_on): it applies
    /// only while `claim` is current, removes it and returns [`Fenced::Applied`] with the
    /// ended claim. [`ClaimEnd::Failed`] records an attempt and, at the item's cap, parks
    /// it with the attempts listed, in the same step. A second call, or a stale claim,
    /// returns [`Fenced::Stale`] and changes nothing.
    fn end_claim(
        &self,
        claim: &Claim,
        end: ClaimEnd,
        now: DateTime<Utc>,
    ) -> Result<Fenced<ClaimEnded>, QueueError>;

    /// End every claim whose lease ran out before `now` (`lease_until < now`) as an expired
    /// attempt, by the rules of [`expire_claim_on`](crate::expire_claim_on), and return
    /// them ordered by item id. Atomic; a second call at the same `now` returns nothing.
    /// The reaped claims' fenced calls are then [`Fenced::Stale`].
    fn reap_expired_claims(&self, now: DateTime<Utc>) -> Result<Vec<ClaimEnded>, QueueError>;

    /// The ending remembered for `subject` in `phase`, whatever its fingerprint, or `None`.
    /// Reads only.
    fn remembered(
        &self,
        subject: &str,
        phase: &PhaseName,
    ) -> Result<Option<RememberedResult>, QueueError>;

    /// The endings remembered for `subjects` in `phase`, by subject: what
    /// [`remembered`](Self::remembered) returns for each, in one call. For a host that lists
    /// its queue with each item's stored answer. Reads only.
    ///
    /// A subject with nothing stored has no entry, and one given twice has one entry. An
    /// empty list returns an empty map and reads nothing. The list may have any length.
    ///
    /// A stored result that can't be read is an `Err` in its own subject's entry, so the
    /// others are still usable. The outer `Err` means that the read failed as a whole.
    ///
    /// The default calls `remembered` once per distinct subject, so it isn't one atomic
    /// step. It can't tell an unreadable result from a store that is down, so it puts every
    /// error in its subject's entry and never returns the outer `Err`. A store should
    /// override it with one read.
    fn remembered_many(
        &self,
        subjects: &[&str],
        phase: &PhaseName,
    ) -> Result<BTreeMap<String, Result<RememberedResult, QueueError>>, QueueError> {
        let distinct: BTreeSet<&str> = subjects.iter().copied().collect();
        Ok(distinct
            .into_iter()
            .filter_map(|subject| {
                let result = self.remembered(subject, phase).transpose()?;
                Some((subject.to_string(), result))
            })
            .collect())
    }

    /// Store `result`, replacing any earlier one for its subject and phase in one atomic
    /// step, with `recorded_at` truncated to whole microseconds.
    ///
    /// The runner calls it when a [remembered](crate::PhaseDef::remembered()) phase's run
    /// ends. A host moving onto the queue calls it to bring the answers it already has.
    fn remember(&self, result: &RememberedResult) -> Result<(), QueueError>;

    /// Remove every phase's result for `subject`, in one atomic step, and return how many
    /// there were; a second call returns 0. For a host whose subject is deleted.
    ///
    /// Items are untouched: one parked on a remembered answer stays parked, and a run of the
    /// subject still going stores its ending when it finishes.
    fn forget(&self, subject: &str) -> Result<usize, QueueError>;
}
