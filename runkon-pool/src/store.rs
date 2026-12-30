//! The [`PoolStore`] trait: the whole interface between the crate and a pool backend.
//!
//! # Backend contract
//!
//! Every backend gives these guarantees, and `runkon_test_support::pool_store_conformance!`
//! checks them:
//!
//! - **Atomicity.** Each method is one atomic step. `acquire` counts the pool's places,
//!   ranks the holder and inserts its place (or its waiter row) without another call
//!   coming between, across threads and, for a database backend, across processes. So
//!   concurrent `acquire`s on a full pool take exactly `capacity` places. `reacquire` counts
//!   the places and keeps the holder's, or removes it and adds its waiter row, in one step
//!   too, so of the holders of a pool over its capacity only as many give way as are over
//!   it, also when they all ask together. A method that
//!   only reads (`grantable`, `status`, `sizes`) sees one committed state of everything it
//!   reads, and needn't keep writers out.
//! - **Capacity.** Capacity is stored per key or pattern as a *default* and an optional
//!   *override*. Each open records the [`PoolSpec`](crate::PoolSpec)s it is given as
//!   defaults (an upsert: the last open wins) and never touches an override;
//!   [`set_capacity`](PoolStore::set_capacity) writes the override, with its optional time
//!   limit, and [`reset_capacity`](PoolStore::reset_capacity) clears both. A default a later
//!   open no longer lists stays. The capacity in force for a key or pattern is its override,
//!   else its default; a concrete pool is sized by its exact key, else by the longest
//!   matching pattern (`merge:*` gives every `merge:…` key its own places). An exact key
//!   with only a default still beats a pattern with an override;
//!   [`PoolStatus::sized_by`] names the winner. A key nothing stored matches is
//!   [`PoolError::UnknownPool`]. Every method reads capacity inside its own atomic step, so
//!   every store on the same data (every process on one database) enforces the same number.
//!   Lowering capacity takes no place back by itself: a holder over it gives way at its next
//!   [`reacquire`](PoolStore::reacquire). A capacity of 0 makes every new `acquire` wait.
//!   Only [`reinstate`](PoolStore::reinstate) grants a place over capacity; nobody
//!   else is then granted until the count is below it.
//! - **Unlimited and external pools.** A spec may record its key as unlimited, or as
//!   external, which implies it ([`PoolSpec::unlimited`](crate::PoolSpec::unlimited),
//!   [`PoolSpec::external`](crate::PoolSpec::external)). An unlimited pool never fills:
//!   `acquire` and `reacquire` grant at once, nobody waits, and `grantable` names every
//!   waiter left in line. Its status and size report a size of kind
//!   [`Unlimited`](crate::PoolCapacity::Unlimited) or
//!   [`External`](crate::PoolCapacity::External), which has no places, default or override. `set_capacity` and `reset_capacity` refuse a key whose own
//!   entry is unlimited, or a concrete key an unlimited entry sizes, with
//!   [`PoolError::Unlimited`]. The one exception to "an open never touches an override":
//!   an open that records a key as unlimited clears its override, and a later open that
//!   records it as limited makes it limited again. Every [`Place`] a method returns has
//!   [`Place::external`] set from the specs in force in the same atomic step.
//! - **Time limits.** An override with an `until` counts while the caller's `now` (truncated)
//!   is before it, and no longer at exactly `until`. From then on every method, reads
//!   included, works as if the override were cleared, with no other call needed. A backend
//!   works this out from `now` at each call; a read must not remove the expired override.
//! - **Fencing.** A place carries a `token` (a ULID the crate makes on every grant) and a
//!   `generation` (one more than the highest generation among the pool's places at the
//!   time, or 1 for an empty pool). `renew`, `release` and `transfer` compare both against
//!   the current place and change nothing unless both match, returning [`Fenced::Stale`]. Generation
//!   is not a global counter: a place reaped and granted again to the same holder may
//!   repeat a generation, and the fresh token is what fences the old copy.
//! - **Grant order.** Waiters are granted in order of `priority` (lower first), then
//!   `waiting_since` (earlier first), then holder id, then holder kind. `acquire` never
//!   lets a holder overtake waiters ranked ahead of it, and `grantable` uses the same
//!   ranking. A holder that gives way in `reacquire` joins the line with the call's
//!   `priority` and `now`; one that keeps its place waits for nobody.
//!   [`reinstate`](PoolStore::reinstate) waits for nobody and leaves the other
//!   waiters as they are. A waiter's `priority` may change later through
//!   [`set_priority`](PoolStore::set_priority); its `waiting_since` never does.
//! - **Idempotency.** `acquire` by a holder that holds a place returns that place
//!   unchanged; a repeated `reacquire` with the same arguments returns the same, whether the
//!   holder kept its place or waits, while nothing else changes; `reinstate` by a holder with
//!   a place only extends its lease; `acquire`, `reacquire` or `join` by a holder already
//!   waiting keeps its original waiter row (only a process's waiter lease moves on); a
//!   second `release` or `transfer` of the same place is `Stale`; a second `cancel_wait`
//!   returns `false`.
//! - **Caller time.** Every time comes from the caller's `now`, truncated to whole
//!   microseconds; an `until` is truncated the same way. A backend never reads its own clock
//!   (no database time functions).
//! - **Grant time.** A place's `granted_at` is the `now` of the `acquire`, `transfer` or
//!   granting `reinstate` or `reacquire` that gave it to its holder. `renew`, `reinstate` of a
//!   place still held, a `reacquire` that keeps the place and a repeated `acquire` keep it.
//! - **Holder identity** is the holder's kind and id; the step or phase is stored with the
//!   place but is not part of the identity, so a holder has at most one place and at most
//!   one waiter row per pool. `reacquire` changes the step or phase of a place it keeps.
//! - **Expiry.** A place whose lease ran out still counts against capacity, and can still
//!   be renewed or reinstated, until [`reap_expired`](PoolStore::reap_expired) removes it.
//!   A lease still holds at exactly `lease_until`, unlike an override's `until`.
//! - **Waiter leases.** A [`Holder::Process`] waiter has a lease on its waiter row
//!   ([`Waiter::lease_until`](crate::Waiter::lease_until)): `join` sets it from its `lease`,
//!   `acquire` and `reacquire` set it from theirs when they put a process in line and
//!   refresh it when the process is already waiting (keeping its `priority` and
//!   `waiting_since`), and [`renew_wait`](PoolStore::renew_wait) extends it. Run and
//!   queue-item waiters have none. [`reap_expired`](PoolStore::reap_expired) removes a
//!   waiter whose `lease_until` is before `now`, in the same step as the expired places,
//!   and never one with no lease.
//! - **No transactions across stores.** A pool store's methods never join a transaction of
//!   another store (a workflow store, a queue store); a host orders the calls itself.

use chrono::{DateTime, Duration, Utc};

use crate::error::PoolError;
use crate::types::{Fenced, Holder, Place, PoolKey, PoolSize, PoolStatus};

/// A store of pools, their places and their waiters. See the module's
/// [backend contract](crate::store) for what every method guarantees.
pub trait PoolStore: Send + Sync {
    /// Take a place in `pool` for `holder`, or join the pool's waiters.
    ///
    /// Atomic: it either returns a place or leaves the holder waiting, never both.
    ///
    /// - If the holder (same kind and id) already holds a place in `pool`, returns that
    ///   place unchanged (same token, generation, `lease_until`, `granted_at` and step or
    ///   phase), even when its lease has run out but it hasn't been reaped. `lease` and `now`
    ///   are not applied.
    /// - Otherwise, when the pool has a free place (capacity minus its places, unreaped
    ///   expired ones included) and fewer than that many waiters rank ahead of the holder
    ///   (it ranks by its waiter row if it has one, else by `priority` and `now`), it
    ///   removes the holder's waiter row and grants a place with a fresh ULID token, the
    ///   next generation, `lease_until = now + lease` and `granted_at = now`.
    /// - Otherwise it joins the waiters with `priority` and `waiting_since = now`, unless it
    ///   is already waiting, in which case its row is kept as it is, and returns `None`.
    ///   A [`Holder::Process`] waiter's row gets `lease_until = now + lease` either way, so
    ///   a process that polls `acquire` keeps its place in line alive; its `priority` and
    ///   `waiting_since` stay. Run and queue-item waiter rows have no lease.
    ///
    /// A process is granted only when fewer waiters than the free places rank ahead of it,
    /// like any holder: the queue runner never grants it, so it calls `acquire` itself.
    ///
    /// Errors: [`PoolError::UnknownPool`] when no stored capacity matches `pool`, and
    /// [`PoolError::InvalidLease`] when `lease` is not positive or `now + lease` runs
    /// past the year 9999. Neither changes anything.
    fn acquire(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Option<Place>, PoolError>;

    /// Ask for `holder`'s place in `pool` again before its next piece of work: keep it while
    /// the pool isn't over its capacity, and otherwise give it back and wait for a place.
    ///
    /// Atomic, with the capacity in force at `now`:
    ///
    /// - If the holder (same kind and id) has a place in `pool`, and the pool has no more
    ///   places taken than its capacity (unreaped expired ones included), it keeps the place,
    ///   whoever waits. `holder`'s step or phase is stored with it; token, generation,
    ///   `lease_until` and `granted_at` stay. `priority` and `lease` are not applied.
    /// - If it has a place and the pool has more than its capacity, the place is removed, the
    ///   holder joins the waiters with `priority` and `waiting_since = now` (a process with
    ///   `lease_until = now + lease`), and the call returns `None`. Its old copy of the place is then stale. The next holder that asks
    ///   counts one place fewer, so only as many give way as are over the capacity.
    /// - If it has no place, also because it was reaped, it does exactly what
    ///   [`acquire`](Self::acquire) does.
    ///
    /// Call it only between pieces of work: it may take the place away.
    ///
    /// Errors: [`PoolError::UnknownPool`] when no stored capacity matches `pool`, and
    /// [`PoolError::InvalidLease`], as `acquire`. Neither changes anything.
    fn reacquire(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Option<Place>, PoolError>;

    /// Make sure `holder`, whose work is already going, has a place in `pool` until
    /// `now + lease`: renew the one it has, or take one again.
    ///
    /// This is not a way to start work: it passes the line and the capacity by. Use
    /// [`acquire`](Self::acquire) for that. It is for work already going inside a run or a
    /// queue item; a [`Holder::Process`] whose place was reaped waits in line again with
    /// `acquire` (or stops) instead.
    ///
    /// Atomic:
    ///
    /// - If the holder (same kind and id) has a place in `pool`, also one whose lease ran
    ///   out but that hasn't been reaped, it sets `lease_until = now + lease` and returns
    ///   the place with the same token, generation, `granted_at` and stored step or phase.
    /// - Otherwise it grants a place with a fresh ULID token, the next generation and
    ///   `lease_until = now + lease`, granted at `now`, whatever the capacity (0 included)
    ///   and whoever waits. The pool may then hold more places than its capacity, as after a
    ///   lowered capacity: nobody is granted by `acquire` until the count is below it.
    ///
    /// Either way the holder's own waiter row is removed, and other waiters are untouched.
    ///
    /// Errors: [`PoolError::UnknownPool`] when no stored capacity matches `pool`, and
    /// [`PoolError::InvalidLease`]. Neither changes anything.
    fn reinstate(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Place, PoolError>;

    /// Extend `place`'s lease to `now + lease`.
    ///
    /// Fenced and atomic: it applies only when the pool holds a place for the same holder
    /// with the same token and generation, and returns [`Fenced::Applied`] with the
    /// updated place, whose `granted_at` stays. A place released, reaped or granted again
    /// returns [`Fenced::Stale`] and changes nothing. A place whose lease ran out but that
    /// hasn't been reaped can still be renewed.
    ///
    /// `renew` never takes a place: a holder whose place was reaped (a process that slept
    /// past its lease, say) gets `Stale`, and the pool never holds more places than its
    /// capacity because of it. A [`Holder::Process`] that gets `Stale` waits in line again
    /// with [`acquire`](Self::acquire) or stops; the host decides.
    ///
    /// Errors: [`PoolError::InvalidLease`], changing nothing.
    fn renew(
        &self,
        place: &Place,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Place>, PoolError>;

    /// Give `place` back.
    ///
    /// Fenced and atomic, as [`renew`](Self::renew): it removes the place and returns
    /// [`Fenced::Applied`] only when token and generation match the current place;
    /// otherwise (a second release, a stale token or generation) it returns
    /// [`Fenced::Stale`] and changes nothing. Releasing does not grant the freed place:
    /// the host calls [`grantable`](Self::grantable) and then `acquire` for those holders.
    fn release(&self, place: &Place) -> Result<Fenced<()>, PoolError>;

    /// Join `pool`'s waiters without being granted a place, so the host can rank a holder
    /// in line and decide later (after an admission check, say) whether to `acquire` it.
    ///
    /// Atomic and idempotent: a holder already waiting keeps its original row (its
    /// `priority` and `waiting_since`), and a holder that already holds a place in `pool`
    /// is left as it is. Otherwise it joins with `priority` and `waiting_since = now`.
    /// Returns whether a waiter row was added.
    ///
    /// `lease` is the waiter lease: a [`Holder::Process`] must give `Some(lease)`, which
    /// sets its row's `lease_until = now + lease` (also when it is already waiting), and a
    /// run or queue item must give `None`. A process that doesn't renew it with
    /// [`renew_wait`](Self::renew_wait) or `acquire` leaves the line at the next
    /// [`reap_expired`](Self::reap_expired) once it runs out.
    ///
    /// Errors: [`PoolError::UnknownPool`] when no stored capacity matches `pool`, and
    /// [`PoolError::InvalidLease`] when `lease` doesn't fit the holder's kind, is not
    /// positive or runs past the year 9999. Neither changes anything.
    fn join(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        lease: Option<Duration>,
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError>;

    /// Extend a waiting [`Holder::Process`]'s waiter lease in `pool` to `now + lease`, as
    /// its wrapper does every few seconds while it waits.
    ///
    /// Atomic. Returns `true` when the holder (same kind and id) has a waiter row in `pool`;
    /// only its `lease_until` changes. Returns `false`, changing nothing, when it isn't
    /// waiting there: its row was reaped, it was granted a place, or it never joined. The
    /// host then calls [`acquire`](Self::acquire) again or stops.
    ///
    /// Errors: [`PoolError::UnknownPool`] when no stored capacity matches `pool`, and
    /// [`PoolError::InvalidLease`] for a run or queue-item holder (they have no waiter
    /// lease), a lease that is not positive or one past the year 9999. None changes
    /// anything.
    fn renew_wait(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError>;

    /// Hand `place` over to another holder, as a queue item passes its place to the run
    /// that starts its phase.
    ///
    /// Fenced and atomic, as [`renew`](Self::renew): it applies only when the pool holds
    /// a place for `place`'s holder with the same token and generation, and otherwise
    /// returns [`Fenced::Stale`] and changes nothing. When it applies, the place belongs
    /// to `to` (with `to`'s step or phase), with a fresh ULID token, the next generation
    /// and `lease_until = now + lease`, and its `granted_at` is `now`; the old holder's copy
    /// is then stale. Any waiter row `to` has in the pool is removed. The pool's count of
    /// places doesn't change.
    ///
    /// Errors: [`PoolError::InvalidTransfer`] when `to` already holds another place in
    /// the pool (or is the place's own holder), and [`PoolError::InvalidLease`]. Neither
    /// changes anything.
    fn transfer(
        &self,
        place: &Place,
        to: &Holder,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Place>, PoolError>;

    /// Remove `holder` from `pool`'s waiters. Returns whether it was waiting; a second
    /// call is a no-op that returns `false`. It doesn't touch a place the holder holds.
    fn cancel_wait(&self, pool: &PoolKey, holder: &Holder) -> Result<bool, PoolError>;

    /// Change the `priority` of `holder`'s waiter row in `pool`, so it is granted in a new
    /// order (as a queue moves an item whose run is already waiting).
    ///
    /// Atomic. It changes only the waiter row's `priority`: never its `waiting_since`, so
    /// among waiters of equal priority it keeps its place by time, and never a place.
    /// Returns `true` when the holder was waiting (the row is written, even with the same
    /// priority), and `false`, changing nothing, when it isn't waiting, including when it
    /// holds a place in `pool`. `now` is the caller's time for the step; nothing stores it.
    ///
    /// Errors: [`PoolError::UnknownPool`] when no stored capacity matches `pool`, changing
    /// nothing.
    fn set_priority(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError>;

    /// The waiters next in line for `pool`'s free places: the first `capacity − places`
    /// waiters in grant order (every waiter, for an unlimited pool), or none when the pool
    /// is full. Reads only; the host
    /// grants each by calling `acquire` for it. `now` decides which overrides still count.
    ///
    /// Errors: [`PoolError::UnknownPool`] when no stored capacity matches `pool`.
    fn grantable(&self, pool: &PoolKey, now: DateTime<Utc>) -> Result<Vec<Holder>, PoolError>;

    /// Remove and return every place, in every pool, whose lease ran out before `now`
    /// (`lease_until < now`), ordered by pool and then token. Atomic; a second call at the
    /// same `now` returns nothing. The reaped holders' `renew` and `release` are then
    /// [`Fenced::Stale`].
    ///
    /// In the same atomic step it removes every waiter row whose lease ran out before `now`:
    /// a [`Holder::Process`] that stopped renewing it leaves the line. Waiters with no lease
    /// (runs and queue items) are never removed this way. The removed waiters aren't
    /// returned.
    fn reap_expired(&self, now: DateTime<Utc>) -> Result<Vec<Place>, PoolError>;

    /// Every pool with places or waiters, and every exact key with a stored default or an
    /// override that counts at `now`, ordered by key; each with its size (the places in
    /// force, the default, and the live size with its time limit), the key or pattern that
    /// sizes it, its
    /// places (ordered by holder) and its waiters in grant order. A pattern appears only
    /// through the concrete keys in use. A default a later open no longer lists stays in
    /// force and is listed. An override past its time limit is reported as none. A pool that
    /// holds rows but that nothing stored matches is listed with a size of kind
    /// [`NotConfigured`](crate::PoolCapacity::NotConfigured) and no `sized_by`. An unlimited
    /// or external pool has a size of that kind.
    fn status(&self, now: DateTime<Utc>) -> Result<Vec<PoolStatus>, PoolError>;

    /// Every stored key and pattern with its own size, ordered by key, also when no pool it
    /// sizes is in use: its size (the places in force, the default, and the live size with its
    /// time limit, or unlimited or external). Reads only, in one atomic step.
    ///
    /// An override past its time limit is reported as none. An entry with nothing in force at
    /// `now` (such an override and no default) is left out: [`status`](Self::status) and
    /// [`acquire`](Self::acquire) treat it as unknown. A pool in use that nothing stored
    /// matches isn't here, only in `status`. [`PoolSize::sizing`] finds the entry that sizes
    /// a pool.
    fn sizes(&self, now: DateTime<Utc>) -> Result<Vec<PoolSize>, PoolError>;

    /// What [`status`](Self::status) and [`sizes`](Self::sizes) return at `now`, read in one
    /// atomic step where the backend can, so both see the same committed state and the
    /// capacities are read once.
    ///
    /// The provided body calls `status` and then `sizes`, two steps. The SQLite and in-memory
    /// stores read both in one step; a store that wraps another should forward this method
    /// to it, so its callers keep the single read.
    fn status_and_sizes(
        &self,
        now: DateTime<Utc>,
    ) -> Result<(Vec<PoolStatus>, Vec<PoolSize>), PoolError> {
        Ok((self.status(now)?, self.sizes(now)?))
    }

    /// Set the override capacity of `key`, a concrete key or a pattern ending in `*`, so
    /// every store on the same data enforces `capacity` from its next call, until `until` if
    /// one is given.
    ///
    /// The override counts while `now` is before `until`. From `until` on, every call works
    /// as if it were cleared: nothing has to reset it, and no place is taken back by it. A call
    /// replaces the whole override, so `until: None` removes an earlier time limit.
    ///
    /// Atomic. It never touches places or waiters. Raising capacity makes waiters
    /// grantable at once, in grant order (the host's next [`grantable`](Self::grantable)
    /// names them). Lowering it takes no place back by itself: current holders keep their
    /// places until they release them or ask again with [`reacquire`](Self::reacquire), and
    /// `acquire` waits until the count is below the new capacity. 0 is allowed: every
    /// new `acquire` waits. A key with no default becomes known, and is
    /// [`PoolError::UnknownPool`] again once its override ends, unless a pattern matches it.
    /// An open never changes an override, except to clear one on a key it records as
    /// unlimited.
    ///
    /// Errors: [`PoolError::InvalidSpec`] for an empty key or a `*` that isn't last,
    /// [`PoolError::Unlimited`] for a key or pattern stored as unlimited or a concrete key an
    /// unlimited pattern sizes, and [`PoolError::InvalidUntil`] for an `until` that isn't
    /// after `now` (both truncated to whole microseconds) or is past the year 9999. None
    /// changes anything, an earlier override included.
    fn set_capacity(
        &self,
        key: &PoolKey,
        capacity: u32,
        until: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<(), PoolError>;

    /// Clear the override of `key` (a concrete key or a pattern), so its stored default
    /// applies again in every store on the same data. Returns whether it had an override that
    /// counted at `now`: a second call returns `false`, and so does a call once the
    /// override's time limit has passed. A key left with no default is forgotten, and is
    /// [`PoolError::UnknownPool`] again unless a pattern matches it.
    ///
    /// Errors: [`PoolError::InvalidSpec`] for an empty key or a `*` that isn't last, and
    /// [`PoolError::Unlimited`] as for [`set_capacity`](Self::set_capacity), changing
    /// nothing.
    fn reset_capacity(&self, key: &PoolKey, now: DateTime<Utc>) -> Result<bool, PoolError>;
}
