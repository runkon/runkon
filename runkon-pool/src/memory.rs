//! An in-memory pool store, for tests and hosts that need no persistence.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, Duration, Utc};

use crate::error::PoolError;
use crate::schema::{SchemaStore, SchemaVersions, POOL_SCHEMA_VERSION};
use crate::spec::{self, Capacities};
use crate::store::PoolStore;
use crate::types::{
    Fenced, Holder, Place, PoolCapacity, PoolKey, PoolSize, PoolSpec, PoolStatus, Waiter,
};
use crate::wake::{self, WakeCounter};

/// A holder's identity within a pool: its kind and id.
type HolderKey = (&'static str, String);

fn holder_key(holder: &Holder) -> HolderKey {
    (holder.kind(), holder.id().to_string())
}

#[derive(Debug, Default)]
struct PoolState {
    places: BTreeMap<HolderKey, Place>,
    waiters: BTreeMap<HolderKey, Waiter>,
}

impl PoolState {
    fn is_empty(&self) -> bool {
        self.places.is_empty() && self.waiters.is_empty()
    }

    fn waiters_in_order(&self) -> Vec<Waiter> {
        let mut waiters: Vec<Waiter> = self.waiters.values().cloned().collect();
        waiters.sort_by(spec::grant_order);
        waiters
    }

    fn taken(&self) -> u32 {
        u32::try_from(self.places.len()).unwrap_or(u32::MAX)
    }

    /// The free places for a pool of size `capacity`, or `None` when it has no limit.
    fn free(&self, capacity: &PoolCapacity) -> Option<u32> {
        spec::free(capacity, self.taken())
    }

    /// One more than the highest generation among the places.
    fn next_generation(&self) -> u64 {
        let highest = self.places.values().map(|p| p.generation).max();
        highest.unwrap_or(0) + 1
    }

    /// Give `holder`, which has no place here, a new one in this pool, `pool`, granted at
    /// `now` (truncated), and remove its waiter row. The caller has decided that it may have
    /// one.
    fn grant(
        &mut self,
        pool: &PoolKey,
        holder: &Holder,
        lease_until: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Place {
        let key = holder_key(holder);
        self.waiters.remove(&key);
        let place = Place {
            pool: pool.clone(),
            holder: holder.clone(),
            token: ulid::Ulid::new().to_string(),
            generation: self.next_generation(),
            lease_until,
            granted_at: now,
            external: false,
        };
        self.places.insert(key, place.clone());
        place
    }

    /// Grant `holder`, which has no place here, one if there is room and its turn has come,
    /// and otherwise put it in line, keeping a waiter row it has. A process's waiter row
    /// gets `lease_until` as its lease. `now` is truncated.
    fn grant_or_join(
        &mut self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        capacity: &PoolCapacity,
        lease_until: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Option<Place> {
        let waiters: Vec<Waiter> = self.waiters.values().cloned().collect();
        let free = self.free(capacity);
        let waiter_lease = spec::waiter_lease(holder, lease_until);
        match spec::must_wait(holder, priority, now, waiter_lease, &waiters, free) {
            Some(waiter) => {
                // A row it has comes back with only its lease moved on (a process's).
                self.waiters.insert(holder_key(holder), waiter);
                None
            }
            None => Some(self.grant(pool, holder, lease_until, now)),
        }
    }
}

/// Everything the store keeps: the stored capacities and the pools, behind one lock so
/// capacity is read in the same atomic step as the count.
#[derive(Debug, Default)]
struct State {
    capacities: Capacities,
    pools: BTreeMap<PoolKey, PoolState>,
}

/// A [`PoolStore`] that keeps everything in memory behind one mutex, so each call is
/// atomic. Capacities (the defaults from the specs and the overrides set live) are kept in
/// memory too. Its [`SchemaStore`] always reports the current version; `migrate` does
/// nothing.
///
/// With [`with_wake`](Self::with_wake) it raises a [`WakeCounter`] when a place is released
/// or reaped, when an expired process waiter is reaped and when a pool's size is set or
/// reset, as the SQLite store raises `runkon_wake`.
#[derive(Debug)]
pub struct InMemoryPoolStore {
    state: Arc<Mutex<State>>,
    wake: Option<Arc<WakeCounter>>,
}

impl InMemoryPoolStore {
    /// An empty store that records `specs` as its pools' default capacities.
    ///
    /// Errors: [`PoolError::InvalidSpec`] for a duplicate key, an empty key or a `*` that
    /// isn't last.
    pub fn new(specs: Vec<PoolSpec>) -> Result<Self, PoolError> {
        Ok(Self {
            state: Arc::new(Mutex::new(State {
                capacities: Capacities::new(specs)?,
                pools: BTreeMap::new(),
            })),
            wake: None,
        })
    }

    /// The store, raising `counter` on each event that can let something start: a place
    /// released or reaped, a pool's size set, an override reset. Give the same counter to
    /// the other in-memory stores and to the runner's `watch`.
    pub fn with_wake(mut self, counter: Arc<WakeCounter>) -> Self {
        self.wake = Some(counter);
        self
    }

    /// Another store on this store's data, as a second process opening the same
    /// database: it shares the places, waiters and capacities, and records `specs` as
    /// defaults (the last open wins), never touching an override. It raises the same wake
    /// counter as this store, if any.
    ///
    /// Errors: [`PoolError::InvalidSpec`] for bad specs, changing nothing.
    pub fn reopen(&self, specs: Vec<PoolSpec>) -> Result<Self, PoolError> {
        // Validate first, so bad specs change nothing.
        Capacities::new(specs.clone())?;
        self.lock()?.capacities.record_defaults(&specs);
        Ok(Self {
            state: Arc::clone(&self.state),
            wake: self.wake.clone(),
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>, PoolError> {
        self.state
            .lock()
            .map_err(|_| PoolError::backend("InMemoryPoolStore: mutex poisoned"))
    }
}

/// What `status` returns, read from `state` under the caller's lock.
fn statuses_of(state: &State, now: DateTime<Utc>) -> Result<Vec<PoolStatus>, PoolError> {
    let pools = &state.pools;
    let stored = pools
        .iter()
        .filter(|(_, s)| !s.is_empty())
        .map(|(key, _)| key.clone());
    state.capacities.statuses(now, stored, |key| {
        Ok(pools.get(key).map_or_else(Default::default, |state| {
            (
                state.places.values().cloned().collect(),
                state.waiters_in_order(),
            )
        }))
    })
}

/// The current place matching `place`'s pool, holder, token and generation.
fn current_place<'a>(
    pools: &'a mut BTreeMap<PoolKey, PoolState>,
    place: &Place,
) -> Option<&'a mut Place> {
    pools
        .get_mut(&place.pool)?
        .places
        .get_mut(&holder_key(&place.holder))
        .filter(|p| p.token == place.token && p.generation == place.generation)
}

impl PoolStore for InMemoryPoolStore {
    fn acquire(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Option<Place>, PoolError> {
        let lease_until = spec::lease_until(now, lease)?;
        let now = spec::truncate(now);

        let mut guard = self.lock()?;
        let State { capacities, pools } = &mut *guard;
        let capacity = capacities.capacity_for(pool, now)?;
        let state = pools.entry(pool.clone()).or_default();
        if let Some(place) = state.places.get(&holder_key(holder)) {
            return Ok(Some(capacities.mark(place.clone(), now)));
        }
        let place = state.grant_or_join(pool, holder, priority, &capacity, lease_until, now);
        Ok(place.map(|p| capacities.mark(p, now)))
    }

    fn reacquire(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Option<Place>, PoolError> {
        let lease_until = spec::lease_until(now, lease)?;
        let now = spec::truncate(now);

        let mut guard = self.lock()?;
        let State { capacities, pools } = &mut *guard;
        let capacity = capacities.capacity_for(pool, now)?;
        let state = pools.entry(pool.clone()).or_default();
        let key = holder_key(holder);
        let keeps = spec::keeps_place(state.taken(), &capacity);
        if let Some(place) = state.places.get_mut(&key) {
            if keeps {
                place.holder = holder.clone();
                return Ok(Some(capacities.mark(place.clone(), now)));
            }
            // The other places still fill the pool, so the holder joins the line below.
            state.places.remove(&key);
        }
        let place = state.grant_or_join(pool, holder, priority, &capacity, lease_until, now);
        Ok(place.map(|p| capacities.mark(p, now)))
    }

    fn reinstate(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Place, PoolError> {
        let lease_until = spec::lease_until(now, lease)?;
        let now = spec::truncate(now);
        let mut guard = self.lock()?;
        let State { capacities, pools } = &mut *guard;
        // Only whether the pool is known: its size doesn't matter here.
        capacities.capacity_for(pool, now)?;
        let state = pools.entry(pool.clone()).or_default();
        let key = holder_key(holder);
        if let Some(place) = state.places.get_mut(&key) {
            place.lease_until = lease_until;
            let place = place.clone();
            state.waiters.remove(&key);
            return Ok(capacities.mark(place, now));
        }
        Ok(capacities.mark(state.grant(pool, holder, lease_until, now), now))
    }

    fn renew(
        &self,
        place: &Place,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Place>, PoolError> {
        let lease_until = spec::lease_until(now, lease)?;
        let mut guard = self.lock()?;
        let State { capacities, pools } = &mut *guard;
        Ok(match current_place(pools, place) {
            Some(current) => {
                current.lease_until = lease_until;
                Fenced::Applied(capacities.mark(current.clone(), now))
            }
            None => Fenced::Stale,
        })
    }

    fn release(&self, place: &Place) -> Result<Fenced<()>, PoolError> {
        let mut guard = self.lock()?;
        let pools = &mut guard.pools;
        if current_place(pools, place).is_none() {
            return Ok(Fenced::Stale);
        }
        if let Some(state) = pools.get_mut(&place.pool) {
            state.places.remove(&holder_key(&place.holder));
            if state.is_empty() {
                pools.remove(&place.pool);
            }
        }
        wake::raise(self.wake.as_ref());
        Ok(Fenced::Applied(()))
    }

    fn join(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        lease: Option<Duration>,
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        let waiter_lease = spec::join_lease(holder, lease, now)?;
        let now = spec::truncate(now);
        let mut guard = self.lock()?;
        let State { capacities, pools } = &mut *guard;
        capacities.capacity_for(pool, now)?;
        let state = pools.entry(pool.clone()).or_default();
        let key = holder_key(holder);
        if let Some(waiter) = state.waiters.get_mut(&key) {
            waiter.lease_until = waiter_lease;
            return Ok(false);
        }
        if state.places.contains_key(&key) {
            return Ok(false);
        }
        state.waiters.insert(
            key,
            Waiter {
                holder: holder.clone(),
                priority,
                waiting_since: now,
                lease_until: waiter_lease,
            },
        );
        Ok(true)
    }

    fn renew_wait(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        let until = spec::renew_wait_lease(holder, lease, now)?;
        let mut guard = self.lock()?;
        let State { capacities, pools } = &mut *guard;
        capacities.capacity_for(pool, now)?;
        let Some(waiter) = pools
            .get_mut(pool)
            .and_then(|state| state.waiters.get_mut(&holder_key(holder)))
        else {
            return Ok(false);
        };
        waiter.lease_until = Some(until);
        Ok(true)
    }

    fn transfer(
        &self,
        place: &Place,
        to: &Holder,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Place>, PoolError> {
        let lease_until = spec::lease_until(now, lease)?;
        let mut guard = self.lock()?;
        let State { capacities, pools } = &mut *guard;
        if current_place(pools, place).is_none() {
            return Ok(Fenced::Stale);
        }
        let Some(state) = pools.get_mut(&place.pool) else {
            return Ok(Fenced::Stale);
        };
        let to_key = holder_key(to);
        if to.same_as(&place.holder) || state.places.contains_key(&to_key) {
            return Err(PoolError::InvalidTransfer {
                pool: place.pool.clone(),
                reason: format!("{} {:?} already holds a place in it", to.kind(), to.id()),
            });
        }
        let generation = state.next_generation();
        state.places.remove(&holder_key(&place.holder));
        state.waiters.remove(&to_key);
        let moved = Place {
            pool: place.pool.clone(),
            holder: to.clone(),
            token: ulid::Ulid::new().to_string(),
            generation,
            lease_until,
            granted_at: spec::truncate(now),
            external: false,
        };
        state.places.insert(to_key, moved.clone());
        Ok(Fenced::Applied(capacities.mark(moved, now)))
    }

    fn cancel_wait(&self, pool: &PoolKey, holder: &Holder) -> Result<bool, PoolError> {
        let mut guard = self.lock()?;
        let pools = &mut guard.pools;
        let Some(state) = pools.get_mut(pool) else {
            return Ok(false);
        };
        let removed = state.waiters.remove(&holder_key(holder)).is_some();
        if state.is_empty() {
            pools.remove(pool);
        }
        Ok(removed)
    }

    fn set_priority(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        let mut guard = self.lock()?;
        let State { capacities, pools } = &mut *guard;
        capacities.capacity_for(pool, now)?;
        let Some(waiter) = pools
            .get_mut(pool)
            .and_then(|state| state.waiters.get_mut(&holder_key(holder)))
        else {
            return Ok(false);
        };
        waiter.priority = priority;
        Ok(true)
    }

    fn grantable(&self, pool: &PoolKey, now: DateTime<Utc>) -> Result<Vec<Holder>, PoolError> {
        let guard = self.lock()?;
        let capacity = guard.capacities.capacity_for(pool, now)?;
        let Some(state) = guard.pools.get(pool) else {
            return Ok(Vec::new());
        };
        let waiters = state.waiters_in_order().into_iter().map(|w| w.holder);
        // A pool with no limit never fills, so every waiter is grantable.
        Ok(match state.free(&capacity) {
            Some(free) => waiters
                .take(usize::try_from(free).unwrap_or(usize::MAX))
                .collect(),
            None => waiters.collect(),
        })
    }

    fn reap_expired(&self, now: DateTime<Utc>) -> Result<Vec<Place>, PoolError> {
        let now = spec::truncate(now);
        let mut guard = self.lock()?;
        let State { capacities, pools } = &mut *guard;
        let mut reaped = Vec::new();
        let mut waiters_reaped = false;
        for state in pools.values_mut() {
            let before = state.waiters.len();
            state.waiters.retain(|_, w| !spec::waiter_expired(w, now));
            waiters_reaped |= state.waiters.len() != before;
            let expired: Vec<HolderKey> = state
                .places
                .iter()
                .filter(|(_, p)| p.lease_until < now)
                .map(|(k, _)| k.clone())
                .collect();
            let mut in_pool: Vec<Place> = expired
                .iter()
                .filter_map(|k| state.places.remove(k))
                .collect();
            in_pool.sort_by(|a, b| a.token.cmp(&b.token));
            reaped.extend(in_pool.into_iter().map(|p| capacities.mark(p, now)));
        }
        pools.retain(|_, state| !state.is_empty());
        if !reaped.is_empty() || waiters_reaped {
            wake::raise(self.wake.as_ref());
        }
        Ok(reaped)
    }

    fn status(&self, now: DateTime<Utc>) -> Result<Vec<PoolStatus>, PoolError> {
        let guard = self.lock()?;
        statuses_of(&guard, now)
    }

    fn sizes(&self, now: DateTime<Utc>) -> Result<Vec<PoolSize>, PoolError> {
        Ok(self.lock()?.capacities.sizes(now))
    }

    /// Both under one lock, so they see the same state.
    fn status_and_sizes(
        &self,
        now: DateTime<Utc>,
    ) -> Result<(Vec<PoolStatus>, Vec<PoolSize>), PoolError> {
        let guard = self.lock()?;
        Ok((statuses_of(&guard, now)?, guard.capacities.sizes(now)))
    }

    fn set_capacity(
        &self,
        key: &PoolKey,
        capacity: u32,
        until: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<(), PoolError> {
        let mut guard = self.lock()?;
        guard.capacities.set_override(key, capacity, until, now)?;
        wake::raise(self.wake.as_ref());
        Ok(())
    }

    fn reset_capacity(&self, key: &PoolKey, now: DateTime<Utc>) -> Result<bool, PoolError> {
        let mut guard = self.lock()?;
        let had = guard.capacities.clear_override(key, now)?;
        if had {
            wake::raise(self.wake.as_ref());
        }
        Ok(had)
    }
}

impl SchemaStore for InMemoryPoolStore {
    fn schema_version(&self) -> Result<SchemaVersions, PoolError> {
        Ok(SchemaVersions {
            expected: POOL_SCHEMA_VERSION,
            stored: Some(POOL_SCHEMA_VERSION),
        })
    }

    fn migrate(&self) -> Result<(), PoolError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_poisoned_mutex_is_a_backend_error() {
        let store =
            std::sync::Arc::new(InMemoryPoolStore::new(vec![PoolSpec::new("a", 1)]).unwrap());
        let poisoner = std::sync::Arc::clone(&store);
        let _ = std::thread::spawn(move || {
            let _guard = poisoner.state.lock().unwrap();
            panic!("poison the mutex");
        })
        .join();
        assert!(matches!(
            store.status(Utc::now()),
            Err(PoolError::Backend { .. })
        ));
    }

    use crate::wake::WakeSignal;

    fn waking() -> (InMemoryPoolStore, Arc<WakeCounter>) {
        let counter = Arc::new(WakeCounter::new());
        let store = InMemoryPoolStore::new(vec![PoolSpec::new("a", 1)])
            .unwrap()
            .with_wake(counter.clone());
        (store, counter)
    }

    fn count(counter: &WakeCounter) -> u64 {
        counter.wake_count().unwrap()
    }

    #[test]
    fn release_reap_and_sizes_raise_the_wake_counter() {
        let (store, counter) = waking();
        let a = PoolKey::new("a");
        let now = Utc::now();
        let lease = Duration::minutes(1);
        let place = store
            .acquire(&a, &Holder::run("r1", "s"), 0, lease, now)
            .unwrap()
            .unwrap();
        assert!(store.renew(&place, lease, now).unwrap().is_applied());
        store.status(now).unwrap();
        assert_eq!(count(&counter), 0, "acquire, renew and status don't raise");

        assert!(store.release(&place).unwrap().is_applied());
        assert_eq!(count(&counter), 1);
        assert!(store.release(&place).unwrap().is_stale());
        assert_eq!(count(&counter), 1, "a stale release doesn't raise");

        assert!(store.reap_expired(now).unwrap().is_empty());
        assert_eq!(count(&counter), 1, "an empty reap doesn't raise");
        store
            .acquire(&a, &Holder::run("r2", "s"), 0, lease, now)
            .unwrap()
            .unwrap();
        assert_eq!(
            store.reap_expired(now + Duration::hours(1)).unwrap().len(),
            1
        );
        assert_eq!(count(&counter), 2);

        store.set_capacity(&a, 3, None, now).unwrap();
        assert_eq!(count(&counter), 3);
        assert!(store.reset_capacity(&a, now).unwrap());
        assert_eq!(count(&counter), 4);
        assert!(!store.reset_capacity(&a, now).unwrap());
        assert_eq!(count(&counter), 4, "a reset with no override doesn't raise");
    }

    #[test]
    fn reaping_an_expired_process_waiter_raises_the_wake_counter() {
        let (store, counter) = waking();
        let a = PoolKey::new("a");
        let now = Utc::now();
        let lease = Duration::minutes(1);
        let process = Holder::process("p", "ui tests");
        assert!(store.join(&a, &process, 0, Some(lease), now).unwrap());
        assert!(store.reap_expired(now).unwrap().is_empty());
        assert_eq!(count(&counter), 0, "a live waiter isn't reaped");
        assert!(store
            .reap_expired(now + Duration::hours(1))
            .unwrap()
            .is_empty());
        assert_eq!(count(&counter), 1);
        assert!(store
            .status(now)
            .unwrap()
            .iter()
            .all(|s| s.waiters.is_empty()));
    }

    #[test]
    fn a_reopened_store_raises_the_same_counter() {
        let (store, counter) = waking();
        let other = store.reopen(vec![PoolSpec::new("a", 1)]).unwrap();
        other
            .set_capacity(&PoolKey::new("a"), 2, None, Utc::now())
            .unwrap();
        assert_eq!(count(&counter), 1);
    }

    #[test]
    fn invalid_specs_are_refused() {
        let specs = vec![PoolSpec::new("a", 1), PoolSpec::new("a", 2)];
        assert!(matches!(
            InMemoryPoolStore::new(specs),
            Err(PoolError::InvalidSpec(_))
        ));
    }
}
