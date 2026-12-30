//! Rules both backends share: capacity resolution, lease and time limit validation, time
//! truncation, grant order, and who gets or keeps a place.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Datelike, Duration, DurationRound, Utc};

use crate::error::PoolError;
use crate::types::{
    resolve_sizing, Holder, LiveCapacity, Place, PoolCapacity, PoolKey, PoolSize, PoolSpec,
    PoolStatus, SpecCapacity, Waiter,
};

/// A live override of a capacity, from `set_capacity`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Override {
    pub(crate) places: u32,
    /// When it stops counting (truncated), or `None` for no time limit.
    pub(crate) until: Option<DateTime<Utc>>,
}

/// One key's or pattern's stored size.
///
/// A limited entry has a default (from the specs of the latest open that listed it) and an
/// optional override (from `set_capacity`); a stored one always has at least one of the
/// two. An entry the latest open recorded as unlimited or external has no size and no
/// override. An override past its time limit stays stored and is ignored: expiry is worked
/// out from the caller's `now` and never written, so a read needs no write and both
/// backends agree whatever order the callers' times come in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Entry {
    /// The pools it sizes have so many places.
    Limited {
        default: Option<u32>,
        override_: Option<Override>,
    },
    /// The pools it sizes have no limit.
    Unlimited,
    /// The pools it sizes have no limit, and holding one is a wait for an outside source.
    External,
}

impl Default for Entry {
    fn default() -> Self {
        Self::Limited {
            default: None,
            override_: None,
        }
    }
}

impl Entry {
    /// The entry a stored row holds: its default, its override, and its `unlimited` and
    /// `external` columns (both false on a database not yet migrated to version 5).
    /// `external` wins, then `unlimited`; an unlimited or external row's default and
    /// override mean nothing. `None` for a row with neither a default nor an override,
    /// which sizes nothing. This and [`spec_columns`] are the one place a stored row is
    /// read and written, so the stored form needs no migration.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn from_row(
        default: Option<u32>,
        override_: Option<Override>,
        unlimited: bool,
        external: bool,
    ) -> Option<Self> {
        if default.is_none() && override_.is_none() {
            return None;
        }
        Some(if external {
            Self::External
        } else if unlimited {
            Self::Unlimited
        } else {
            Self::Limited { default, override_ }
        })
    }

    /// The entry a spec records, keeping the override of a limited entry that stays
    /// limited.
    fn recorded(self, size: SpecCapacity) -> Self {
        match (size, self) {
            (SpecCapacity::Limited { places }, Self::Limited { override_, .. }) => Self::Limited {
                default: Some(places),
                override_,
            },
            (SpecCapacity::Limited { places }, _) => Self::Limited {
                default: Some(places),
                override_: None,
            },
            (SpecCapacity::Unlimited, _) => Self::Unlimited,
            (SpecCapacity::External, _) => Self::External,
        }
    }

    /// Whether the pools it sizes have no limit.
    fn is_unlimited(&self) -> bool {
        matches!(self, Self::Unlimited | Self::External)
    }

    /// The override, when the entry is limited and the override counts at `now`: it has no
    /// time limit, or `now` (truncated) is before it.
    fn live_override(&self, now: DateTime<Utc>) -> Option<Override> {
        match self {
            Self::Limited { override_, .. } => {
                override_.filter(|o| o.until.is_none_or(|until| truncate(now) < until))
            }
            Self::Unlimited | Self::External => None,
        }
    }

    /// The size in force at `now`: unlimited or external, else limited with the live
    /// override's places if there is one, else the default's. `None` for a limited entry
    /// with neither, which sizes nothing at `now`.
    fn in_force(&self, now: DateTime<Utc>) -> Option<PoolCapacity> {
        match self {
            Self::Unlimited => Some(PoolCapacity::Unlimited),
            Self::External => Some(PoolCapacity::External),
            Self::Limited { default, .. } => {
                let live = self.live_override(now);
                let places = live.map(|o| o.places).or(*default)?;
                Some(PoolCapacity::Limited {
                    places,
                    default: *default,
                    live: live.map(|o| LiveCapacity {
                        places: o.places,
                        until: o.until,
                    }),
                })
            }
        }
    }
}

/// What a row records for `size`: its `default_capacity`, `unlimited` and `external`
/// columns. An unlimited or external spec has no places, so its default is 0, which means
/// nothing there.
#[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
pub(crate) fn spec_columns(size: &SpecCapacity) -> (i64, bool, bool) {
    (
        i64::from(size.places().unwrap_or(0)),
        size.is_unlimited(),
        size.is_external(),
    )
}

/// The capacities a store resolves pools with: an [`Entry`] per exact key and per
/// pattern.
#[derive(Debug, Clone, Default)]
pub(crate) struct Capacities {
    exact: BTreeMap<String, Entry>,
    /// Pattern keys, longest first.
    patterns: Vec<(PoolKey, Entry)>,
}

impl Capacities {
    /// Validate `specs` and hold them as defaults: a duplicate key, an empty key, or a
    /// `*` anywhere but at the end is [`PoolError::InvalidSpec`].
    pub(crate) fn new(specs: Vec<PoolSpec>) -> Result<Self, PoolError> {
        let mut seen = BTreeSet::new();
        for spec in &specs {
            spec.key.validate()?;
            if !seen.insert(spec.key.as_str()) {
                return Err(PoolError::InvalidSpec(format!(
                    "{}: duplicate key",
                    spec.key
                )));
            }
        }
        let mut capacities = Self::default();
        capacities.record_defaults(&specs);
        Ok(capacities)
    }

    /// Capacities from stored rows, each read with [`Entry::from_row`]. The key is unique
    /// in the store, so no duplicate check is needed.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn from_rows(rows: impl IntoIterator<Item = (String, Entry)>) -> Self {
        let mut capacities = Self::default();
        for (key, entry) in rows {
            *capacities.entry_mut(&key) = entry;
        }
        capacities
    }

    /// The entry for `key` (a concrete key or a pattern), created empty if missing.
    fn entry_mut(&mut self, key: &str) -> &mut Entry {
        let pattern = PoolKey::new(key);
        if !pattern.is_pattern() {
            return self.exact.entry(key.to_string()).or_default();
        }
        let at = match self.patterns.iter().position(|(p, _)| *p == pattern) {
            Some(at) => at,
            None => {
                // Keep the patterns longest first, then in key order.
                let at = self
                    .patterns
                    .iter()
                    .position(|(p, _)| {
                        p.as_str().len() < key.len()
                            || (p.as_str().len() == key.len() && p.as_str() > key)
                    })
                    .unwrap_or(self.patterns.len());
                self.patterns.insert(at, (pattern, Entry::default()));
                at
            }
        };
        &mut self.patterns[at].1
    }

    /// Record `specs` as defaults: an upsert of each spec's default and kind that keeps
    /// any override, and leaves entries the specs don't list as they are. The one exception:
    /// a key recorded as unlimited loses its override, which could neither count nor be
    /// reset there.
    pub(crate) fn record_defaults(&mut self, specs: &[PoolSpec]) {
        for spec in specs {
            let entry = self.entry_mut(spec.key.as_str());
            *entry = entry.recorded(spec.size);
        }
    }

    /// The entry stored under `key` itself, exact or pattern.
    fn own_entry(&self, key: &PoolKey) -> Option<&Entry> {
        if key.is_pattern() {
            self.patterns.iter().find(|(p, _)| p == key).map(|(_, e)| e)
        } else {
            self.exact.get(key.as_str())
        }
    }

    /// [`PoolError::Unlimited`] when `key`'s size can't be set or reset at `now`: its own
    /// entry is unlimited, or it is a concrete key that an unlimited entry sizes.
    fn refuse_unlimited(&self, key: &PoolKey, now: DateTime<Utc>) -> Result<(), PoolError> {
        let own = self.own_entry(key).is_some_and(Entry::is_unlimited);
        let sized =
            !key.is_pattern() && self.winner(key, now).is_some_and(|(_, e)| e.is_unlimited());
        if own || sized {
            return Err(PoolError::Unlimited(key.clone()));
        }
        Ok(())
    }

    /// Replace `key`'s override with `places` until `until`, creating its entry if it has
    /// none.
    ///
    /// Errors, checked in this order: [`PoolError::InvalidSpec`] for a bad key,
    /// [`PoolError::InvalidUntil`], and [`PoolError::Unlimited`] for a key whose own entry is
    /// unlimited or a concrete key an unlimited entry sizes. None changes anything.
    pub(crate) fn set_override(
        &mut self,
        key: &PoolKey,
        places: u32,
        until: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<(), PoolError> {
        key.validate()?;
        let until = override_until(until, now)?;
        self.refuse_unlimited(key, now)?;
        // `refuse_unlimited` passed, so the key's own entry, if it has one, is limited.
        if let Entry::Limited { override_, .. } = self.entry_mut(key.as_str()) {
            *override_ = Some(Override { places, until });
        }
        Ok(())
    }

    /// Clear `key`'s override, returning whether it had one that counted at `now`. One past
    /// its time limit is removed too. An entry left with no default is removed.
    ///
    /// Errors: [`PoolError::InvalidSpec`] for a bad key, and [`PoolError::Unlimited`] as
    /// for [`set_override`](Self::set_override). Neither changes anything.
    pub(crate) fn clear_override(
        &mut self,
        key: &PoolKey,
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        key.validate()?;
        self.refuse_unlimited(key, now)?;
        let text = key.as_str();
        let entry = if key.is_pattern() {
            self.patterns
                .iter_mut()
                .find(|(p, _)| p == key)
                .map(|(_, e)| e)
        } else {
            self.exact.get_mut(text)
        };
        let Some(entry) = entry else {
            return Ok(false);
        };
        let had = entry.live_override(now).is_some();
        let Entry::Limited { default, override_ } = entry else {
            // `refuse_unlimited` passed, so the entry is limited.
            return Ok(false);
        };
        *override_ = None;
        if default.is_none() {
            if key.is_pattern() {
                self.patterns.retain(|(p, _)| p != key);
            } else {
                self.exact.remove(text);
            }
        }
        Ok(had)
    }

    /// The entry that sizes a concrete key at `now`, with the key or pattern it is stored
    /// under: its exact entry, else the longest matching pattern's. An entry with nothing in
    /// force at `now` is passed over. A pattern key itself has none: places are taken in
    /// concrete pools only.
    fn winner<'a>(
        &'a self,
        pool: &'a PoolKey,
        now: DateTime<Utc>,
    ) -> Option<(&'a PoolKey, &'a Entry)> {
        // A pattern key is never in `exact`, so it gets no winner.
        let exact = self
            .exact
            .get(pool.as_str())
            .filter(|e| e.in_force(now).is_some())
            .map(|e| (pool, e));
        let patterns = self
            .patterns
            .iter()
            .filter(|(_, e)| e.in_force(now).is_some())
            .map(|(p, e)| (p, (p, e)));
        resolve_sizing(pool, exact, patterns)
    }

    /// The size in force for a concrete key at `now`: the winning entry's (exact beats
    /// pattern, the longest pattern wins), unlimited, external, or limited with its
    /// override's places, else its default's. [`PoolError::UnknownPool`] when no entry
    /// sizes the key, so never [`PoolCapacity::NotConfigured`].
    pub(crate) fn capacity_for(
        &self,
        pool: &PoolKey,
        now: DateTime<Utc>,
    ) -> Result<PoolCapacity, PoolError> {
        self.winner(pool, now)
            .and_then(|(_, entry)| entry.in_force(now))
            .ok_or_else(|| PoolError::UnknownPool(pool.clone()))
    }

    /// Whether the entry that sizes a concrete key at `now` is external. `false` for a pool
    /// nothing sizes, so it never errors.
    pub(crate) fn is_external(&self, pool: &PoolKey, now: DateTime<Utc>) -> bool {
        self.winner(pool, now)
            .is_some_and(|(_, e)| matches!(e, Entry::External))
    }

    /// `place` with its `external` flag set from the capacities in force at `now`.
    pub(crate) fn mark(&self, mut place: Place, now: DateTime<Utc>) -> Place {
        place.external = self.is_external(&place.pool, now);
        place
    }

    /// What `sizes` reports at `now`: every entry, exact or pattern, with a size in force,
    /// in key order, a limited one with its default and live override.
    pub(crate) fn sizes(&self, now: DateTime<Utc>) -> Vec<PoolSize> {
        let exact = self.exact.iter().map(|(k, e)| (PoolKey::new(k.clone()), e));
        let patterns = self.patterns.iter().map(|(p, e)| (p.clone(), e));
        let mut sizes: Vec<PoolSize> = exact
            .chain(patterns)
            .filter_map(|(key, entry)| {
                let size = entry.in_force(now)?;
                Some(PoolSize { key, size })
            })
            .collect();
        sizes.sort_by(|a, b| a.key.cmp(&b.key));
        sizes
    }

    /// What `status` reports at `now`: every exact-key entry with a size in force and
    /// every pool in `stored` (those with places or waiters), in key order, each with the
    /// size in force and the entry that sizes it. A stored pool that no entry matches is
    /// [`PoolCapacity::NotConfigured`]. Each place's `external` flag is set from the entry
    /// that sizes its pool.
    /// `load` returns a pool's places (ordered by holder) and waiters (in grant order).
    pub(crate) fn statuses(
        &self,
        now: DateTime<Utc>,
        stored: impl IntoIterator<Item = PoolKey>,
        mut load: impl FnMut(&PoolKey) -> Result<(Vec<Place>, Vec<Waiter>), PoolError>,
    ) -> Result<Vec<PoolStatus>, PoolError> {
        let mut keys: BTreeSet<PoolKey> = self
            .exact
            .iter()
            .filter(|(_, e)| e.in_force(now).is_some())
            .map(|(k, _)| PoolKey::new(k.clone()))
            .collect();
        keys.extend(stored);
        keys.into_iter()
            .map(|pool| {
                let (mut places, waiters) = load(&pool)?;
                let (sized_by, size) = match self.winner(&pool, now) {
                    Some((key, entry)) => (Some(key.clone()), entry.in_force(now)),
                    None => (None, None),
                };
                let size = size.unwrap_or(PoolCapacity::NotConfigured);
                for place in &mut places {
                    place.external = size.is_external();
                }
                Ok(PoolStatus {
                    size,
                    sized_by,
                    places,
                    waiters,
                    pool,
                })
            })
            .collect()
    }
}

/// `now` truncated to whole microseconds, so both backends keep identical times.
pub(crate) fn truncate(t: DateTime<Utc>) -> DateTime<Utc> {
    // Truncating to a microsecond only fails for times near the representable limits;
    // fall back to the time as given rather than fail.
    t.duration_trunc(Duration::microseconds(1)).unwrap_or(t)
}

/// The latest year a kept time may fall in, so every backend can store it as fixed-width
/// text (a four-digit year).
const MAX_YEAR: i32 = 9999;

/// `now + lease`, truncated, or [`PoolError::InvalidLease`] when the lease is zero,
/// negative, or runs past the year 9999.
pub(crate) fn lease_until(now: DateTime<Utc>, lease: Duration) -> Result<DateTime<Utc>, PoolError> {
    if lease <= Duration::zero() {
        return Err(PoolError::InvalidLease(format!(
            "a lease must be positive, got {lease}"
        )));
    }
    let until = now
        .checked_add_signed(lease)
        .ok_or_else(|| PoolError::InvalidLease(format!("now + {lease} overflows")))?;
    if until.year() > MAX_YEAR {
        return Err(PoolError::InvalidLease(format!(
            "now + {lease} runs past the year {MAX_YEAR}"
        )));
    }
    Ok(truncate(until))
}

/// The waiter lease a holder that `acquire` or `reacquire` puts in line gets: the call's
/// `now + lease` (`lease_until`, already checked) for a process, `None` for a run or a
/// queue item.
pub(crate) fn waiter_lease(holder: &Holder, lease_until: DateTime<Utc>) -> Option<DateTime<Utc>> {
    holder.is_process().then_some(lease_until)
}

/// The waiter lease `join` gives `holder`: `now + lease` for a process, which must give one,
/// and `None` for a run or a queue item, which must not. Otherwise, or for a lease that
/// [`lease_until`] refuses, [`PoolError::InvalidLease`].
pub(crate) fn join_lease(
    holder: &Holder,
    lease: Option<Duration>,
    now: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>, PoolError> {
    match (holder.is_process(), lease) {
        (true, Some(lease)) => lease_until(now, lease).map(Some),
        (false, None) => Ok(None),
        (true, None) => Err(PoolError::InvalidLease(format!(
            "process {} must give a waiter lease to join the line",
            holder.id()
        ))),
        (false, Some(_)) => Err(PoolError::InvalidLease(format!(
            "{} {} has no waiter lease; give None",
            holder.kind(),
            holder.id()
        ))),
    }
}

/// The waiter lease `renew_wait` sets: `now + lease` for a process, and
/// [`PoolError::InvalidLease`] for a run or a queue item, or for a lease [`lease_until`]
/// refuses.
pub(crate) fn renew_wait_lease(
    holder: &Holder,
    lease: Duration,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, PoolError> {
    if !holder.is_process() {
        return Err(PoolError::InvalidLease(format!(
            "{} {} has no waiter lease to renew",
            holder.kind(),
            holder.id()
        )));
    }
    lease_until(now, lease)
}

/// Whether a waiter's lease ran out before `now`. A waiter with no lease never expires.
pub(crate) fn waiter_expired(waiter: &Waiter, now: DateTime<Utc>) -> bool {
    waiter.lease_until.is_some_and(|until| until < now)
}

/// The time limit of an override set at `now`, truncated, or [`PoolError::InvalidUntil`]
/// when it isn't after `now` (truncated too) or is past the year 9999.
pub(crate) fn override_until(
    until: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>, PoolError> {
    let Some(until) = until.map(truncate) else {
        return Ok(None);
    };
    if until <= truncate(now) {
        return Err(PoolError::InvalidUntil(format!(
            "{until} is not after now ({now})"
        )));
    }
    if until.year() > MAX_YEAR {
        return Err(PoolError::InvalidUntil(format!(
            "{until} is past the year {MAX_YEAR}"
        )));
    }
    Ok(Some(until))
}

/// Grant order: lower priority first, then earlier `waiting_since`, then holder id, then
/// holder kind, so the order is total.
pub(crate) fn grant_order(a: &Waiter, b: &Waiter) -> Ordering {
    a.priority
        .cmp(&b.priority)
        .then_with(|| a.waiting_since.cmp(&b.waiting_since))
        .then_with(|| a.holder.id().cmp(b.holder.id()))
        .then_with(|| a.holder.kind().cmp(b.holder.kind()))
}

/// The places of a pool of size `capacity` with `taken` places that are free, or `None`
/// when the pool has no limit.
pub(crate) fn free(capacity: &PoolCapacity, taken: u32) -> Option<u32> {
    capacity.limit().map(|limit| limit.saturating_sub(taken))
}

/// The holders among `waiters` (in grant order) that a pool with `free` places can grant
/// now: all of them when the pool has no limit (`free` is `None`), else the first `free`.
pub(crate) fn grantable(waiters: impl Iterator<Item = Holder>, free: Option<u32>) -> Vec<Holder> {
    match free {
        Some(free) => waiters
            .take(usize::try_from(free).unwrap_or(usize::MAX))
            .collect(),
        None => waiters.collect(),
    }
}

/// Whether `candidate` may take a place now: the pool has no limit (`free` is `None`), or
/// its rank among `waiters` (its own row, if any, excluded and replaced by `candidate`) is
/// below `free`.
pub(crate) fn may_take(candidate: &Waiter, waiters: &[Waiter], free: Option<u32>) -> bool {
    let Some(free) = free else {
        return true;
    };
    if free == 0 {
        return false;
    }
    let ahead = waiters
        .iter()
        .filter(|w| !w.holder.same_as(&candidate.holder))
        .filter(|w| grant_order(w, candidate) == Ordering::Less)
        .count();
    (ahead as u64) < u64::from(free)
}

/// For a `holder` with no place: `None` when it may take one of the `free` places now (or
/// the pool has no limit, `free` being `None`),
/// else the waiter row it stands in line with, which is the row it has among `waiters`, or
/// a new one with `priority`, waiting since `now`. Either way the row's lease is
/// `lease_until` (from [`waiter_lease`]): a waiting process's lease moves on, and its
/// `priority` and `waiting_since` stay.
pub(crate) fn must_wait(
    holder: &Holder,
    priority: i64,
    now: DateTime<Utc>,
    lease_until: Option<DateTime<Utc>>,
    waiters: &[Waiter],
    free: Option<u32>,
) -> Option<Waiter> {
    let mut candidate = waiters
        .iter()
        .find(|w| w.holder.same_as(holder))
        .cloned()
        .unwrap_or_else(|| Waiter {
            holder: holder.clone(),
            priority,
            waiting_since: now,
            lease_until: None,
        });
    candidate.lease_until = lease_until;
    (!may_take(&candidate, waiters, free)).then_some(candidate)
}

/// Whether a holder that asks again with `reacquire` keeps its place: the pool, with
/// `taken` places of which one is the holder's, isn't over its `capacity` (always so for
/// a pool with no limit). One that doesn't gives the place back and asks as a holder with
/// none.
pub(crate) fn keeps_place(taken: u32, capacity: &PoolCapacity) -> bool {
    capacity.limit().is_none_or(|limit| taken <= limit)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn t0() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2031, 1, 1, 0, 0, 0).unwrap()
    }

    fn caps(specs: &[(&str, u32)]) -> Result<Capacities, PoolError> {
        Capacities::new(specs.iter().map(|(k, c)| PoolSpec::new(*k, *c)).collect())
    }

    /// The places in force of a limited pool, or `None` when nothing sizes it.
    fn cap(c: &Capacities, key: &str) -> Option<u32> {
        size(c, key).map(|s| s.limit().expect("a limited pool"))
    }

    /// The size in force of a pool, or `None` when nothing sizes it.
    fn size(c: &Capacities, key: &str) -> Option<PoolCapacity> {
        c.capacity_for(&PoolKey::new(key), t0()).ok()
    }

    fn limited(places: u32) -> PoolCapacity {
        PoolCapacity::Limited {
            places,
            default: Some(places),
            live: None,
        }
    }

    #[test]
    fn exact_beats_pattern() {
        let c = caps(&[("merge:*", 1), ("merge:main", 3)]).unwrap();
        assert_eq!(cap(&c, "merge:main"), Some(3));
        assert_eq!(cap(&c, "merge:other"), Some(1));
    }

    #[test]
    fn longest_pattern_wins() {
        let c = caps(&[("merge:*", 1), ("merge:repo/*", 2)]).unwrap();
        assert_eq!(cap(&c, "merge:repo/main"), Some(2));
        assert_eq!(cap(&c, "merge:elsewhere"), Some(1));
    }

    #[test]
    fn unknown_key() {
        let c = caps(&[("agent", 2), ("merge:*", 1)]).unwrap();
        assert!(matches!(
            c.capacity_for(&PoolKey::new("simulator"), t0()),
            Err(PoolError::UnknownPool(_))
        ));
        assert_eq!(cap(&c, "merge:*"), None, "a pattern is not a concrete pool");
    }

    #[test]
    fn clear_override_keeps_defaults_and_forgets_override_only_entries() {
        let mut c = caps(&[("agent", 2), ("merge:*", 1)]).unwrap();
        for key in ["agent", "merge:*", "simulator", "check:*"] {
            let key = PoolKey::new(key);
            c.set_override(&key, 5, None, t0()).unwrap();
            assert!(c.clear_override(&key, t0()).unwrap(), "{key}");
            assert!(
                !c.clear_override(&key, t0()).unwrap(),
                "{key} is already clear"
            );
        }
        assert_eq!(cap(&c, "agent"), Some(2));
        assert_eq!(cap(&c, "merge:main"), Some(1));
        assert_eq!(cap(&c, "simulator"), None);
        assert_eq!(cap(&c, "check:a"), None);
        assert_eq!(c.exact.len(), 1);
        assert_eq!(c.patterns.len(), 1);
    }

    #[test]
    fn duplicate_and_bad_specs() {
        assert!(matches!(
            caps(&[("agent", 1), ("agent", 2)]),
            Err(PoolError::InvalidSpec(_))
        ));
        assert!(matches!(
            caps(&[("merge:*", 1), ("merge:*", 2)]),
            Err(PoolError::InvalidSpec(_))
        ));
        assert!(matches!(
            caps(&[("me*rge", 1)]),
            Err(PoolError::InvalidSpec(_))
        ));
        assert!(matches!(caps(&[("", 1)]), Err(PoolError::InvalidSpec(_))));
    }

    #[test]
    fn statuses_lists_exact_and_stored_pools_once_each() {
        let c = caps(&[("agent", 2), ("check", 1), ("merge:*", 3)]).unwrap();
        let stored = ["merge:a", "agent", "gone"].map(PoolKey::new);
        let listed: Vec<(String, Option<u32>)> = c
            .statuses(t0(), stored, |_| Ok((Vec::new(), Vec::new())))
            .unwrap()
            .into_iter()
            .map(|s| (s.pool.to_string(), s.size.limit()))
            .collect();
        let expected = [("agent", 2), ("check", 1), ("gone", 0), ("merge:a", 3)];
        assert_eq!(listed, expected.map(|(k, n)| (k.to_string(), Some(n))));
    }

    #[test]
    fn override_beats_default_then_exact_beats_pattern() {
        let mut c = caps(&[("merge:*", 1), ("merge:main", 3)]).unwrap();
        c.set_override(&PoolKey::new("merge:*"), 0, None, t0())
            .unwrap();
        assert_eq!(
            cap(&c, "merge:other"),
            Some(0),
            "the pattern's override applies"
        );
        assert_eq!(
            cap(&c, "merge:main"),
            Some(3),
            "the exact default still wins"
        );
        c.set_override(&PoolKey::new("merge:main"), 5, None, t0())
            .unwrap();
        assert_eq!(cap(&c, "merge:main"), Some(5));
    }

    #[test]
    fn record_defaults_keeps_overrides() {
        let mut c = caps(&[("agent", 1)]).unwrap();
        c.set_override(&PoolKey::new("agent"), 4, None, t0())
            .unwrap();
        c.record_defaults(&[PoolSpec::new("agent", 2), PoolSpec::new("check", 1)]);
        assert_eq!(cap(&c, "agent"), Some(4));
        assert!(c.clear_override(&PoolKey::new("agent"), t0()).unwrap());
        assert_eq!(
            cap(&c, "agent"),
            Some(2),
            "the last recorded default applies"
        );
        assert_eq!(cap(&c, "check"), Some(1));
    }

    #[test]
    fn clear_override_drops_an_entry_with_no_default() {
        let mut c = caps(&[("agent", 1)]).unwrap();
        c.set_override(&PoolKey::new("lane:*"), 2, None, t0())
            .unwrap();
        c.set_override(&PoolKey::new("simulator"), 2, None, t0())
            .unwrap();
        assert_eq!(cap(&c, "lane:a"), Some(2));
        assert_eq!(cap(&c, "simulator"), Some(2));
        assert!(c.clear_override(&PoolKey::new("lane:*"), t0()).unwrap());
        assert!(c.clear_override(&PoolKey::new("simulator"), t0()).unwrap());
        assert!(!c.clear_override(&PoolKey::new("simulator"), t0()).unwrap());
        assert_eq!(cap(&c, "lane:a"), None);
        assert_eq!(cap(&c, "simulator"), None);
        assert!(!c.clear_override(&PoolKey::new("agent"), t0()).unwrap());
        assert_eq!(cap(&c, "agent"), Some(1), "an entry with a default stays");
    }

    #[test]
    fn bad_keys_for_overrides_are_invalid_specs() {
        let mut c = caps(&[]).unwrap();
        for bad in ["", "me*rge"] {
            assert!(matches!(
                c.set_override(&PoolKey::new(bad), 1, None, t0()),
                Err(PoolError::InvalidSpec(_))
            ));
            assert!(matches!(
                c.clear_override(&PoolKey::new(bad), t0()),
                Err(PoolError::InvalidSpec(_))
            ));
        }
    }

    #[test]
    fn from_rows_resolves_like_new() {
        let row = |key: &str, default, override_: Option<u32>, unlimited, external| {
            let override_ = override_.map(|places| Override {
                places,
                until: None,
            });
            Entry::from_row(default, override_, unlimited, external).map(|e| (key.to_string(), e))
        };
        let c = Capacities::from_rows(
            [
                row("merge:*", Some(1), None, false, false),
                row("merge:repo/*", None, Some(2), false, false),
                row("agent", Some(3), Some(0), false, false),
                row("empty", None, None, false, false),
                row("net", Some(0), None, true, false),
                row("ci", Some(0), None, true, true),
                row("only-external", Some(3), None, false, true),
            ]
            .into_iter()
            .flatten(),
        );
        assert_eq!(cap(&c, "merge:repo/main"), Some(2));
        assert_eq!(cap(&c, "merge:elsewhere"), Some(1));
        assert_eq!(cap(&c, "agent"), Some(0));
        assert_eq!(cap(&c, "empty"), None);
        assert_eq!(size(&c, "net"), Some(PoolCapacity::Unlimited));
        assert_eq!(size(&c, "ci"), Some(PoolCapacity::External));
        assert_eq!(
            size(&c, "only-external"),
            Some(PoolCapacity::External),
            "external alone is unlimited too"
        );
    }

    #[test]
    fn spec_columns_record_what_from_row_reads() {
        for spec in [
            SpecCapacity::Limited { places: 3 },
            SpecCapacity::Unlimited,
            SpecCapacity::External,
        ] {
            let (default, unlimited, external) = spec_columns(&spec);
            let default = u32::try_from(default).unwrap();
            let entry = Entry::from_row(Some(default), None, unlimited, external).unwrap();
            assert_eq!(entry, Entry::default().recorded(spec), "{spec:?}");
        }
        assert_eq!(spec_columns(&SpecCapacity::Unlimited), (0, true, false));
        assert_eq!(spec_columns(&SpecCapacity::External), (0, true, true));
    }

    #[test]
    fn statuses_report_capacity_default_and_override() {
        let mut c = caps(&[("agent", 2), ("merge:*", 1)]).unwrap();
        c.set_override(&PoolKey::new("agent"), 5, None, t0())
            .unwrap();
        type Listed = Vec<(String, Option<u32>, Option<u32>, Option<u32>)>;
        let listed: Listed = c
            .statuses(t0(), ["merge:a", "gone"].map(PoolKey::new), |_| {
                Ok((Vec::new(), Vec::new()))
            })
            .unwrap()
            .into_iter()
            .map(|s| {
                (
                    s.pool.to_string(),
                    s.size.limit(),
                    s.size.default(),
                    s.size.live().map(|l| l.places),
                )
            })
            .collect();
        assert_eq!(
            listed,
            vec![
                ("agent".to_string(), Some(5), Some(2), Some(5)),
                ("gone".to_string(), Some(0), None, None),
                ("merge:a".to_string(), Some(1), Some(1), None),
            ]
        );
    }

    /// The capacity of `pool` at `now`, and what sizes it, as `status` reports them.
    fn sized(c: &Capacities, pool: &str, now: DateTime<Utc>) -> (u32, Option<String>) {
        let pool = PoolKey::new(pool);
        let statuses = c
            .statuses(now, [pool.clone()], |_| Ok((Vec::new(), Vec::new())))
            .unwrap();
        let status = statuses.into_iter().find(|s| s.pool == pool).unwrap();
        assert_eq!(
            c.capacity_for(&pool, now).ok(),
            status.sized_by.as_ref().map(|_| status.size.clone()),
            "status and acquire agree"
        );
        let capacity = status.size.limit().expect("a limited pool");
        (capacity, status.sized_by.map(|k| k.to_string()))
    }

    #[test]
    fn sized_by_names_the_key_or_pattern_in_force() {
        let mut c = caps(&[("agent", 2), ("check", 1), ("merge:*", 3), ("lane:*", 4)]).unwrap();
        c.set_override(&PoolKey::new("check"), 5, None, t0())
            .unwrap();
        c.set_override(&PoolKey::new("lane:*"), 6, None, t0())
            .unwrap();
        for (pool, capacity, sized_by) in [
            ("agent", 2, Some("agent")),
            ("check", 5, Some("check")),
            ("merge:a", 3, Some("merge:*")),
            ("lane:a", 6, Some("lane:*")),
            ("gone", 0, None),
        ] {
            let expected = (capacity, sized_by.map(str::to_string));
            assert_eq!(sized(&c, pool, t0()), expected, "{pool}");
        }
    }

    #[test]
    fn an_exact_default_beats_a_patterns_override_in_sized_by() {
        let mut c = caps(&[("merge:*", 1), ("merge:main", 3)]).unwrap();
        c.set_override(&PoolKey::new("merge:*"), 7, None, t0())
            .unwrap();
        assert_eq!(
            sized(&c, "merge:main", t0()),
            (3, Some("merge:main".into()))
        );
        assert_eq!(sized(&c, "merge:a", t0()), (7, Some("merge:*".into())));
    }

    #[test]
    fn an_override_counts_until_just_before_its_limit() {
        let mut c = caps(&[("agent", 1)]).unwrap();
        let agent = PoolKey::new("agent");
        let until = t0() + Duration::hours(1);
        c.set_override(&agent, 2, Some(until), t0()).unwrap();
        let at = |now| {
            let s = c
                .statuses(now, [], |_| Ok((Vec::new(), Vec::new())))
                .unwrap()
                .remove(0);
            assert_eq!(c.capacity_for(&agent, now).unwrap(), s.size);
            let live = s.size.live();
            (
                s.size.limit().unwrap(),
                live.map(|l| l.places),
                live.and_then(|l| l.until),
            )
        };
        let live = (2, Some(2), Some(until));
        assert_eq!(at(t0()), live);
        assert_eq!(at(until - Duration::microseconds(1)), live);
        assert_eq!(
            at(until - Duration::nanoseconds(1)),
            live,
            "now is truncated to microseconds"
        );
        assert_eq!(at(until), (1, None, None));
        assert_eq!(at(until + Duration::days(1)), (1, None, None));
    }

    #[test]
    fn an_expired_exact_override_falls_through_to_a_pattern() {
        let mut c = caps(&[("merge:*", 3)]).unwrap();
        let until = t0() + Duration::hours(1);
        for key in ["merge:a", "simulator"] {
            c.set_override(&PoolKey::new(key), 1, Some(until), t0())
                .unwrap();
        }
        assert_eq!(sized(&c, "merge:a", t0()), (1, Some("merge:a".into())));
        assert_eq!(sized(&c, "merge:a", until), (3, Some("merge:*".into())));
        assert_eq!(sized(&c, "simulator", until), (0, None));
        let listed = c
            .statuses(until, [], |_| Ok((Vec::new(), Vec::new())))
            .unwrap();
        assert!(listed.is_empty(), "nothing is in force: {listed:?}");
    }

    #[test]
    fn sizes_lists_every_entry_in_force_in_key_order() {
        let mut c = caps(&[("merge:*", 1), ("agent", 2), ("merge:main", 3)]).unwrap();
        let until = t0() + Duration::hours(1);
        for key in ["merge:*", "lane:*", "check"] {
            c.set_override(&PoolKey::new(key), 5, Some(until), t0())
                .unwrap();
        }
        let size = |key: &str, default: Option<u32>, live: bool| PoolSize {
            key: PoolKey::new(key),
            size: PoolCapacity::Limited {
                places: if live { 5 } else { default.unwrap() },
                default,
                live: live.then_some(LiveCapacity {
                    places: 5,
                    until: Some(until),
                }),
            },
        };
        assert_eq!(
            c.sizes(t0()),
            [
                size("agent", Some(2), false),
                size("check", None, true),
                size("lane:*", None, true),
                size("merge:*", Some(1), true),
                size("merge:main", Some(3), false),
            ]
        );
        assert_eq!(
            c.sizes(until),
            [
                size("agent", Some(2), false),
                size("merge:*", Some(1), false),
                size("merge:main", Some(3), false),
            ],
            "an entry with nothing in force is left out"
        );
    }

    #[test]
    fn clearing_an_expired_override_removes_it_and_returns_false() {
        let mut c = caps(&[]).unwrap();
        let lane = PoolKey::new("lane");
        let until = t0() + Duration::hours(1);
        c.set_override(&lane, 1, Some(until), t0()).unwrap();
        assert!(!c.clear_override(&lane, until).unwrap());
        assert!(c.exact.is_empty());
        c.set_override(&lane, 1, Some(until), t0()).unwrap();
        assert!(c.clear_override(&lane, t0()).unwrap());
    }

    #[test]
    fn until_validation() {
        let now = t0() + Duration::nanoseconds(500);
        for bad in [
            t0() - Duration::seconds(1),
            t0(),
            now,
            t0() + Duration::nanoseconds(900),
            t0() + Duration::days(365 * 8000),
            DateTime::<Utc>::MAX_UTC,
        ] {
            assert!(
                matches!(
                    override_until(Some(bad), now),
                    Err(PoolError::InvalidUntil(_))
                ),
                "{bad}"
            );
        }
        let next = t0() + Duration::microseconds(1);
        assert_eq!(override_until(Some(next), now).unwrap(), Some(next));
        let finer = next + Duration::nanoseconds(1);
        assert_eq!(override_until(Some(finer), now).unwrap(), Some(next));
        assert_eq!(override_until(None, now).unwrap(), None);
    }

    #[test]
    fn zero_capacity_is_allowed() {
        let c = caps(&[("agent", 0)]).unwrap();
        assert_eq!(cap(&c, "agent"), Some(0));
    }

    #[test]
    fn lease_validation() {
        let now = Utc.with_ymd_and_hms(2031, 1, 1, 0, 0, 0).unwrap();
        assert!(lease_until(now, Duration::zero()).is_err());
        assert!(lease_until(now, Duration::seconds(-1)).is_err());
        assert!(lease_until(DateTime::<Utc>::MAX_UTC, Duration::seconds(1)).is_err());
        assert!(lease_until(now, Duration::days(365 * 8000)).is_err());
        assert_eq!(
            lease_until(now, Duration::seconds(60)).unwrap(),
            now + Duration::seconds(60)
        );
    }

    #[test]
    fn truncate_drops_nanoseconds() {
        let t = Utc.timestamp_opt(1_000, 123_456_789).unwrap();
        assert_eq!(truncate(t).timestamp_subsec_nanos(), 123_456_000);
    }

    #[test]
    fn grant_order_is_priority_then_time_then_id() {
        let t0 = Utc.with_ymd_and_hms(2031, 1, 1, 0, 0, 0).unwrap();
        let w = |id: &str, priority, secs| Waiter {
            holder: Holder::run(id, "s"),
            priority,
            waiting_since: t0 + Duration::seconds(secs),
            lease_until: None,
        };
        let mut ws = [w("d", 1, 0), w("c", 0, 5), w("b", 0, 1), w("a", 0, 1)];
        ws.sort_by(grant_order);
        let ids: Vec<_> = ws.iter().map(|w| w.holder.id().to_string()).collect();
        assert_eq!(ids, ["a", "b", "c", "d"]);
    }

    #[test]
    fn may_take_respects_the_line() {
        let t0 = Utc.with_ymd_and_hms(2031, 1, 1, 0, 0, 0).unwrap();
        let w = |id: &str, priority| Waiter {
            holder: Holder::run(id, "s"),
            priority,
            waiting_since: t0,
            lease_until: None,
        };
        let line = vec![w("a", 0), w("b", 5)];
        assert!(!may_take(&w("new", 9), &line, Some(1)));
        assert!(may_take(&w("new", 9), &line, Some(3)));
        assert!(may_take(&w("a", 0), &line, Some(1)));
        assert!(!may_take(&w("b", 5), &line, Some(1)));
        assert!(!may_take(&w("a", 0), &line, Some(0)));
        assert!(may_take(&w("new", 9), &line, None), "no limit");
    }

    #[test]
    fn must_wait_keeps_the_row_a_holder_has() {
        let now = t0() + Duration::seconds(1);
        let row = |id: &str, priority| Waiter {
            holder: Holder::run(id, "s"),
            priority,
            waiting_since: t0(),
            lease_until: None,
        };
        let line = vec![row("a", 0), row("b", 5)];
        let ask =
            |id: &str, free| must_wait(&Holder::run(id, "next"), 9, now, None, &line, Some(free));
        assert_eq!(ask("a", 1), None);
        assert_eq!(ask("b", 1), Some(row("b", 5)));
        assert_eq!(
            ask("new", 2),
            Some(Waiter {
                holder: Holder::run("new", "next"),
                priority: 9,
                waiting_since: now,
                lease_until: None,
            })
        );
        assert_eq!(ask("new", 3), None);
    }

    #[test]
    fn must_wait_moves_a_waiting_process_lease_on() {
        let now = t0() + Duration::seconds(1);
        let until = now + Duration::seconds(30);
        let process = Waiter {
            holder: Holder::process("p", "ui tests"),
            priority: 2,
            waiting_since: t0(),
            lease_until: Some(t0() + Duration::seconds(5)),
        };
        let line = vec![
            Waiter {
                holder: Holder::run("a", "s"),
                priority: 0,
                waiting_since: t0(),
                lease_until: None,
            },
            process.clone(),
        ];
        let waits = must_wait(&process.holder, 9, now, Some(until), &line, Some(1));
        assert_eq!(
            waits,
            Some(Waiter {
                lease_until: Some(until),
                ..process
            }),
            "priority and waiting_since stay"
        );
    }

    #[test]
    fn waiter_leases_fit_the_holder_kind() {
        let process = Holder::process("p", "l");
        let run = Holder::run("r", "s");
        let lease = Duration::seconds(30);
        assert_eq!(
            join_lease(&process, Some(lease), t0()).unwrap(),
            Some(t0() + lease)
        );
        assert_eq!(join_lease(&run, None, t0()).unwrap(), None);
        for bad in [
            join_lease(&process, None, t0()),
            join_lease(&run, Some(lease), t0()),
            join_lease(&process, Some(Duration::zero()), t0()),
        ] {
            assert!(matches!(bad, Err(PoolError::InvalidLease(_))), "{bad:?}");
        }
        assert_eq!(waiter_lease(&run, t0() + lease), None);
        assert_eq!(waiter_lease(&process, t0() + lease), Some(t0() + lease));
        assert!(renew_wait_lease(&run, lease, t0()).is_err());
        assert_eq!(
            renew_wait_lease(&process, lease, t0()).unwrap(),
            t0() + lease
        );
    }

    #[test]
    fn only_a_waiter_with_a_lease_expires() {
        let mut w = Waiter {
            holder: Holder::run("r", "s"),
            priority: 0,
            waiting_since: t0() - Duration::days(365),
            lease_until: None,
        };
        assert!(!waiter_expired(&w, t0()));
        w.lease_until = Some(t0());
        assert!(
            !waiter_expired(&w, t0()),
            "a lease holds at exactly its end"
        );
        assert!(waiter_expired(&w, t0() + Duration::microseconds(1)));
    }

    #[test]
    fn a_place_is_kept_while_the_pool_is_not_over_its_capacity() {
        assert!(keeps_place(1, &limited(2)));
        assert!(keeps_place(2, &limited(2)));
        assert!(!keeps_place(3, &limited(2)));
        assert!(!keeps_place(1, &limited(0)));
        assert!(!keeps_place(1, &PoolCapacity::NotConfigured));
    }

    fn unlimited_caps() -> Capacities {
        Capacities::new(vec![
            PoolSpec::new("agent", 2),
            PoolSpec::new("ci", 0).external(),
            PoolSpec::new("net:*", 0).unlimited(),
            PoolSpec::new("net:limited", 1),
        ])
        .unwrap()
    }

    #[test]
    fn an_unlimited_pool_never_fills() {
        let c = unlimited_caps();
        assert_eq!(size(&c, "ci"), Some(PoolCapacity::External));
        assert_eq!(size(&c, "net:a"), Some(PoolCapacity::Unlimited));
        assert_eq!(
            cap(&c, "net:limited"),
            Some(1),
            "an exact key beats the pattern"
        );
        assert!(keeps_place(1000, &PoolCapacity::Unlimited));
        assert!(keeps_place(1000, &PoolCapacity::External));
        let line: Vec<Waiter> = (0..5)
            .map(|i| Waiter {
                holder: Holder::run(format!("w{i}"), "s"),
                priority: 0,
                waiting_since: t0(),
                lease_until: None,
            })
            .collect();
        let free = free(&PoolCapacity::Unlimited, 3);
        assert_eq!(free, None, "no limit, so no number of free places");
        assert_eq!(
            must_wait(&Holder::run("new", "s"), 9, t0(), None, &line, free),
            None
        );
    }

    #[test]
    fn external_implies_unlimited_and_is_reported() {
        let c = unlimited_caps();
        assert!(c.is_external(&PoolKey::new("ci"), t0()));
        assert!(!c.is_external(&PoolKey::new("net:a"), t0()));
        assert!(!c.is_external(&PoolKey::new("agent"), t0()));
        assert!(!c.is_external(&PoolKey::new("gone"), t0()));
        let statuses = c
            .statuses(t0(), ["net:a"].map(PoolKey::new), |_| {
                Ok((Vec::new(), Vec::new()))
            })
            .unwrap();
        let kinds: Vec<_> = statuses
            .iter()
            .map(|s| {
                (
                    s.pool.as_str(),
                    s.size.limit(),
                    s.size.is_unlimited(),
                    s.size.is_external(),
                    s.size.default(),
                )
            })
            .collect();
        assert_eq!(
            kinds,
            [
                ("agent", Some(2), false, false, Some(2)),
                ("ci", None, true, true, None),
                ("net:a", None, true, false, None),
                ("net:limited", Some(1), false, false, Some(1)),
            ]
        );
        let sizes: Vec<_> = c
            .sizes(t0())
            .into_iter()
            .map(|s| {
                (
                    s.key.to_string(),
                    s.size.limit(),
                    s.size.is_unlimited(),
                    s.size.is_external(),
                )
            })
            .collect();
        assert_eq!(
            sizes,
            [
                ("agent".to_string(), Some(2), false, false),
                ("ci".to_string(), None, true, true),
                ("net:*".to_string(), None, true, false),
                ("net:limited".to_string(), Some(1), false, false),
            ]
        );
    }

    #[test]
    fn an_unlimited_size_is_never_set_or_reset() {
        let mut c = unlimited_caps();
        for key in ["ci", "net:*", "net:a"] {
            let key = PoolKey::new(key);
            assert!(
                matches!(c.set_override(&key, 3, None, t0()), Err(PoolError::Unlimited(k)) if k == key),
                "{key}"
            );
            assert!(
                matches!(c.clear_override(&key, t0()), Err(PoolError::Unlimited(k)) if k == key),
                "{key}"
            );
        }
        assert_eq!(
            size(&c, "net:a"),
            Some(PoolCapacity::Unlimited),
            "nothing changed"
        );
        assert!(!c.exact.contains_key("net:a"));
        // A limited exact key under an unlimited pattern, and a new pattern, may be sized.
        c.set_override(&PoolKey::new("net:limited"), 4, None, t0())
            .unwrap();
        c.set_override(&PoolKey::new("net:sub*"), 2, None, t0())
            .unwrap();
        assert_eq!(cap(&c, "net:limited"), Some(4));
        assert_eq!(cap(&c, "net:sub1"), Some(2), "the longer pattern wins");
    }

    #[test]
    fn an_open_recording_a_key_as_unlimited_clears_its_override_and_a_later_one_limits_it() {
        let mut c = caps(&[("agent", 1)]).unwrap();
        c.set_override(&PoolKey::new("agent"), 4, None, t0())
            .unwrap();
        c.record_defaults(&[PoolSpec::new("agent", 0).unlimited()]);
        assert_eq!(size(&c, "agent"), Some(PoolCapacity::Unlimited));
        assert_eq!(c.exact["agent"], Entry::Unlimited, "with no override");
        c.record_defaults(&[PoolSpec::new("agent", 2)]);
        assert_eq!(
            cap(&c, "agent"),
            Some(2),
            "back to limited, with no override"
        );
    }

    #[test]
    fn statuses_mark_places_external() {
        let c = unlimited_caps();
        let place = |pool: &str| Place {
            pool: PoolKey::new(pool),
            holder: Holder::run("r", "s"),
            token: "t".into(),
            generation: 1,
            lease_until: t0(),
            granted_at: t0(),
            external: false,
        };
        let statuses = c
            .statuses(t0(), [], |key| Ok((vec![place(key.as_str())], Vec::new())))
            .unwrap();
        let marked: Vec<_> = statuses
            .iter()
            .map(|s| (s.pool.as_str(), s.places[0].external))
            .collect();
        assert_eq!(
            marked,
            [("agent", false), ("ci", true), ("net:limited", false)]
        );
        assert!(c.mark(place("ci"), t0()).external);
        assert!(!c.mark(place("net:a"), t0()).external);
    }
}
