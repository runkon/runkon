//! Rules both backends share: capacity resolution, lease validation, time truncation and
//! grant order.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Datelike, Duration, DurationRound, Utc};

use crate::error::PoolError;
use crate::types::{Place, PoolKey, PoolSpec, PoolStatus, Waiter};

/// The validated specs a store was opened with.
#[derive(Debug, Clone)]
pub(crate) struct Capacities {
    exact: BTreeMap<String, u32>,
    /// Pattern prefixes (the key without its trailing `*`), longest first.
    patterns: Vec<(String, u32)>,
}

impl Capacities {
    /// Validate `specs`: a duplicate key, an empty key, or a `*` anywhere but at the end
    /// is [`PoolError::InvalidSpec`].
    pub(crate) fn new(specs: Vec<PoolSpec>) -> Result<Self, PoolError> {
        let mut exact = BTreeMap::new();
        let mut patterns: Vec<(String, u32)> = Vec::new();
        for spec in specs {
            let key = spec.key.as_str();
            if key.is_empty() {
                return Err(PoolError::InvalidSpec("empty pool key".into()));
            }
            let star = key.find('*');
            match star {
                Some(i) if i + 1 != key.len() => {
                    return Err(PoolError::InvalidSpec(format!(
                        "{key}: `*` may appear only at the end of a pattern"
                    )));
                }
                Some(_) => {
                    let prefix = key[..key.len() - 1].to_string();
                    if patterns.iter().any(|(p, _)| *p == prefix) {
                        return Err(PoolError::InvalidSpec(format!("{key}: duplicate key")));
                    }
                    patterns.push((prefix, spec.capacity));
                }
                None => {
                    if exact.insert(key.to_string(), spec.capacity).is_some() {
                        return Err(PoolError::InvalidSpec(format!("{key}: duplicate key")));
                    }
                }
            }
        }
        patterns.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.0.cmp(&b.0)));
        Ok(Self { exact, patterns })
    }

    /// The capacity of a concrete key: an exact spec, else the longest matching pattern,
    /// else [`PoolError::UnknownPool`]. A pattern key itself is unknown: places are taken
    /// in concrete pools only.
    pub(crate) fn capacity_for(&self, pool: &PoolKey) -> Result<u32, PoolError> {
        let key = pool.as_str();
        if !pool.is_pattern() {
            if let Some(c) = self.exact.get(key) {
                return Ok(*c);
            }
            if let Some((_, c)) = self.patterns.iter().find(|(p, _)| key.starts_with(p)) {
                return Ok(*c);
            }
        }
        Err(PoolError::UnknownPool(pool.clone()))
    }

    /// What `status` reports: every exact-key spec and every pool in `stored` (those with
    /// places or waiters), in key order. A stored pool that no spec matches has capacity
    /// 0. `load` returns a pool's places (ordered by holder) and waiters (in grant order).
    pub(crate) fn statuses(
        &self,
        stored: impl IntoIterator<Item = PoolKey>,
        mut load: impl FnMut(&PoolKey) -> Result<(Vec<Place>, Vec<Waiter>), PoolError>,
    ) -> Result<Vec<PoolStatus>, PoolError> {
        let mut keys: BTreeSet<PoolKey> =
            self.exact.keys().map(|k| PoolKey::new(k.clone())).collect();
        keys.extend(stored);
        keys.into_iter()
            .map(|pool| {
                let (places, waiters) = load(&pool)?;
                Ok(PoolStatus {
                    capacity: self.capacity_for(&pool).unwrap_or(0),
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

/// Grant order: lower priority first, then earlier `waiting_since`, then holder id, then
/// holder kind, so the order is total.
pub(crate) fn grant_order(a: &Waiter, b: &Waiter) -> Ordering {
    a.priority
        .cmp(&b.priority)
        .then_with(|| a.waiting_since.cmp(&b.waiting_since))
        .then_with(|| a.holder.id().cmp(b.holder.id()))
        .then_with(|| a.holder.kind().cmp(b.holder.kind()))
}

/// Whether `candidate` may take a place now: its rank among `waiters` (its own row, if
/// any, excluded and replaced by `candidate`) is below `free`.
pub(crate) fn may_take(candidate: &Waiter, waiters: &[Waiter], free: u32) -> bool {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Holder;
    use chrono::TimeZone;

    fn caps(specs: &[(&str, u32)]) -> Result<Capacities, PoolError> {
        Capacities::new(specs.iter().map(|(k, c)| PoolSpec::new(*k, *c)).collect())
    }

    fn cap(c: &Capacities, key: &str) -> Option<u32> {
        c.capacity_for(&PoolKey::new(key)).ok()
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
            c.capacity_for(&PoolKey::new("simulator")),
            Err(PoolError::UnknownPool(_))
        ));
        assert_eq!(cap(&c, "merge:*"), None, "a pattern is not a concrete pool");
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
        let listed: Vec<(String, u32)> = c
            .statuses(stored, |_| Ok((Vec::new(), Vec::new())))
            .unwrap()
            .into_iter()
            .map(|s| (s.pool.to_string(), s.capacity))
            .collect();
        let expected = [("agent", 2), ("check", 1), ("gone", 0), ("merge:a", 3)];
        assert_eq!(listed, expected.map(|(k, n)| (k.to_string(), n)));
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
        };
        let line = vec![w("a", 0), w("b", 5)];
        assert!(!may_take(&w("new", 9), &line, 1));
        assert!(may_take(&w("new", 9), &line, 3));
        assert!(may_take(&w("a", 0), &line, 1));
        assert!(!may_take(&w("b", 5), &line, 1));
        assert!(!may_take(&w("a", 0), &line, 0));
    }
}
