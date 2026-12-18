//! Rules both backends share: capacity resolution, lease validation, time truncation and
//! grant order.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Datelike, Duration, DurationRound, Utc};

use crate::error::PoolError;
use crate::types::{Place, PoolKey, PoolSpec, PoolStatus, Waiter};

/// One key's or pattern's stored capacity: a default (from the specs of the latest open
/// that listed it) and an optional override (from `set_capacity`). A stored entry always
/// has at least one of the two.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Entry {
    pub(crate) default: Option<u32>,
    pub(crate) override_: Option<u32>,
}

impl Entry {
    /// The capacity in force: the override if there is one, else the default.
    pub(crate) fn in_force(&self) -> Option<u32> {
        self.override_.or(self.default)
    }
}

/// Check that `key` may name a key or a pattern: it is not empty, and a `*` appears only
/// at its end. Otherwise [`PoolError::InvalidSpec`].
pub(crate) fn validate_key(key: &PoolKey) -> Result<(), PoolError> {
    let text = key.as_str();
    if text.is_empty() {
        return Err(PoolError::InvalidSpec("empty pool key".into()));
    }
    match text.find('*') {
        Some(i) if i + 1 != text.len() => Err(PoolError::InvalidSpec(format!(
            "{text}: `*` may appear only at the end of a pattern"
        ))),
        _ => Ok(()),
    }
}

/// The capacities a store resolves pools with: an [`Entry`] per exact key and per
/// pattern.
#[derive(Debug, Clone, Default)]
pub(crate) struct Capacities {
    exact: BTreeMap<String, Entry>,
    /// Pattern prefixes (the key without its trailing `*`), longest first.
    patterns: Vec<(String, Entry)>,
}

impl Capacities {
    /// Validate `specs` and hold them as defaults: a duplicate key, an empty key, or a
    /// `*` anywhere but at the end is [`PoolError::InvalidSpec`].
    pub(crate) fn new(specs: Vec<PoolSpec>) -> Result<Self, PoolError> {
        let mut seen = BTreeSet::new();
        for spec in &specs {
            validate_key(&spec.key)?;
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

    /// Capacities from stored rows of `(key, default, override)`. The key is unique in
    /// the store, so no duplicate check is needed; a row with neither value is skipped.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn from_rows(
        rows: impl IntoIterator<Item = (String, Option<u32>, Option<u32>)>,
    ) -> Self {
        let mut capacities = Self::default();
        for (key, default, override_) in rows {
            if default.is_none() && override_.is_none() {
                continue;
            }
            *capacities.entry_mut(&key) = Entry { default, override_ };
        }
        capacities
    }

    /// The entry for `key` (a concrete key or a pattern), created empty if missing.
    fn entry_mut(&mut self, key: &str) -> &mut Entry {
        match key.strip_suffix('*') {
            Some(prefix) => {
                let at = match self.patterns.iter().position(|(p, _)| p == prefix) {
                    Some(at) => at,
                    None => {
                        // Keep the patterns longest first, then in key order.
                        let at = self
                            .patterns
                            .iter()
                            .position(|(p, _)| {
                                p.len() < prefix.len()
                                    || (p.len() == prefix.len() && p.as_str() > prefix)
                            })
                            .unwrap_or(self.patterns.len());
                        self.patterns
                            .insert(at, (prefix.to_string(), Entry::default()));
                        at
                    }
                };
                &mut self.patterns[at].1
            }
            None => self.exact.entry(key.to_string()).or_default(),
        }
    }

    /// Record `specs` as defaults: an upsert of each spec's default that keeps any
    /// override, and leaves entries the specs don't list as they are.
    pub(crate) fn record_defaults(&mut self, specs: &[PoolSpec]) {
        for spec in specs {
            self.entry_mut(spec.key.as_str()).default = Some(spec.capacity);
        }
    }

    /// Set `key`'s override to `capacity`, creating its entry if it has none.
    ///
    /// Errors: [`PoolError::InvalidSpec`] for a bad key.
    pub(crate) fn set_override(&mut self, key: &PoolKey, capacity: u32) -> Result<(), PoolError> {
        validate_key(key)?;
        self.entry_mut(key.as_str()).override_ = Some(capacity);
        Ok(())
    }

    /// Clear `key`'s override, returning whether it had one. An entry left with no
    /// default is removed.
    ///
    /// Errors: [`PoolError::InvalidSpec`] for a bad key.
    pub(crate) fn clear_override(&mut self, key: &PoolKey) -> Result<bool, PoolError> {
        validate_key(key)?;
        let text = key.as_str();
        let prefix = text.strip_suffix('*');
        let entry = match prefix {
            Some(prefix) => self
                .patterns
                .iter_mut()
                .find(|(p, _)| p == prefix)
                .map(|(_, e)| e),
            None => self.exact.get_mut(text),
        };
        let Some(entry) = entry else {
            return Ok(false);
        };
        let had = entry.override_.take().is_some();
        if entry.default.is_none() {
            match prefix {
                Some(prefix) => self.patterns.retain(|(p, _)| p != prefix),
                None => {
                    self.exact.remove(text);
                }
            }
        }
        Ok(had)
    }

    /// The entry that sizes a concrete key: its exact entry, else the longest matching
    /// pattern's. A pattern key itself has none: places are taken in concrete pools only.
    fn winner(&self, pool: &PoolKey) -> Option<&Entry> {
        let key = pool.as_str();
        if pool.is_pattern() {
            return None;
        }
        self.exact
            .get(key)
            .filter(|e| e.in_force().is_some())
            .or_else(|| {
                self.patterns
                    .iter()
                    .filter(|(_, e)| e.in_force().is_some())
                    .find(|(p, _)| key.starts_with(p.as_str()))
                    .map(|(_, e)| e)
            })
    }

    /// The capacity in force for a concrete key: the winning entry's override, else its
    /// default (exact beats pattern, the longest pattern wins), else
    /// [`PoolError::UnknownPool`].
    pub(crate) fn capacity_for(&self, pool: &PoolKey) -> Result<u32, PoolError> {
        self.winner(pool)
            .and_then(Entry::in_force)
            .ok_or_else(|| PoolError::UnknownPool(pool.clone()))
    }

    /// What `status` reports: every exact-key entry and every pool in `stored` (those with
    /// places or waiters), in key order, each with the capacity in force and the default
    /// and override of the entry that sizes it. A stored pool that no entry matches has
    /// capacity 0 and neither value. `load` returns a pool's places (ordered by holder)
    /// and waiters (in grant order).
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
                let entry = self.winner(&pool).copied().unwrap_or_default();
                Ok(PoolStatus {
                    capacity: entry.in_force().unwrap_or(0),
                    default_capacity: entry.default,
                    override_capacity: entry.override_,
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
    fn clear_override_keeps_defaults_and_forgets_override_only_entries() {
        let mut c = caps(&[("agent", 2), ("merge:*", 1)]).unwrap();
        for key in ["agent", "merge:*", "simulator", "check:*"] {
            let key = PoolKey::new(key);
            c.set_override(&key, 5).unwrap();
            assert!(c.clear_override(&key).unwrap(), "{key}");
            assert!(!c.clear_override(&key).unwrap(), "{key} is already clear");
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
    fn override_beats_default_then_exact_beats_pattern() {
        let mut c = caps(&[("merge:*", 1), ("merge:main", 3)]).unwrap();
        c.set_override(&PoolKey::new("merge:*"), 0).unwrap();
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
        c.set_override(&PoolKey::new("merge:main"), 5).unwrap();
        assert_eq!(cap(&c, "merge:main"), Some(5));
    }

    #[test]
    fn record_defaults_keeps_overrides() {
        let mut c = caps(&[("agent", 1)]).unwrap();
        c.set_override(&PoolKey::new("agent"), 4).unwrap();
        c.record_defaults(&[PoolSpec::new("agent", 2), PoolSpec::new("check", 1)]);
        assert_eq!(cap(&c, "agent"), Some(4));
        assert!(c.clear_override(&PoolKey::new("agent")).unwrap());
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
        c.set_override(&PoolKey::new("lane:*"), 2).unwrap();
        c.set_override(&PoolKey::new("simulator"), 2).unwrap();
        assert_eq!(cap(&c, "lane:a"), Some(2));
        assert_eq!(cap(&c, "simulator"), Some(2));
        assert!(c.clear_override(&PoolKey::new("lane:*")).unwrap());
        assert!(c.clear_override(&PoolKey::new("simulator")).unwrap());
        assert!(!c.clear_override(&PoolKey::new("simulator")).unwrap());
        assert_eq!(cap(&c, "lane:a"), None);
        assert_eq!(cap(&c, "simulator"), None);
        assert!(!c.clear_override(&PoolKey::new("agent")).unwrap());
        assert_eq!(cap(&c, "agent"), Some(1), "an entry with a default stays");
    }

    #[test]
    fn bad_keys_for_overrides_are_invalid_specs() {
        let mut c = caps(&[]).unwrap();
        for bad in ["", "me*rge"] {
            assert!(matches!(
                c.set_override(&PoolKey::new(bad), 1),
                Err(PoolError::InvalidSpec(_))
            ));
            assert!(matches!(
                c.clear_override(&PoolKey::new(bad)),
                Err(PoolError::InvalidSpec(_))
            ));
        }
    }

    #[test]
    fn from_rows_resolves_like_new() {
        let c = Capacities::from_rows([
            ("merge:*".to_string(), Some(1), None),
            ("merge:repo/*".to_string(), None, Some(2)),
            ("agent".to_string(), Some(3), Some(0)),
            ("empty".to_string(), None, None),
        ]);
        assert_eq!(cap(&c, "merge:repo/main"), Some(2));
        assert_eq!(cap(&c, "merge:elsewhere"), Some(1));
        assert_eq!(cap(&c, "agent"), Some(0));
        assert_eq!(cap(&c, "empty"), None);
    }

    #[test]
    fn statuses_report_capacity_default_and_override() {
        let mut c = caps(&[("agent", 2), ("merge:*", 1)]).unwrap();
        c.set_override(&PoolKey::new("agent"), 5).unwrap();
        let listed: Vec<(String, u32, Option<u32>, Option<u32>)> = c
            .statuses(["merge:a", "gone"].map(PoolKey::new), |_| {
                Ok((Vec::new(), Vec::new()))
            })
            .unwrap()
            .into_iter()
            .map(|s| {
                (
                    s.pool.to_string(),
                    s.capacity,
                    s.default_capacity,
                    s.override_capacity,
                )
            })
            .collect();
        assert_eq!(
            listed,
            vec![
                ("agent".to_string(), 5, Some(2), Some(5)),
                ("gone".to_string(), 0, None, None),
                ("merge:a".to_string(), 1, Some(1), None),
            ]
        );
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
