//! An in-memory queue store, for tests and hosts that need no persistence.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, MutexGuard};

use chrono::{DateTime, Duration, Utc};

use crate::claim::{self, holds_claim, Claim, ClaimEnd, ClaimEnded, Claimant, Claimed};
use crate::error::QueueError;
use crate::item::{truncate, ItemId, NewItem, StoredItem};
use crate::runner_store::{
    acquire_runner_on, PoolHold, RunnerBeat, RunnerClaim, RunnerInfo, RunnerLease, RunnerRecord,
    RunnerStore,
};
use crate::schema::{SchemaStore, SchemaVersions, QUEUE_SCHEMA_VERSION};
use crate::store::QueueStore;
use crate::Fenced;

/// A [`QueueStore`] and [`RunnerStore`] that keeps everything in memory behind a mutex
/// each, so each call is atomic. Its [`SchemaStore`] always reports the current version;
/// `migrate` does nothing.
#[derive(Debug, Default)]
pub struct InMemoryQueueStore {
    items: Mutex<BTreeMap<ItemId, StoredItem>>,
    runner: Mutex<RunnerTables>,
}

/// The runner record (with its lease token) and the resume counts.
#[derive(Debug, Default)]
struct RunnerTables {
    record: Option<(RunnerRecord, String)>,
    resumes: HashMap<String, u32>,
}

impl InMemoryQueueStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> Result<MutexGuard<'_, BTreeMap<ItemId, StoredItem>>, QueueError> {
        self.items
            .lock()
            .map_err(|_| QueueError::backend("InMemoryQueueStore: mutex poisoned"))
    }

    fn lock_runner(&self) -> Result<MutexGuard<'_, RunnerTables>, QueueError> {
        self.runner
            .lock()
            .map_err(|_| QueueError::backend("InMemoryQueueStore: runner mutex poisoned"))
    }
}

/// The record `lease` fences, when it is current and not released.
fn leased<'a>(
    tables: &'a mut RunnerTables,
    lease: &RunnerLease,
) -> Option<&'a mut RunnerRecord> {
    match tables.record.as_mut() {
        Some((record, token))
            if *token == lease.token
                && record.generation == lease.generation
                && record.stopped_at.is_none() =>
        {
            Some(record)
        }
        _ => None,
    }
}

impl RunnerStore for InMemoryQueueStore {
    fn acquire_runner(
        &self,
        info: &RunnerInfo,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<RunnerClaim, QueueError> {
        let mut tables = self.lock_runner()?;
        let previous = tables.record.as_ref().map(|(r, _)| r);
        Ok(match acquire_runner_on(previous, info, lease, now)? {
            Ok((record, token)) => {
                let granted = RunnerLease::of(&record, token.clone());
                tables.record = Some((record, token));
                RunnerClaim::Granted(granted)
            }
            Err(live) => RunnerClaim::Held(live),
        })
    }

    fn heartbeat(
        &self,
        lease: &RunnerLease,
        ttl: Duration,
        holds: &[PoolHold],
        now: DateTime<Utc>,
    ) -> Result<Fenced<RunnerBeat>, QueueError> {
        let now = truncate(now);
        let until = claim::lease_until(now, ttl)?;
        let mut tables = self.lock_runner()?;
        let Some(record) = leased(&mut tables, lease) else {
            return Ok(Fenced::Stale);
        };
        record.lease_until = until;
        record.heartbeat_at = now;
        record.holds = holds.to_vec();
        Ok(Fenced::Applied(RunnerBeat {
            lease: RunnerLease {
                lease_until: until,
                ..lease.clone()
            },
            stop_requested: record.stop_requested,
        }))
    }

    fn request_stop(&self, now: DateTime<Utc>) -> Result<bool, QueueError> {
        let now = truncate(now);
        let mut tables = self.lock_runner()?;
        Ok(match tables.record.as_mut() {
            Some((record, _)) if record.is_live(now) => {
                record.stop_requested = true;
                true
            }
            _ => false,
        })
    }

    fn release_runner(
        &self,
        lease: &RunnerLease,
        now: DateTime<Utc>,
    ) -> Result<Fenced<()>, QueueError> {
        let mut tables = self.lock_runner()?;
        let Some(record) = leased(&mut tables, lease) else {
            return Ok(Fenced::Stale);
        };
        record.stopped_at = Some(truncate(now));
        record.stop_requested = false;
        record.holds.clear();
        Ok(Fenced::Applied(()))
    }

    fn runner(&self) -> Result<Option<RunnerRecord>, QueueError> {
        Ok(self.lock_runner()?.record.as_ref().map(|(r, _)| r.clone()))
    }

    fn run_resumes(&self, run_id: &str) -> Result<u32, QueueError> {
        Ok(self
            .lock_runner()?
            .resumes
            .get(run_id)
            .copied()
            .unwrap_or(0))
    }

    fn record_resume(&self, run_id: &str, _now: DateTime<Utc>) -> Result<u32, QueueError> {
        let mut tables = self.lock_runner()?;
        let count = tables.resumes.entry(run_id.to_string()).or_insert(0);
        *count = count.saturating_add(1);
        Ok(*count)
    }

    fn clear_resumes(&self, run_id: &str) -> Result<bool, QueueError> {
        Ok(self.lock_runner()?.resumes.remove(run_id).is_some())
    }
}

/// The item holding `claim` as its current claim.
fn claimed_item<'a>(
    items: &'a mut BTreeMap<ItemId, StoredItem>,
    claim: &Claim,
) -> Option<&'a mut StoredItem> {
    items
        .get_mut(&claim.item)
        .filter(|item| holds_claim(item, claim))
}

/// Apply `change` to the item's current claim and stamp the item's `updated_at`, when
/// `claim` is still that claim.
fn update_claim(
    items: &mut BTreeMap<ItemId, StoredItem>,
    claim: &Claim,
    now: DateTime<Utc>,
    change: impl FnOnce(&mut Claim),
) -> Fenced<Claim> {
    let Some(item) = claimed_item(items, claim) else {
        return Fenced::Stale;
    };
    let Some(current) = item.claim.as_mut() else {
        return Fenced::Stale;
    };
    change(current);
    item.updated_at = truncate(now);
    Fenced::Applied(current.clone())
}

impl QueueStore for InMemoryQueueStore {
    fn enqueue(
        &self,
        item: NewItem<serde_json::Value>,
        now: DateTime<Utc>,
    ) -> Result<StoredItem, QueueError> {
        item.validate()?;
        let mut items = self.lock()?;
        if let Some(existing) = items.get(&item.id) {
            return Ok(existing.clone());
        }
        let position = match item.position {
            Some(position) => position,
            None => items
                .values()
                .map(|i| i.position)
                .max()
                .map_or(0, |max| max.saturating_add(1)),
        };
        let stored = item.into_item(position, now);
        items.insert(stored.id, stored.clone());
        Ok(stored)
    }

    fn get(&self, id: &ItemId) -> Result<Option<StoredItem>, QueueError> {
        Ok(self.lock()?.get(id).cloned())
    }

    fn list(&self) -> Result<Vec<StoredItem>, QueueError> {
        let mut list: Vec<StoredItem> = self.lock()?.values().cloned().collect();
        list.sort_by(|a, b| a.position.cmp(&b.position).then(a.id.cmp(&b.id)));
        Ok(list)
    }

    fn update(
        &self,
        item: &StoredItem,
        now: DateTime<Utc>,
    ) -> Result<Fenced<StoredItem>, QueueError> {
        item.validate()?;
        let mut items = self.lock()?;
        let stored = items
            .get_mut(&item.id)
            .ok_or(QueueError::NotFound(item.id))?;
        if stored.revision != item.revision {
            return Ok(Fenced::Stale);
        }
        let mut next = item.clone();
        next.claim = stored.claim.take();
        next.claim_generation = stored.claim_generation;
        next.created_at = stored.created_at;
        next.revision = stored.revision + 1;
        next.updated_at = truncate(now);
        *stored = next;
        Ok(Fenced::Applied(stored.clone()))
    }

    fn remove(&self, id: &ItemId) -> Result<bool, QueueError> {
        Ok(self.lock()?.remove(id).is_some())
    }

    fn claim(
        &self,
        id: &ItemId,
        claimant: &Claimant,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Claimed, QueueError> {
        let mut items = self.lock()?;
        let item = items.get_mut(id).ok_or(QueueError::NotFound(*id))?;
        // claim_on validates the lease before it changes anything.
        claim::claim_on(item, claimant, lease, now)
    }

    fn renew_claim(
        &self,
        claim: &Claim,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        let until = claim::lease_until(truncate(now), lease)?;
        let mut items = self.lock()?;
        Ok(update_claim(&mut items, claim, now, |current| {
            current.lease_until = until;
        }))
    }

    fn attach_run(
        &self,
        claim: &Claim,
        run_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        let mut items = self.lock()?;
        Ok(update_claim(&mut items, claim, now, |current| {
            current.run_id = Some(run_id.to_string());
        }))
    }

    fn end_claim(
        &self,
        claim: &Claim,
        end: ClaimEnd,
        now: DateTime<Utc>,
    ) -> Result<Fenced<ClaimEnded>, QueueError> {
        let mut items = self.lock()?;
        let Some(item) = claimed_item(&mut items, claim) else {
            return Ok(Fenced::Stale);
        };
        Ok(match claim::end_claim_on(item, end, now) {
            Some(ended) => Fenced::Applied(ended),
            None => Fenced::Stale,
        })
    }

    fn reap_expired_claims(&self, now: DateTime<Utc>) -> Result<Vec<ClaimEnded>, QueueError> {
        let mut items = self.lock()?;
        Ok(items
            .values_mut()
            .filter_map(|item| claim::expire_claim_on(item, now))
            .collect())
    }
}

impl SchemaStore for InMemoryQueueStore {
    fn schema_version(&self) -> Result<SchemaVersions, QueueError> {
        Ok(SchemaVersions {
            expected: QUEUE_SCHEMA_VERSION,
            stored: Some(QUEUE_SCHEMA_VERSION),
        })
    }

    fn migrate(&self) -> Result<(), QueueError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::t0;

    fn new_item() -> NewItem<serde_json::Value> {
        NewItem::new(serde_json::json!({"n": 1}), vec!["run".into()])
    }

    #[test]
    fn a_poisoned_mutex_is_a_backend_error() {
        let store = std::sync::Arc::new(InMemoryQueueStore::new());
        let poisoner = std::sync::Arc::clone(&store);
        let _ = std::thread::spawn(move || {
            let _guard = poisoner.items.lock().unwrap();
            panic!("poison the mutex");
        })
        .join();
        assert!(matches!(store.list(), Err(QueueError::Backend { .. })));
    }

    #[test]
    fn enqueue_refuses_a_malformed_item() {
        let store = InMemoryQueueStore::new();
        assert!(matches!(
            store.enqueue(NewItem::new(serde_json::Value::Null, vec![]), t0()),
            Err(QueueError::InvalidItem(_))
        ));
        assert!(store.list().unwrap().is_empty());
    }

    #[test]
    fn update_keeps_the_stores_own_fields() {
        let store = InMemoryQueueStore::new();
        let item = store.enqueue(new_item(), t0()).unwrap();
        let claim = store
            .claim(&item.id, &Claimant::agent("a"), Duration::seconds(60), t0())
            .unwrap()
            .into_granted()
            .unwrap();
        let mut edited = store.get(&item.id).unwrap().unwrap();
        edited.claim = None;
        edited.claim_generation = 99;
        edited.created_at = t0() + Duration::days(1);
        edited.position = 7;
        let stored = store
            .update(&edited, t0() + Duration::seconds(1))
            .unwrap()
            .applied()
            .unwrap();
        assert_eq!(stored.claim, Some(claim));
        assert_eq!(stored.claim_generation, 1);
        assert_eq!(stored.created_at, t0());
        assert_eq!(stored.position, 7);
        assert_eq!(stored.revision, 2);
        assert_eq!(stored.updated_at, t0() + Duration::seconds(1));
    }

    #[test]
    fn claim_writes_stamp_updated_at() {
        let store = InMemoryQueueStore::new();
        let item = store.enqueue(new_item(), t0()).unwrap();
        let claim = store
            .claim(&item.id, &Claimant::agent("a"), Duration::seconds(60), t0())
            .unwrap()
            .into_granted()
            .unwrap();
        let updated_at = || store.get(&item.id).unwrap().unwrap().updated_at;

        let renewed_at = t0() + Duration::seconds(1);
        let renewed = store.renew_claim(&claim, Duration::seconds(60), renewed_at);
        assert!(renewed.unwrap().is_applied());
        assert_eq!(updated_at(), renewed_at);

        let attached_at = t0() + Duration::seconds(2);
        let attached = store.attach_run(&claim, "run-1", attached_at);
        assert!(attached.unwrap().is_applied());
        assert_eq!(updated_at(), attached_at);
    }

    #[test]
    fn update_of_an_unknown_item_is_not_found() {
        let store = InMemoryQueueStore::new();
        let item = new_item().into_item(0, t0());
        assert!(matches!(
            store.update(&item, t0()),
            Err(QueueError::NotFound(_))
        ));
    }

    #[test]
    fn claim_of_an_unknown_item_is_not_found() {
        let store = InMemoryQueueStore::new();
        assert!(matches!(
            store.claim(
                &ItemId::new(),
                &Claimant::agent("a"),
                Duration::seconds(1),
                t0()
            ),
            Err(QueueError::NotFound(_))
        ));
    }

    #[test]
    fn schema_is_always_current() {
        let store = InMemoryQueueStore::new();
        assert!(store.schema_version().unwrap().is_current());
        store.migrate().unwrap();
    }
}
