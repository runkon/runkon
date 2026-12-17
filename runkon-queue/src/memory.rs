//! An in-memory queue store, for tests and hosts that need no persistence.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use chrono::{DateTime, Duration, Utc};

use crate::claim::{self, holds_claim, Claim, ClaimEnd, ClaimEnded, Claimant, Claimed};
use crate::error::QueueError;
use crate::item::{truncate, ItemId, NewItem, StoredItem};
use crate::schema::{SchemaStore, SchemaVersions, QUEUE_SCHEMA_VERSION};
use crate::store::QueueStore;
use crate::Fenced;

/// A [`QueueStore`] that keeps everything in memory behind one mutex, so each call is
/// atomic. Its [`SchemaStore`] always reports the current version; `migrate` does nothing.
#[derive(Debug, Default)]
pub struct InMemoryQueueStore {
    items: Mutex<BTreeMap<ItemId, StoredItem>>,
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
        let Some(item) = claimed_item(&mut items, claim) else {
            return Ok(Fenced::Stale);
        };
        item.updated_at = truncate(now);
        Ok(match item.claim.as_mut() {
            Some(current) => {
                current.lease_until = until;
                Fenced::Applied(current.clone())
            }
            None => Fenced::Stale,
        })
    }

    fn attach_run(
        &self,
        claim: &Claim,
        run_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        let mut items = self.lock()?;
        let Some(item) = claimed_item(&mut items, claim) else {
            return Ok(Fenced::Stale);
        };
        item.updated_at = truncate(now);
        Ok(match item.claim.as_mut() {
            Some(current) => {
                current.run_id = Some(run_id.to_string());
                Fenced::Applied(current.clone())
            }
            None => Fenced::Stale,
        })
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
