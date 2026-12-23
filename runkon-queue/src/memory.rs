//! An in-memory queue store, for tests and hosts that need no persistence.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, Duration, Utc};

use crate::claim::{self, holds_claim, Claim, ClaimEnd, ClaimEnded, Claimant, Claimed};
use crate::error::QueueError;
use crate::item::{truncate, wakes, ItemId, NewItem, StoredItem};
use crate::phase::PhaseName;
use crate::placement::{first_unstarted, reposition_moves, EnqueueBatch, Placement};
use crate::remember::RememberedResult;
use crate::remove::{remove_blocks, ItemRevision, RemoveOutcome};
use crate::runner_store::{
    acquire_runner_on, hold_log_plan, GateDeath, HoldLogEntry, Pause, PoolHold, RunnerBeat,
    RunnerClaim, RunnerInfo, RunnerLease, RunnerRecord, RunnerStore, StartHold,
};
use crate::schema::{SchemaStore, SchemaVersions, QUEUE_SCHEMA_VERSION};
use crate::store::QueueStore;
use crate::Fenced;
use runkon_pool::{wake, PoolKey, WakeCounter};

/// A [`QueueStore`] and [`RunnerStore`] that keeps everything in memory behind a mutex
/// each, so each call is atomic. Its [`SchemaStore`] always reports the current version;
/// `migrate` does nothing.
///
/// With [`with_wake`](Self::with_wake) it raises a [`WakeCounter`] on the writes that can
/// let an item start, as the SQLite store raises `runkon_wake`.
#[derive(Debug, Default)]
pub struct InMemoryQueueStore {
    items: Mutex<BTreeMap<ItemId, StoredItem>>,
    runner: Mutex<RunnerTables>,
    results: Mutex<Results>,
    wake: Option<Arc<WakeCounter>>,
}

/// The remembered results, by subject and phase.
type Results = BTreeMap<(String, PhaseName), RememberedResult>;

/// The runner record (with its lease token), the pause (kept apart from the record, so it
/// exists with no runner), the resume counts, the gate deaths and the hold log.
#[derive(Debug, Default)]
struct RunnerTables {
    record: Option<(RunnerRecord, String)>,
    pause: Option<Pause>,
    resumes: HashMap<String, u32>,
    gate_deaths: HashMap<String, GateDeath>,
    /// The hold log's entries, in the order they were opened.
    hold_log: Vec<HoldLogEntry>,
}

impl RunnerTables {
    /// Log the change of the stored holds from `before` to `after` at `now`.
    fn log_holds(&mut self, before: &[PoolHold], after: &[PoolHold], now: DateTime<Utc>) {
        let open_pools: Vec<PoolKey> = self
            .hold_log
            .iter()
            .filter(|e| e.ended_at.is_none())
            .map(|e| e.pool.clone())
            .collect();
        let plan = hold_log_plan(before, after, &open_pools);
        for pool in plan.close {
            for entry in self
                .hold_log
                .iter_mut()
                .filter(|e| e.pool == pool && e.ended_at.is_none())
            {
                entry.ended_at = Some(now);
            }
        }
        for hold in plan.open {
            self.hold_log.push(HoldLogEntry {
                id: ulid::Ulid::new().to_string(),
                pool: hold.pool.clone(),
                reason: hold.reason.clone(),
                since: now,
                ended_at: None,
            });
        }
    }

    /// Close every open entry of the hold log at `now`.
    fn close_hold_log(&mut self, now: DateTime<Utc>) {
        for entry in self.hold_log.iter_mut().filter(|e| e.ended_at.is_none()) {
            entry.ended_at = Some(now);
        }
    }
}

impl InMemoryQueueStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// The store, raising `counter` on each write that can let an item start: an item
    /// added, moved, removed, retried or released from a hold (see
    /// [`QueueStore::update`]), a pause set or ended, and the runner asked to drop its
    /// holds. Give the same counter to the other in-memory stores and to the runner's
    /// `watch`.
    pub fn with_wake(mut self, counter: Arc<WakeCounter>) -> Self {
        self.wake = Some(counter);
        self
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

    fn lock_results(&self) -> Result<MutexGuard<'_, Results>, QueueError> {
        self.results
            .lock()
            .map_err(|_| QueueError::backend("InMemoryQueueStore: results mutex poisoned"))
    }
}

/// The record `lease` fences, when it is current and not released.
fn leased<'a>(tables: &'a mut RunnerTables, lease: &RunnerLease) -> Option<&'a mut RunnerRecord> {
    match tables.record.as_mut() {
        Some((record, token)) if record.is_leased_by(token, lease) => Some(record),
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
        Ok(
            match acquire_runner_on(previous, info, lease, now, tables.pause.as_ref())? {
                Ok((record, token)) => {
                    let granted = RunnerLease::of(&record, token.clone());
                    // A takeover ends the holds of the runner before.
                    tables.close_hold_log(record.started_at);
                    tables.record = Some((record, token));
                    RunnerClaim::Granted(granted)
                }
                Err(live) => RunnerClaim::Held(live),
            },
        )
    }

    fn heartbeat(
        &self,
        lease: &RunnerLease,
        ttl: Duration,
        holds: &[PoolHold],
        start_holds: &[StartHold],
        now: DateTime<Utc>,
    ) -> Result<Fenced<RunnerBeat>, QueueError> {
        let now = truncate(now);
        let until = claim::lease_until(now, ttl)?;
        let mut tables = self.lock_runner()?;
        let pause = tables.pause.clone();
        let Some(record) = leased(&mut tables, lease) else {
            return Ok(Fenced::Stale);
        };
        let before = record.holds.clone();
        let beat = record.beat(lease, until, now, holds, start_holds, pause.as_ref());
        let after = record.holds.clone();
        tables.log_holds(&before, &after, now);
        Ok(Fenced::Applied(beat))
    }

    fn request_stop(&self, now: DateTime<Utc>) -> Result<bool, QueueError> {
        let now = truncate(now);
        let mut tables = self.lock_runner()?;
        Ok(tables
            .record
            .as_mut()
            .is_some_and(|(record, _)| record.ask_stop(now)))
    }

    fn cancel_stop(&self, now: DateTime<Utc>) -> Result<bool, QueueError> {
        let now = truncate(now);
        let mut tables = self.lock_runner()?;
        Ok(tables
            .record
            .as_mut()
            .is_some_and(|(record, _)| record.cancel_stop(now)))
    }

    fn drop_holds(&self, now: DateTime<Utc>) -> Result<bool, QueueError> {
        let now = truncate(now);
        let mut tables = self.lock_runner()?;
        let asked = tables
            .record
            .as_mut()
            .is_some_and(|(record, _)| record.ask_drop_holds(now));
        if asked {
            wake::raise(self.wake.as_ref());
        }
        Ok(asked)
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
        let now = truncate(now);
        record.release(now);
        tables.close_hold_log(now);
        Ok(Fenced::Applied(()))
    }

    fn runner(&self) -> Result<Option<RunnerRecord>, QueueError> {
        let tables = self.lock_runner()?;
        Ok(tables.record.as_ref().map(|(r, _)| RunnerRecord {
            paused: tables.pause.clone(),
            ..r.clone()
        }))
    }

    fn set_paused(
        &self,
        paused: Option<Pause>,
        now: DateTime<Utc>,
    ) -> Result<Option<Pause>, QueueError> {
        let paused = Pause::prepare(paused, now)?;
        let mut tables = self.lock_runner()?;
        let changes = paused.is_some() || tables.pause.is_some();
        let previous = std::mem::replace(&mut tables.pause, paused);
        if changes {
            wake::raise(self.wake.as_ref());
        }
        Ok(previous)
    }

    fn pause(&self) -> Result<Option<Pause>, QueueError> {
        Ok(self.lock_runner()?.pause.clone())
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
        tables.gate_deaths.remove(run_id);
        let count = tables.resumes.entry(run_id.to_string()).or_insert(0);
        *count = count.saturating_add(1);
        Ok(*count)
    }

    fn clear_resumes(&self, run_id: &str) -> Result<bool, QueueError> {
        let mut tables = self.lock_runner()?;
        let counted = tables.resumes.remove(run_id).is_some();
        let died_at_gate = tables.gate_deaths.remove(run_id).is_some();
        Ok(counted || died_at_gate)
    }

    fn gate_death(&self, run_id: &str) -> Result<Option<GateDeath>, QueueError> {
        Ok(self.lock_runner()?.gate_deaths.get(run_id).copied())
    }

    fn set_gate_death(
        &self,
        run_id: &str,
        death: Option<GateDeath>,
        _now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        let mut tables = self.lock_runner()?;
        match death {
            Some(death) => tables.gate_deaths.insert(run_id.to_string(), death),
            None => tables.gate_deaths.remove(run_id),
        };
        Ok(())
    }

    fn records_hold_log(&self) -> bool {
        true
    }

    fn hold_log(
        &self,
        pool: &PoolKey,
        since: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<Vec<HoldLogEntry>, QueueError> {
        let tables = self.lock_runner()?;
        let mut entries: Vec<HoldLogEntry> = tables
            .hold_log
            .iter()
            .filter(|e| e.pool == *pool && e.overlaps(since, until))
            .cloned()
            .collect();
        entries.sort_by(|a, b| a.since.cmp(&b.since).then_with(|| a.id.cmp(&b.id)));
        Ok(entries)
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

/// Copies of `items`, ordered by `position` and then id.
fn in_list_order<'a>(items: impl Iterator<Item = &'a StoredItem>) -> Vec<StoredItem> {
    let mut list: Vec<StoredItem> = items.cloned().collect();
    list.sort_by(|a, b| a.position.cmp(&b.position).then(a.id.cmp(&b.id)));
    list
}

/// The first of `items` in list order that hasn't started, given the `preparatory` phases.
fn find_first_unstarted(
    items: &BTreeMap<ItemId, StoredItem>,
    preparatory: &[PhaseName],
    now: DateTime<Utc>,
) -> Option<ItemId> {
    first_unstarted(&in_list_order(items.values()), preparatory, now)
}

/// Every item's id and position.
fn positions(items: &BTreeMap<ItemId, StoredItem>) -> Vec<(ItemId, i64)> {
    items.values().map(|i| (i.id, i.position)).collect()
}

/// The item that isn't done and has the unique key `key`.
fn key_holder<'a>(items: &'a BTreeMap<ItemId, StoredItem>, key: &str) -> Option<&'a StoredItem> {
    items.values().find(|i| i.open_key() == Some(key))
}

/// The unique key of every item that isn't done, with its item.
fn open_keys(items: &BTreeMap<ItemId, StoredItem>) -> HashMap<String, ItemId> {
    items
        .values()
        .filter_map(|i| Some((i.open_key()?.to_string(), i.id)))
        .collect()
}

/// Give each item in `moves` its new position, bumping its revision and `updated_at`.
fn move_items(
    items: &mut BTreeMap<ItemId, StoredItem>,
    moves: &[(ItemId, i64)],
    now: DateTime<Utc>,
) {
    for (id, position) in moves {
        if let Some(item) = items.get_mut(id) {
            item.position = *position;
            item.revision += 1;
            item.updated_at = truncate(now);
        }
    }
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
        if let Some(key) = &item.unique_key {
            if let Some(holder) = key_holder(&items, key) {
                return Ok(holder.clone());
            }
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
        wake::raise(self.wake.as_ref());
        Ok(stored)
    }

    fn enqueue_at(
        &self,
        items: Vec<NewItem<serde_json::Value>>,
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        let Some(batch) = EnqueueBatch::new(items)? else {
            return Ok(Vec::new());
        };
        let mut stored = self.lock()?;
        let plan = batch.plan(
            &positions(&stored),
            open_keys(&stored),
            &place,
            now,
            |preparatory| Ok(find_first_unstarted(&stored, preparatory, now)),
        )?;
        move_items(&mut stored, &plan.moved, now);
        if !plan.moved.is_empty() || !plan.new.is_empty() {
            wake::raise(self.wake.as_ref());
        }
        stored.extend(plan.new.into_iter().map(|item| (item.id, item)));
        plan.ids
            .iter()
            .map(|id| stored.get(id).cloned().ok_or(QueueError::NotFound(*id)))
            .collect()
    }

    fn reposition(
        &self,
        items: &[ItemId],
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        let mut stored = self.lock()?;
        let moves = reposition_moves(&positions(&stored), items, &place, |preparatory| {
            Ok(find_first_unstarted(&stored, preparatory, now))
        })?;
        move_items(&mut stored, &moves, now);
        if !moves.is_empty() {
            wake::raise(self.wake.as_ref());
        }
        Ok(in_list_order(stored.values()))
    }

    fn get(&self, id: &ItemId) -> Result<Option<StoredItem>, QueueError> {
        Ok(self.lock()?.get(id).cloned())
    }

    fn list(&self) -> Result<Vec<StoredItem>, QueueError> {
        Ok(in_list_order(self.lock()?.values()))
    }

    fn list_open(&self) -> Result<Vec<StoredItem>, QueueError> {
        let items = self.lock()?;
        Ok(in_list_order(items.values().filter(|i| !i.is_done())))
    }

    fn update(
        &self,
        item: &StoredItem,
        now: DateTime<Utc>,
    ) -> Result<Fenced<StoredItem>, QueueError> {
        item.validate()?;
        let mut items = self.lock()?;
        let revision = items
            .get(&item.id)
            .ok_or(QueueError::NotFound(item.id))?
            .revision;
        if revision != item.revision {
            return Ok(Fenced::Stale);
        }
        if let Some(key) = item.open_key() {
            if let Some(holder) = key_holder(&items, key).filter(|h| h.id != item.id) {
                return Err(QueueError::KeyTaken {
                    key: key.to_string(),
                    holder: holder.id,
                });
            }
        }
        let stored = items
            .get_mut(&item.id)
            .ok_or(QueueError::NotFound(item.id))?;
        if wakes(&*stored, item) {
            wake::raise(self.wake.as_ref());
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
        let mut items = self.lock()?;
        let removed = items.remove(id).is_some();
        if removed {
            // An item holding on this one with `after` may start now.
            wake::raise(self.wake.as_ref());
        }
        Ok(removed)
    }

    fn remove_unchanged(
        &self,
        items: &[ItemRevision],
        now: DateTime<Utc>,
    ) -> Result<RemoveOutcome, QueueError> {
        let mut stored = self.lock()?;
        let blocks = remove_blocks(items, now, |id| {
            let item = stored.get(id)?;
            Some((item.revision, item.claim.as_ref()))
        });
        if !blocks.is_empty() {
            return Ok(RemoveOutcome::Blocked(blocks));
        }
        let mut removed = false;
        for given in items {
            removed |= stored.remove(&given.id).is_some();
        }
        if removed {
            wake::raise(self.wake.as_ref());
        }
        Ok(RemoveOutcome::Removed)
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

    fn remembered(
        &self,
        subject: &str,
        phase: &PhaseName,
    ) -> Result<Option<RememberedResult>, QueueError> {
        let key = (subject.to_string(), phase.clone());
        Ok(self.lock_results()?.get(&key).cloned())
    }

    fn remembered_many(
        &self,
        subjects: &[&str],
        phase: &PhaseName,
    ) -> Result<BTreeMap<String, Result<RememberedResult, QueueError>>, QueueError> {
        if subjects.is_empty() {
            return Ok(BTreeMap::new());
        }
        let results = self.lock_results()?;
        Ok(subjects
            .iter()
            .filter_map(|subject| {
                let result = results.get(&(subject.to_string(), phase.clone()))?;
                Some((subject.to_string(), Ok(result.clone())))
            })
            .collect())
    }

    fn remember(&self, result: &RememberedResult) -> Result<(), QueueError> {
        let stored = RememberedResult {
            recorded_at: truncate(result.recorded_at),
            ..result.clone()
        };
        let key = (stored.subject.clone(), stored.phase.clone());
        self.lock_results()?.insert(key, stored);
        Ok(())
    }

    fn forget(&self, subject: &str) -> Result<usize, QueueError> {
        let mut results = self.lock_results()?;
        let before = results.len();
        results.retain(|(of, _), _| of != subject);
        Ok(before - results.len())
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
