//! Which queue and runner store writes raise the wake counter (#390), on the in-memory
//! store with a `WakeCounter` and on the SQLite store with `runkon_wake`.

use std::sync::Arc;

use chrono::{Duration, Utc};
use runkon_pool::{WakeCounter, WakeSignal};
use runkon_queue::{
    Claimant, InMemoryQueueStore, ItemRevision, NewItem, ParkReason, Pause, Placement, QueueStore,
    RemoveOutcome, RunnerClaim, RunnerInfo, RunnerStore,
};
use serde_json::Value;

fn new_item() -> NewItem<Value> {
    NewItem::new(Value::Null, vec!["run".into()])
}

/// The store raises the counter `count` reads on each write that can let an item start,
/// and on no other write.
fn raises_on_what_can_let_an_item_start<S: QueueStore + RunnerStore>(
    store: &S,
    count: &dyn Fn() -> u64,
) {
    let now = Utc::now();
    let mut expected = count();
    let mut raised = |by: u64, what: &str| {
        expected += by;
        assert_eq!(count(), expected, "{what}");
    };

    let a = store.enqueue(new_item(), now).expect("enqueue");
    raised(1, "an item added");
    store
        .enqueue(new_item().with_id(a.id), now)
        .expect("enqueue again");
    raised(0, "an item already stored");
    let b = store.enqueue(new_item(), now).expect("enqueue");
    raised(1, "another item added");
    store
        .enqueue_at(vec![new_item()], Placement::First, now)
        .expect("enqueue_at");
    raised(1, "a batch added");
    assert!(store
        .enqueue_at(Vec::new(), Placement::First, now)
        .expect("enqueue_at")
        .is_empty());
    raised(0, "an empty batch");

    store
        .reposition(&[b.id], Placement::First, now)
        .expect("reposition");
    raised(1, "an item moved");
    store
        .reposition(&[b.id], Placement::First, now)
        .expect("reposition");
    raised(0, "an item already in place");

    // The runner's own writes.
    let claimant = Claimant::agent("runner");
    let claim = store
        .claim(&a.id, &claimant, Duration::minutes(1), now)
        .expect("claim")
        .outcome
        .granted()
        .cloned()
        .expect("granted");
    assert!(store
        .renew_claim(&claim, Duration::minutes(2), now)
        .expect("renew_claim")
        .is_applied());
    assert!(store
        .attach_run(&claim, "run-1", now)
        .expect("attach_run")
        .is_applied());
    let RunnerClaim::Granted(lease) = store
        .acquire_runner(&RunnerInfo::new("test"), Duration::minutes(1), now)
        .expect("acquire_runner")
    else {
        panic!("no runner is live");
    };
    assert!(store
        .heartbeat(&lease, Duration::minutes(1), &[], &[], now)
        .expect("heartbeat")
        .is_applied());
    raised(0, "a claim, its renewal, its run and the heartbeat");

    // Updates.
    let mut stored = store.get(&a.id).expect("get").expect("a");
    stored.payload = Value::from("edited");
    stored = store
        .update(&stored, now)
        .expect("update")
        .applied()
        .expect("applied");
    raised(0, "a payload changed");
    stored
        .park(ParkReason::Held { note: "x".into() }, now)
        .expect("park");
    stored = store
        .update(&stored, now)
        .expect("update")
        .applied()
        .expect("applied");
    raised(0, "an item parked");
    stored.park = None;
    store
        .update(&stored, now)
        .expect("update")
        .applied()
        .expect("applied");
    raised(1, "a park cleared");

    assert!(store.remove(&b.id).expect("remove"));
    raised(1, "an item removed");
    assert!(!store.remove(&b.id).expect("remove"));
    raised(0, "an item already gone");
    assert_eq!(
        store.remove_unchanged(&[], now).expect("remove_unchanged"),
        RemoveOutcome::Removed
    );
    raised(0, "nothing removed");
    let c = store.enqueue(new_item(), now).expect("enqueue");
    raised(1, "an item added");
    let removed = store
        .remove_unchanged(
            &[ItemRevision {
                id: c.id,
                revision: c.revision,
            }],
            now,
        )
        .expect("remove_unchanged");
    assert_eq!(removed, RemoveOutcome::Removed);
    raised(1, "an unchanged item removed");

    store
        .set_paused(Some(Pause::new("maintenance", now)), now)
        .expect("pause");
    raised(1, "a pause set");
    store.set_paused(None, now).expect("resume");
    raised(1, "a pause ended");
    store.set_paused(None, now).expect("resume");
    raised(0, "no pause to end");

    assert!(store.drop_holds(now).expect("drop_holds"));
    raised(1, "the runner asked to drop its holds");
    assert!(store.request_stop(now).expect("request_stop"));
    raised(0, "a stop asked for");
}

#[test]
fn the_in_memory_store_raises_its_wake_counter() {
    let counter = Arc::new(WakeCounter::new());
    let store = InMemoryQueueStore::new().with_wake(Arc::clone(&counter));
    raises_on_what_can_let_an_item_start(&store, &|| counter.wake_count().expect("count"));
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use super::*;
    use runkon_pool::SqliteWakeSignal;
    use runkon_queue::{SchemaStore, SqliteQueueStore};

    #[test]
    fn the_sqlite_store_raises_runkon_wake() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("queue.db");
        let conn = runkon_test_support::sql::file_shared(&path);
        let store = SqliteQueueStore::open_checked(conn).expect("open");
        store.migrate().expect("migrate");
        let signal = SqliteWakeSignal::open(&path).expect("open the signal");
        assert_eq!(signal.wake_count().expect("count"), 0);
        raises_on_what_can_let_an_item_start(&store, &|| signal.wake_count().expect("count"));
    }

    #[test]
    fn an_unmigrated_counter_reads_zero_and_writes_still_work() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("queue.db");
        let store = SqliteQueueStore::open(&path).expect("open");
        store.migrate().expect("migrate");
        // A database a build before the counter migrated: the table isn't there.
        rusqlite::Connection::open(&path)
            .expect("open")
            .execute_batch("DROP TABLE runkon_wake")
            .expect("drop the counter");
        store.enqueue(new_item(), Utc::now()).expect("enqueue");
        let signal = SqliteWakeSignal::open(&path).expect("open the signal");
        assert_eq!(signal.wake_count().expect("count"), 0);
    }
}
