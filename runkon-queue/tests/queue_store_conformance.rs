//! The queue store conformance suite (`runkon_test_support::queue_store_conformance!`) run
//! against every backend: the backend contract in `runkon_queue::store`; and the runner
//! store suite (`runkon_test_support::runner_store_conformance!`), the contract in
//! `runkon_queue::runner_store`.

mod in_memory {
    use runkon_queue::InMemoryQueueStore;

    runkon_test_support::queue_store_conformance!(InMemoryQueueStore::new);
    runkon_test_support::runner_store_conformance!(InMemoryQueueStore::new);
}

// What `support/sqlite.rs` takes from the module that declares it.
#[cfg(feature = "sqlite")]
use runkon_queue::{SchemaStore, SqliteQueueStore, QUEUE_SCHEMA_VERSION};

#[cfg(feature = "sqlite")]
#[path = "support/sqlite.rs"]
mod support;

#[cfg(feature = "sqlite")]
mod sqlite {
    use std::sync::Arc;

    use runkon_queue::{QueueError, SqliteQueueStore};

    use crate::support::{in_memory, migrated, record_newer_version};

    /// A migrated in-memory database, opened as a host does.
    fn sqlite_store() -> SqliteQueueStore {
        migrated(&in_memory())
    }

    /// A store opened on a migrated database, which a newer build then records its version
    /// in; and the result of opening that database again the checked way.
    fn sqlite_newer_schema() -> (Result<SqliteQueueStore, QueueError>, SqliteQueueStore) {
        let conn = in_memory();
        let raw = migrated(&conn);
        record_newer_version(&conn.lock().expect("connection mutex"));
        (SqliteQueueStore::open_checked(Arc::clone(&conn)), raw)
    }

    runkon_test_support::queue_store_conformance!(
        sqlite_store,
        newer_schema: sqlite_newer_schema
    );
    runkon_test_support::runner_store_conformance!(sqlite_store);

    /// Both suites on a database that 0.20.0-alpha made and this build migrated.
    mod from_0_20_0_alpha {
        use std::sync::Arc;

        use runkon_queue::{SchemaStore, SqliteQueueStore};

        use crate::support::in_memory;

        fn upgraded_store() -> SqliteQueueStore {
            let conn = in_memory();
            conn.lock()
                .expect("connection mutex")
                .execute_batch(include_str!("support/queue_schema_v7.sql"))
                .expect("create the version 7 tables");
            let store = SqliteQueueStore::open_checked(Arc::clone(&conn)).expect("open_checked");
            let before = store.schema_version().expect("schema_version");
            assert_eq!(before.stored, Some(7));
            store.migrate().expect("migrate");
            assert!(store.schema_version().expect("version").is_current());
            store
        }

        runkon_test_support::queue_store_conformance!(upgraded_store);
        runkon_test_support::runner_store_conformance!(upgraded_store);
    }

    /// Both suites on a database that 0.25.0-alpha made and this build migrated: version
    /// 11, before the send-backs.
    mod from_0_25_0_alpha {
        use std::sync::Arc;

        use runkon_queue::{SchemaStore, SqliteQueueStore};

        use crate::support::in_memory;

        fn upgraded_store() -> SqliteQueueStore {
            let conn = in_memory();
            conn.lock()
                .expect("connection mutex")
                .execute_batch(include_str!("support/queue_schema_v11.sql"))
                .expect("create the version 11 tables");
            let store = SqliteQueueStore::open_checked(Arc::clone(&conn)).expect("open_checked");
            let before = store.schema_version().expect("schema_version");
            assert_eq!(before.stored, Some(11));
            store.migrate().expect("migrate");
            assert!(store.schema_version().expect("version").is_current());
            store
        }

        runkon_test_support::queue_store_conformance!(upgraded_store);
        runkon_test_support::runner_store_conformance!(upgraded_store);
    }

    /// A reader with its own connection to the runner's database file sees which item the host
    /// holds and why, and sees it go.
    #[test]
    fn start_holds_are_read_on_another_connection() {
        use chrono::Duration;
        use runkon_queue::{ItemId, RunnerClaim, RunnerInfo, RunnerStore, SchemaStore, StartHold};

        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("queue.db");
        let runner = SqliteQueueStore::open(&path).expect("open");
        runner.migrate().expect("migrate");
        let reader = SqliteQueueStore::open(&path).expect("open");
        let now = runkon_test_support::FakeClock::new().now();
        let ttl = Duration::seconds(60);
        let claim = runner.acquire_runner(&RunnerInfo::new("host"), ttl, now);
        let Ok(RunnerClaim::Granted(lease)) = claim else {
            panic!("expected a grant, got {claim:?}");
        };
        let read = || {
            let record = reader.runner().expect("runner").expect("a record");
            record.start_holds_at(now).to_vec()
        };

        let held = vec![StartHold {
            item: ItemId::new(),
            phase: "run".into(),
            reason: "a merge is going on".into(),
        }];
        for start_holds in [held, Vec::new()] {
            assert!(runner
                .heartbeat(&lease, ttl, &[], &start_holds, now)
                .expect("heartbeat")
                .is_applied());
            assert_eq!(read(), start_holds);
        }
    }

    /// Two runners on one database file, each with its own connection: the second is
    /// refused while the first is live, because both read the one runner row.
    #[test]
    fn a_second_runner_on_another_connection_is_refused() {
        use chrono::Duration;
        use runkon_queue::{RunnerClaim, RunnerInfo, RunnerStore, SchemaStore};

        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("queue.db");
        let first = SqliteQueueStore::open(&path).expect("open");
        first.migrate().expect("migrate");
        let second = SqliteQueueStore::open(&path).expect("open");
        let now = runkon_test_support::FakeClock::new().now();
        let a = RunnerInfo {
            id: "a".into(),
            label: "host-a".into(),
        };
        let b = RunnerInfo {
            id: "b".into(),
            label: "host-b".into(),
        };
        assert!(matches!(
            first.acquire_runner(&a, Duration::seconds(60), now),
            Ok(RunnerClaim::Granted(_))
        ));
        match second.acquire_runner(&b, Duration::seconds(60), now) {
            Ok(RunnerClaim::Held(record)) => assert_eq!(record.runner_id, "a"),
            other => panic!("expected the second runner to be refused: {other:?}"),
        }
    }

    /// A remembered result is in the database, so it is there when the file is opened again.
    #[test]
    fn a_remembered_result_is_kept_when_the_file_is_reopened() {
        use runkon_queue::{QueueStore, RememberedOutcome, RememberedResult, SchemaStore};

        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("queue.db");
        let result = RememberedResult {
            subject: "ticket-1".into(),
            phase: "check".into(),
            fingerprint: "v1".into(),
            outcome: RememberedOutcome::Advance {
                note: Some("read the body".into()),
            },
            run_id: Some("run-1".into()),
            recorded_at: runkon_test_support::FakeClock::new().now(),
        };
        {
            let store = SqliteQueueStore::open(&path).expect("open");
            store.migrate().expect("migrate");
            store.remember(&result).expect("remember");
        }
        let store = SqliteQueueStore::open(&path).expect("reopen");
        let stored = store.remembered("ticket-1", &"check".into());
        assert_eq!(stored.expect("remembered"), Some(result));
    }

    /// Two stores on one database file, each with its own connection: concurrent `claim`s
    /// on one item through both grant exactly one, because each runs in a
    /// `BEGIN IMMEDIATE` transaction.
    #[test]
    fn two_connections_grant_one_claim() {
        use chrono::Duration;
        use runkon_queue::{Claimant, NewItem, QueueStore, SchemaStore};

        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("queue.db");
        let first = SqliteQueueStore::open(&path).expect("open");
        first.migrate().expect("migrate");
        let stores = [
            Arc::new(first),
            Arc::new(SqliteQueueStore::open(&path).expect("open")),
        ];
        let now = runkon_test_support::FakeClock::new().now();
        let item = stores[0]
            .enqueue(
                NewItem::new(serde_json::json!({ "n": 1 }), vec!["run".into()]),
                now,
            )
            .expect("enqueue");

        let handles: Vec<_> = (0..8)
            .map(|i| {
                let store = Arc::clone(&stores[i % 2]);
                let id = item.id;
                std::thread::spawn(move || {
                    store
                        .claim(
                            &id,
                            &Claimant::agent(format!("runner-{i}")),
                            Duration::seconds(60),
                            now,
                        )
                        .expect("claim")
                })
            })
            .collect();
        let granted = handles
            .into_iter()
            .map(|h| h.join().expect("claim thread"))
            .filter(|claimed| claimed.granted().is_some())
            .count();
        assert_eq!(granted, 1);
        let stored = stores[1].get(&item.id).expect("get").expect("stored");
        assert_eq!(stored.claim_generation, 1);
    }

    /// Two stores on one database file, each with its own connection: concurrent enqueues
    /// with one unique key through both store one item, and every call returns it.
    #[test]
    fn two_connections_store_one_item_per_key() {
        use runkon_queue::{NewItem, QueueStore, SchemaStore, StoredItem};

        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("queue.db");
        let first = SqliteQueueStore::open(&path).expect("open");
        first.migrate().expect("migrate");
        let stores = [first, SqliteQueueStore::open(&path).expect("open")];
        let now = runkon_test_support::FakeClock::new().now();

        for round in 1..=10 {
            let key = format!("ticket-{round}");
            let barrier = std::sync::Barrier::new(8);
            let (key, barrier) = (&key, &barrier);
            let returned: Vec<StoredItem> = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..8)
                    .map(|i| {
                        let store = &stores[i % 2];
                        scope.spawn(move || {
                            let item =
                                NewItem::new(serde_json::json!({ "n": i }), vec!["run".into()])
                                    .with_unique_key(key);
                            barrier.wait();
                            store.enqueue(item, now).expect("enqueue")
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| h.join().expect("enqueue thread"))
                    .collect()
            });
            assert!(returned.iter().all(|item| *item == returned[0]));
            assert_eq!(stores[1].list().expect("list").len(), round);
        }
    }

    /// A claim on one connection racing a `remove_unchanged` on another leaves either a
    /// claimed item that is still there, with the rest of the batch, or no item.
    #[test]
    fn a_claim_on_another_connection_races_remove_unchanged() {
        use chrono::Duration;
        use runkon_queue::{
            Claimant, ItemRevision, NewItem, QueueStore, RemoveBlocked, RemoveOutcome, SchemaStore,
        };

        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("queue.db");
        let remover = SqliteQueueStore::open(&path).expect("open");
        remover.migrate().expect("migrate");
        let runner = SqliteQueueStore::open(&path).expect("open");
        let now = runkon_test_support::FakeClock::new().now();

        for _ in 0..25 {
            let given: Vec<ItemRevision> = (0..3)
                .map(|n| {
                    let item = NewItem::new(serde_json::json!({ "n": n }), vec!["run".into()]);
                    ItemRevision::of(&remover.enqueue(item, now).expect("enqueue"))
                })
                .collect();
            let target = given[2].id;
            let barrier = std::sync::Barrier::new(2);
            let (claimed, outcome) = std::thread::scope(|scope| {
                let claiming = scope.spawn(|| {
                    barrier.wait();
                    runner.claim(
                        &target,
                        &Claimant::agent("runner"),
                        Duration::seconds(60),
                        now,
                    )
                });
                barrier.wait();
                let outcome = remover.remove_unchanged(&given, now);
                (claiming.join().expect("claim thread"), outcome)
            });
            let outcome = outcome.expect("remove_unchanged");
            match claimed {
                Ok(claimed) => {
                    assert!(claimed.granted().is_some());
                    let blocks = outcome.blocks();
                    assert_eq!(blocks.len(), 1, "{blocks:?}");
                    assert_eq!(blocks[0].item, target);
                    assert!(matches!(blocks[0].why, RemoveBlocked::Claimed { .. }));
                    for item in &given {
                        assert!(remover.remove(&item.id).expect("remove"), "still there");
                    }
                }
                Err(QueueError::NotFound(missing)) => {
                    assert_eq!(missing, target);
                    assert_eq!(outcome, RemoveOutcome::Removed);
                    assert!(runner.list().expect("list").is_empty());
                }
                Err(other) => panic!("claim: {other}"),
            }
        }
    }

    /// A claim on one connection racing a `BeforeUnstarted` move on another gives one order
    /// or the other, the one that fits the claim the move saw, and the claim is kept.
    #[test]
    fn a_claim_on_another_connection_races_before_unstarted() {
        use runkon_queue::SchemaStore;

        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("queue.db");
        let mover = SqliteQueueStore::open(&path).expect("open");
        mover.migrate().expect("migrate");
        let runner = SqliteQueueStore::open(&path).expect("open");
        let now = runkon_test_support::FakeClock::new().now();

        runkon_test_support::queue_claim_races_before_unstarted!(&mover, &runner, 25, now);
    }
}

/// A `reposition` on one connection is seen whole or not at all from others: while one
/// store moves a block to the front and back (renumbering the queue the first time),
/// another connection's `list` only ever sees the old order or the new one, and a third's
/// fenced `update`s of a moved item apply or are stale, never fail. Each `reposition` is
/// one `BEGIN IMMEDIATE` transaction.
#[cfg(feature = "sqlite")]
#[test]
fn a_reposition_is_seen_whole_or_not_at_all_from_another_connection() {
    use runkon_queue::{ItemId, NewItem, Placement, QueueStore, SchemaStore, SqliteQueueStore};

    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("queue.db");
    let mover = SqliteQueueStore::open(&path).expect("open");
    mover.migrate().expect("migrate");
    let reader = SqliteQueueStore::open(&path).expect("open");
    let writer = SqliteQueueStore::open(&path).expect("open");
    let now = runkon_test_support::FakeClock::new().now();

    // Consecutive positions, so the first move has no room and renumbers every item.
    let ids: Vec<ItemId> = (0..6)
        .map(|_| {
            mover
                .enqueue(
                    NewItem::new(serde_json::json!({ "n": 1 }), vec!["run".into()]),
                    now,
                )
                .expect("enqueue")
                .id
        })
        .collect();
    let old = ids.clone();
    let new: Vec<ItemId> = [ids[4], ids[5], ids[0], ids[1], ids[2], ids[3]].to_vec();
    let block = [ids[4], ids[5]];
    let order = |store: &SqliteQueueStore| -> Vec<ItemId> {
        store
            .list()
            .expect("list")
            .into_iter()
            .map(|i| i.id)
            .collect()
    };

    std::thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..25 {
                let moved = mover
                    .reposition(&block, Placement::First, now)
                    .expect("reposition first");
                assert!(moved.iter().all(|i| i.position >= 0));
                mover
                    .reposition(&block, Placement::Last, now)
                    .expect("reposition last");
            }
        });
        scope.spawn(|| {
            for _ in 0..100 {
                let seen = order(&reader);
                assert!(seen == old || seen == new, "a partial move: {seen:?}");
            }
        });
        scope.spawn(|| {
            for _ in 0..50 {
                let item = writer.get(&ids[4]).expect("get").expect("stored");
                // Applied or stale, never an error; an applied update writes the position
                // it read, so the order stays whole.
                let _ = writer.update(&item, now).expect("update");
            }
        });
    });
    assert_eq!(order(&reader), old, "the block ends where it started");
}
