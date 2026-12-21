//! The SQLite wake counter: the table, which pool writes raise it, and reading it without
//! the write lock.
#![cfg(feature = "sqlite")]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration as StdDuration, Instant};

use chrono::{Duration, Utc};
use runkon_pool::{
    create_wake_table, raise_wake, Holder, PoolKey, PoolSpec, PoolStore, SchemaStore,
    SqlitePoolStore, SqliteWakeSignal, WakeSignal,
};
use rusqlite::Connection;

fn specs() -> Vec<PoolSpec> {
    vec![PoolSpec::new("agent", 1)]
}

fn database(dir: &tempfile::TempDir) -> PathBuf {
    let path = dir.path().join("pools.db");
    SqlitePoolStore::open(&path, specs())
        .unwrap()
        .migrate()
        .unwrap();
    path
}

fn count(path: &Path) -> u64 {
    SqliteWakeSignal::open(path).unwrap().wake_count().unwrap()
}

#[test]
fn raise_wake_does_nothing_without_the_table() {
    let conn = Connection::open_in_memory().unwrap();
    raise_wake(&conn).unwrap();
    let signal = SqliteWakeSignal::open_checked(Arc::new(Mutex::new(conn))).unwrap();
    assert_eq!(signal.wake_count().unwrap(), 0);
}

#[test]
fn create_wake_table_is_idempotent_and_starts_at_zero() {
    let conn = Connection::open_in_memory().unwrap();
    create_wake_table(&conn).unwrap();
    raise_wake(&conn).unwrap();
    create_wake_table(&conn).unwrap();
    let rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM runkon_wake", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 1);
    let signal = SqliteWakeSignal::open_checked(Arc::new(Mutex::new(conn))).unwrap();
    assert_eq!(signal.wake_count().unwrap(), 1);
}

#[test]
fn migrate_creates_the_counter_at_zero_and_keeps_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = database(&dir);
    assert_eq!(count(&path), 0);
    let store = SqlitePoolStore::open(&path, specs()).unwrap();
    store
        .set_capacity(&PoolKey::new("agent"), 2, None, Utc::now())
        .unwrap();
    store.migrate().unwrap();
    assert_eq!(count(&path), 1, "a second migrate keeps the count");
}

#[test]
fn pool_writes_raise_the_counter_only_when_they_change_a_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = database(&dir);
    let store = SqlitePoolStore::open(&path, specs()).unwrap();
    let agent = PoolKey::new("agent");
    let now = Utc::now();
    let lease = Duration::minutes(1);

    let place = store
        .acquire(&agent, &Holder::run("r1", "s"), 0, lease, now)
        .unwrap()
        .unwrap();
    assert!(store
        .acquire(&agent, &Holder::run("r2", "s"), 1, lease, now)
        .unwrap()
        .is_none());
    assert!(store.renew(&place, lease, now).unwrap().is_applied());
    store.status(now).unwrap();
    store.grantable(&agent, now).unwrap();
    assert!(store.reap_expired(now).unwrap().is_empty());
    assert_eq!(
        count(&path),
        0,
        "acquire, renew, status, grantable and an empty reap don't raise"
    );

    assert!(store.release(&place).unwrap().is_applied());
    assert_eq!(count(&path), 1);
    assert!(store.release(&place).unwrap().is_stale());
    assert_eq!(count(&path), 1, "a stale release doesn't raise");

    store
        .acquire(&agent, &Holder::run("r2", "s"), 1, lease, now)
        .unwrap()
        .unwrap();
    assert_eq!(
        store.reap_expired(now + Duration::hours(1)).unwrap().len(),
        1
    );
    assert_eq!(count(&path), 2);

    store.set_capacity(&agent, 3, None, now).unwrap();
    assert_eq!(count(&path), 3);
    assert!(store.reset_capacity(&agent, now).unwrap());
    assert_eq!(count(&path), 4);
    assert!(!store.reset_capacity(&agent, now).unwrap());
    assert_eq!(count(&path), 4, "a reset with no override doesn't raise");
}

#[test]
fn reading_takes_no_write_lock_and_sees_only_committed_raises() {
    let dir = tempfile::tempdir().unwrap();
    let path = database(&dir);
    let signal = SqliteWakeSignal::open(&path).unwrap();

    let writer = Connection::open(&path).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    raise_wake(&writer).unwrap();
    // The writer holds the write lock with an uncommitted raise: the read neither waits
    // for it nor sees it.
    let started = Instant::now();
    assert_eq!(signal.wake_count().unwrap(), 0);
    assert!(started.elapsed() < StdDuration::from_secs(2));
    writer.execute_batch("COMMIT").unwrap();
    assert_eq!(signal.wake_count().unwrap(), 1);
}

#[test]
fn a_raise_is_kept_across_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = database(&dir);
    {
        let conn = Connection::open(&path).unwrap();
        raise_wake(&conn).unwrap();
    }
    assert_eq!(count(&path), 1);
}

/// Measures what a reader polling the counter costs a writer: `release` and `acquire` on a
/// file database, with no reader and then with a `SqliteWakeSignal` on its own connection
/// reading in a tight loop. Run it with `--ignored --nocapture` and compare the rates.
#[test]
#[ignore = "a measurement for the PR, not a check"]
fn measure_write_rate_with_and_without_a_reader() {
    const WRITES: usize = 2_000;

    fn writes_per_second(path: &Path) -> f64 {
        let store = SqlitePoolStore::open(path, specs()).unwrap();
        let agent = PoolKey::new("agent");
        let started = Instant::now();
        for i in 0..WRITES {
            let place = store
                .acquire(
                    &agent,
                    &Holder::run(format!("r{i}"), "s"),
                    0,
                    Duration::minutes(1),
                    Utc::now(),
                )
                .unwrap()
                .unwrap();
            assert!(store.release(&place).unwrap().is_applied());
        }
        (WRITES * 2) as f64 / started.elapsed().as_secs_f64()
    }

    let dir = tempfile::tempdir().unwrap();
    let path = database(&dir);
    let alone = writes_per_second(&path);

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reads = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let reader = {
        let (path, stop, reads) = (path.clone(), stop.clone(), reads.clone());
        std::thread::spawn(move || {
            let signal = SqliteWakeSignal::open(&path).unwrap();
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                signal.wake_count().unwrap();
                reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        })
    };
    let beside = writes_per_second(&path);
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    reader.join().unwrap();

    println!(
        "writes/s with no reader: {alone:.0}; with a reader in a tight loop: {beside:.0} \
         ({} reads); the runner reads 4 times a second",
        reads.load(std::sync::atomic::Ordering::Relaxed)
    );
}
