//! What the change watcher reports, and what it doesn't.

use std::path::Path;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, Utc};
use runkon_ops::{ChangeWatcher, Changes, PoolOps, Topic};
use runkon_pool::{
    Fenced, Holder, InMemoryPoolStore, Place, PoolKey, PoolSpec, PoolStore, SchemaStore,
    SqlitePoolStore,
};
use runkon_test_support::FakeClock;

/// Two handles on the same pools: one to watch and one to change them. The directory, if
/// any, has the database.
struct Handles {
    watched: Arc<dyn PoolStore>,
    other: Arc<dyn PoolStore>,
    dir: Option<tempfile::TempDir>,
}

impl Handles {
    fn watcher(&self) -> ChangeWatcher {
        ChangeWatcher::new(PoolOps::new(Arc::clone(&self.watched)))
    }
}

fn specs() -> Vec<PoolSpec> {
    vec![PoolSpec::new("agent", 1), PoolSpec::new("merge:*", 1)]
}

fn in_memory() -> Handles {
    let watched = InMemoryPoolStore::new(specs()).expect("valid specs");
    let other = watched.reopen(specs()).expect("reopen");
    Handles {
        watched: Arc::new(watched),
        other: Arc::new(other),
        dir: None,
    }
}

fn open(path: &Path) -> SqlitePoolStore {
    SqlitePoolStore::open(path, specs()).expect("open")
}

/// Two connections to one file, as two processes have.
fn sqlite() -> Handles {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let path = dir.path().join("pools.db");
    let watched = open(&path);
    watched.migrate().expect("migrate");
    Handles {
        watched: Arc::new(watched),
        other: Arc::new(open(&path)),
        dir: Some(dir),
    }
}

/// Runs each case on every store.
macro_rules! on_every_store {
    ($($case:ident),* $(,)?) => {
        mod in_memory {
            $(#[test] fn $case() { super::$case(super::in_memory()); })*
        }
        mod sqlite {
            $(#[test] fn $case() { super::$case(super::sqlite()); })*
        }
    };
}

on_every_store!(
    the_first_poll_only_records,
    each_change_by_another_handle_is_reported_once,
    a_renewed_lease_is_not_reported,
    a_size_whose_time_limit_ran_out_is_reported_once,
    a_changed_label_is_reported,
);

fn now() -> DateTime<Utc> {
    FakeClock::new().now()
}

fn lease() -> Duration {
    Duration::minutes(5)
}

fn agent() -> PoolKey {
    PoolKey::new("agent")
}

fn take(store: &Arc<dyn PoolStore>, run: &str) -> Place {
    store
        .acquire(&agent(), &Holder::run(run, "step"), 0, lease(), now())
        .expect("acquire")
        .expect("a place is free")
}

/// Check that a poll at `at` reports the pools, and the next one nothing.
#[track_caller]
fn reported_once(watcher: &mut ChangeWatcher, at: DateTime<Utc>, what: &str) {
    assert_eq!(poll(watcher, at), [Topic::Pools], "{what}");
    assert_eq!(poll(watcher, at), [], "{what}, polled again");
}

#[track_caller]
fn poll(watcher: &mut ChangeWatcher, at: DateTime<Utc>) -> Vec<Topic> {
    watcher.poll(at).expect("poll").topics
}

fn the_first_poll_only_records(handles: Handles) {
    take(&handles.other, "r1");
    let mut watcher = handles.watcher();
    assert!(watcher.poll(now()).expect("poll").is_empty());
    assert!(watcher.poll(now()).expect("poll").is_empty());
    assert_eq!(watcher.every_topic().topics, [Topic::Pools]);
}

fn each_change_by_another_handle_is_reported_once(handles: Handles) {
    let mut watcher = handles.watcher();
    poll(&mut watcher, now());
    let store = &handles.other;

    let place = take(store, "r1");
    reported_once(&mut watcher, now(), "a place taken");

    let next = Holder::run("r2", "step");
    assert!(store.join(&agent(), &next, 0, now()).expect("join"));
    reported_once(&mut watcher, now(), "a new waiter");

    assert!(store.cancel_wait(&agent(), &next).expect("cancel_wait"));
    reported_once(&mut watcher, now(), "a waiter gone");

    let moved = store.transfer(&place, &next, lease(), now());
    let Fenced::Applied(place) = moved.expect("transfer") else {
        panic!("the place is still held");
    };
    reported_once(&mut watcher, now(), "a place transferred");

    assert!(store.release(&place).expect("release").is_applied());
    reported_once(&mut watcher, now(), "a place released");

    let merges = PoolKey::new("merge:*");
    store.set_capacity(&merges, 2, None, now()).expect("set");
    reported_once(&mut watcher, now(), "a size set");

    assert!(store.reset_capacity(&merges, now()).expect("reset"));
    reported_once(&mut watcher, now(), "a size reset");
}

fn a_renewed_lease_is_not_reported(handles: Handles) {
    let place = take(&handles.other, "r1");
    let mut watcher = handles.watcher();
    poll(&mut watcher, now());

    let later = now() + Duration::minutes(1);
    let renewed = handles.other.renew(&place, lease(), later).expect("renew");
    assert!(renewed.is_applied());
    assert_eq!(poll(&mut watcher, later), []);
}

fn a_size_whose_time_limit_ran_out_is_reported_once(handles: Handles) {
    let until = now() + Duration::hours(1);
    handles
        .other
        .set_capacity(&agent(), 2, Some(until), now())
        .expect("set");
    let mut watcher = handles.watcher();
    poll(&mut watcher, now());
    assert_eq!(poll(&mut watcher, until - Duration::seconds(1)), []);
    reported_once(&mut watcher, until, "a size that ran out");
}

fn a_changed_label_is_reported(handles: Handles) {
    take(&handles.other, "r1");
    let label = Arc::new(Mutex::new("Fix the cart"));
    let shown = Arc::clone(&label);
    let pools = PoolOps::new(Arc::clone(&handles.watched))
        .with_labels(move |_| Some(shown.lock().unwrap().to_string()));
    let mut watcher = ChangeWatcher::new(pools);
    poll(&mut watcher, now());

    *label.lock().unwrap() = "Fix the basket";
    reported_once(&mut watcher, now(), "a new label");
}

#[test]
fn a_failed_poll_keeps_the_last_reading() {
    let handles = sqlite();
    let path = handles.dir.as_ref().unwrap().path().join("pools.db");
    let conn = rusqlite::Connection::open(path).unwrap();
    let rename = |from: &str, to: &str| {
        conn.execute_batch(&format!("ALTER TABLE {from} RENAME TO {to}"))
            .unwrap();
    };
    let mut watcher = handles.watcher();
    poll(&mut watcher, now());

    let fail = |watcher: &mut ChangeWatcher| {
        rename("runkon_pool_places", "gone");
        let error = watcher.poll(now()).unwrap_err();
        assert_eq!(error.refusal(), None);
        rename("gone", "runkon_pool_places");
    };

    fail(&mut watcher);
    assert_eq!(poll(&mut watcher, now()), [], "nothing changed");

    take(&handles.other, "r1");
    fail(&mut watcher);
    reported_once(&mut watcher, now(), "a change before the failure");
}

#[test]
fn a_panic_in_the_label_hook_keeps_the_last_reading() {
    let handles = in_memory();
    take(&handles.other, "r1");
    let broken = Arc::new(Mutex::new(false));
    let is_broken = Arc::clone(&broken);
    let pools = PoolOps::new(Arc::clone(&handles.watched)).with_labels(move |_| {
        let broken = *is_broken.lock().unwrap();
        assert!(!broken, "the host's hook is broken");
        None
    });
    let mut watcher = ChangeWatcher::new(pools);
    poll(&mut watcher, now());

    let set = handles.other.set_capacity(&agent(), 2, None, now());
    set.expect("set");
    *broken.lock().unwrap() = true;
    let polled = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| watcher.poll(now())));
    assert!(polled.is_err());

    *broken.lock().unwrap() = false;
    reported_once(&mut watcher, now(), "a change before the panic");
}

#[test]
fn the_json_is_a_list_of_topics() {
    let json = serde_json::json!({ "topics": ["pools"] });
    let changes = in_memory().watcher().every_topic();
    assert_eq!(serde_json::to_value(&changes).unwrap(), json);
    assert_eq!(serde_json::from_value::<Changes>(json).unwrap(), changes);
    assert_eq!(Topic::Pools.to_string(), "pools");
    assert_eq!(serde_json::to_value(Topic::Pools).unwrap(), "pools");
}
