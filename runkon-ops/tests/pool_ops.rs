//! Every pool operation and every refusal, with the same cases on each store.

use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use runkon_ops::{
    HolderView, IdKind, OpError, PoolOps, PoolView, Refusal, RefusalCode, SetCapacity,
};
use runkon_pool::{
    Holder, InMemoryPoolStore, LiveCapacity, Place, PoolCapacity, PoolKey, PoolSize, PoolSpec,
    PoolStatus, PoolStore, SchemaStore, SqlitePoolStore,
};
use runkon_test_support::FakeClock;

/// Opens a fresh store with these default sizes.
type Open = fn(&[(&str, u32)]) -> Arc<dyn PoolStore>;

fn specs(sizes: &[(&str, u32)]) -> Vec<PoolSpec> {
    sizes.iter().map(|(k, c)| PoolSpec::new(*k, *c)).collect()
}

fn open_in_memory(sizes: &[(&str, u32)]) -> Arc<dyn PoolStore> {
    Arc::new(InMemoryPoolStore::new(specs(sizes)).expect("valid specs"))
}

/// A store on a SQLite database that was never migrated.
fn unmigrated_sqlite(sizes: &[(&str, u32)]) -> SqlitePoolStore {
    let conn = runkon_test_support::sql::memory_shared();
    SqlitePoolStore::open_checked(conn, specs(sizes)).expect("open_checked")
}

fn open_sqlite(sizes: &[(&str, u32)]) -> Arc<dyn PoolStore> {
    let store = unmigrated_sqlite(sizes);
    store.migrate().expect("migrate");
    Arc::new(store)
}

/// Opens a fresh store with these specs.
type OpenSpecs = fn(Vec<PoolSpec>) -> Arc<dyn PoolStore>;

fn open_in_memory_specs(specs: Vec<PoolSpec>) -> Arc<dyn PoolStore> {
    Arc::new(InMemoryPoolStore::new(specs).expect("valid specs"))
}

fn open_sqlite_specs(specs: Vec<PoolSpec>) -> Arc<dyn PoolStore> {
    let conn = runkon_test_support::sql::memory_shared();
    let store = SqlitePoolStore::open_checked(conn, specs).expect("open_checked");
    store.migrate().expect("migrate");
    Arc::new(store)
}

/// The cases that need specs other than sizes, on every store.
mod unlimited_pools {
    #[test]
    fn in_memory() {
        super::an_unlimited_pool_is_shown_and_its_size_is_refused(super::open_in_memory_specs);
    }

    #[test]
    fn sqlite() {
        super::an_unlimited_pool_is_shown_and_its_size_is_refused(super::open_sqlite_specs);
    }
}

fn an_unlimited_pool_is_shown_and_its_size_is_refused(open: OpenSpecs) {
    let store = open(vec![
        PoolSpec::new("agent", 1),
        PoolSpec::new("ci", 0).external(),
        PoolSpec::new("net:*", 0).unlimited(),
    ]);
    hold(&store, "ci", "r1");
    hold(&store, "ci", "r2");
    hold(&store, "net:a", "r3");
    let pools = PoolOps::new(Arc::clone(&store));

    let kinds: Vec<(String, Option<u32>, bool, bool, usize)> = pools
        .list(now())
        .unwrap()
        .into_iter()
        .map(|p| {
            let key = p.key.to_string();
            let size = &p.size;
            let kinds = (size.limit(), size.is_unlimited(), size.is_external());
            (key, kinds.0, kinds.1, kinds.2, p.holders.len())
        })
        .collect();
    let kind =
        |key: &str, capacity: Option<u32>, unlimited: bool, external: bool, holders: usize| {
            (key.to_string(), capacity, unlimited, external, holders)
        };
    assert_eq!(
        kinds,
        [
            kind("agent", Some(1), false, false, 0),
            kind("ci", None, true, true, 2),
            kind("net:*", None, true, false, 0),
            kind("net:a", None, true, false, 1),
        ]
    );
    let ci = pools.get("ci", now()).unwrap();
    assert_eq!(ci.size, PoolCapacity::External, "no default or live size");
    assert_eq!(holder_ids(&ci.holders), ["r1", "r2"]);

    for id in ["ci", "net:*", "net:a", "net:b"] {
        let refusal = refused(&store, RefusalCode::PoolUnlimited, id, || {
            pools.set_capacity(id, &places(3), now())
        });
        assert!(
            refusal.message.contains("is unlimited"),
            "{}",
            refusal.message
        );
        refused(&store, RefusalCode::PoolUnlimited, id, || {
            pools.reset_capacity(id, now())
        });
    }
}

/// The cases of each kind of size, on every store.
mod sizes_of_each_kind {
    #[test]
    fn in_memory() {
        super::a_view_writes_its_size_and_the_old_fields_for_each_kind(super::open_in_memory_specs);
        super::zero_places_not_configured_and_unlimited_are_three_sizes(
            super::open_in_memory_specs,
        );
    }

    #[test]
    fn sqlite() {
        super::a_view_writes_its_size_and_the_old_fields_for_each_kind(super::open_sqlite_specs);
        super::zero_places_not_configured_and_unlimited_are_three_sizes(super::open_sqlite_specs);
    }
}

/// A store with a pool of each kind: `agent` limited by its default, `live` and `timed`
/// limited by a size set live (without and with an end), `lane` sized live only, `net:a`
/// unlimited, `ci` external and `gone` in use with nothing that sizes it.
fn a_pool_of_each_kind(open: OpenSpecs) -> (Arc<dyn PoolStore>, DateTime<Utc>) {
    let store = open(vec![
        PoolSpec::new("agent", 2),
        PoolSpec::new("live", 2),
        PoolSpec::new("timed", 2),
        PoolSpec::new("ci", 0).external(),
        PoolSpec::new("net:*", 0).unlimited(),
    ]);
    let until = now() + Duration::hours(1);
    let set = |key: &str, places, until| {
        store
            .set_capacity(&PoolKey::new(key), places, until, now())
            .expect("set_capacity");
    };
    set("live", 1, None);
    set("timed", 3, Some(until));
    set("lane", 4, None);
    set("gone", 1, None);
    hold(&store, "gone", "r1");
    assert!(store.reset_capacity(&PoolKey::new("gone"), now()).unwrap());
    hold(&store, "net:a", "r2");
    (store, until)
}

fn a_view_writes_its_size_and_the_old_fields_for_each_kind(open: OpenSpecs) {
    let (store, until) = a_pool_of_each_kind(open);
    let pools = PoolOps::new(store);
    let until_text = "2031-01-01T01:00:00Z";
    assert_eq!(serde_json::to_value(until).unwrap(), until_text);
    let old = [
        "capacity",
        "unlimited",
        "external",
        "default_capacity",
        "override_capacity",
        "override_until",
    ];
    use serde_json::{json, Value};
    for (id, size, before) in [
        (
            "agent",
            json!({"kind": "limited", "places": 2, "default": 2, "live": null}),
            [
                json!(2),
                json!(false),
                json!(false),
                json!(2),
                Value::Null,
                Value::Null,
            ],
        ),
        (
            "live",
            json!({"kind": "limited", "places": 1, "default": 2,
                   "live": {"places": 1, "until": null}}),
            [
                json!(1),
                json!(false),
                json!(false),
                json!(2),
                json!(1),
                Value::Null,
            ],
        ),
        (
            "timed",
            json!({"kind": "limited", "places": 3, "default": 2,
                   "live": {"places": 3, "until": until_text}}),
            [
                json!(3),
                json!(false),
                json!(false),
                json!(2),
                json!(3),
                json!(until_text),
            ],
        ),
        (
            "lane",
            json!({"kind": "limited", "places": 4, "default": null,
                   "live": {"places": 4, "until": null}}),
            [
                json!(4),
                json!(false),
                json!(false),
                Value::Null,
                json!(4),
                Value::Null,
            ],
        ),
        (
            "net:a",
            json!({"kind": "unlimited"}),
            [
                Value::Null,
                json!(true),
                json!(false),
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ),
        (
            "ci",
            json!({"kind": "external"}),
            [
                Value::Null,
                json!(true),
                json!(true),
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ),
        (
            "gone",
            json!({"kind": "not_configured"}),
            [
                json!(0),
                json!(false),
                json!(false),
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ),
    ] {
        let view = pools.get(id, now()).unwrap();
        let written = serde_json::to_value(&view).unwrap();
        assert_eq!(written["size"], size, "{id}");
        let fields: Vec<Value> = old.iter().map(|name| written[*name].clone()).collect();
        assert_eq!(fields, before, "{id}: the old fields keep their values");
        for name in old {
            assert!(written.get(name).is_some(), "{id}.{name} is written");
        }
        let read: PoolView = serde_json::from_value(written).unwrap();
        assert_eq!(read, view, "{id}");
    }
}

fn zero_places_not_configured_and_unlimited_are_three_sizes(open: OpenSpecs) {
    let (store, _) = a_pool_of_each_kind(open);
    store
        .set_capacity(&PoolKey::new("agent"), 0, None, now())
        .unwrap();
    let pools = PoolOps::new(store);
    let size = |id: &str| pools.get(id, now()).unwrap().size;
    let zero = PoolCapacity::Limited {
        places: 0,
        default: Some(2),
        live: Some(LiveCapacity {
            places: 0,
            until: None,
        }),
    };
    assert_eq!(size("agent"), zero);
    assert_eq!(size("gone"), PoolCapacity::NotConfigured);
    assert_eq!(size("net:a"), PoolCapacity::Unlimited);
    let sizes = [size("agent"), size("gone"), size("net:a")];
    assert!(
        sizes[0] != sizes[1] && sizes[1] != sizes[2] && sizes[0] != sizes[2],
        "{sizes:?}"
    );
}

/// Runs each case on every store.
macro_rules! on_every_store {
    ($($case:ident),* $(,)?) => {
        mod in_memory {
            $(#[test] fn $case() { super::$case(super::open_in_memory); })*
        }
        mod sqlite {
            $(#[test] fn $case() { super::$case(super::open_sqlite); })*
        }
    };
}

on_every_store!(
    list_has_each_pool_key_and_pattern_once,
    get_shows_a_pool_in_use,
    get_shows_an_idle_key,
    a_pattern_works_with_no_pool_in_use,
    setting_a_pattern_returns_every_pool_it_sizes,
    setting_an_idle_pool_gives_it_a_size_of_its_own,
    a_pool_in_use_that_nothing_sizes_is_known,
    lowering_a_capacity_keeps_the_holders,
    a_capacity_of_zero_holds_the_pool,
    a_size_with_an_end_is_shown_until_it_passes,
    setting_again_replaces_the_end,
    reset_says_whether_there_was_an_override,
    resetting_a_key_with_no_default_shows_the_pools_it_sized,
    an_invalid_pool_id_is_refused,
    an_unknown_pool_is_refused,
    an_end_that_is_not_after_now_is_refused,
    a_capacity_over_the_limit_is_refused,
    refusals_are_checked_in_order,
    since_stays_through_a_renewal_and_is_new_after_a_transfer,
    labels_come_from_the_host_or_are_the_kind_and_id,
    a_process_is_shown_with_its_kind_and_label,
);

fn now() -> DateTime<Utc> {
    FakeClock::new().now()
}

fn lease() -> Duration {
    Duration::minutes(5)
}

fn take(
    store: &Arc<dyn PoolStore>,
    pool: &str,
    holder: &Holder,
    at: DateTime<Utc>,
) -> Option<Place> {
    store
        .acquire(&PoolKey::new(pool), holder, 0, lease(), at)
        .expect("acquire")
}

/// A run takes a place in `pool`, which must have one free.
fn hold(store: &Arc<dyn PoolStore>, pool: &str, run: &str) -> Place {
    take(store, pool, &Holder::run(run, "step"), now()).expect("a place is free")
}

fn places(capacity: u32) -> SetCapacity {
    SetCapacity {
        capacity,
        until: None,
    }
}

fn keys(pools: &[PoolView]) -> Vec<&str> {
    pools.iter().map(|p| p.key.as_str()).collect()
}

fn holder_ids(holders: &[HolderView]) -> Vec<&str> {
    holders.iter().map(|h| h.holder.id()).collect()
}

/// The key `pool` gets its size from.
fn sized_by(pool: &PoolView) -> Option<&str> {
    pool.sized_by.as_ref().map(|by| by.key.as_str())
}

/// The capacity in force, the default and the override.
fn sizes(pool: &PoolView) -> (u32, Option<u32>, Option<u32>) {
    let capacity = pool.size.limit().expect("a limited pool");
    let live = pool.size.live().map(|l| l.places);
    (capacity, pool.size.default(), live)
}

fn state(store: &Arc<dyn PoolStore>) -> (Vec<PoolStatus>, Vec<PoolSize>) {
    (
        store.status(now()).expect("status"),
        store.sizes(now()).expect("sizes"),
    )
}

/// Check that `call` is refused with `code`, names `id` and changes nothing.
#[track_caller]
fn refused<T: std::fmt::Debug>(
    store: &Arc<dyn PoolStore>,
    code: RefusalCode,
    id: &str,
    call: impl FnOnce() -> Result<T, OpError>,
) -> Refusal {
    let before = state(store);
    let refusal = match call() {
        Err(OpError::Refused(refusal)) => refusal,
        other => panic!("{id:?}: expected {code}, got {other:?}"),
    };
    assert_eq!(refusal.code, code, "{id:?}");
    assert!(!refusal.message.is_empty());
    let ids: Vec<(IdKind, &str)> = refusal
        .ids
        .iter()
        .map(|about| (about.kind, about.id.as_str()))
        .collect();
    assert_eq!(ids, [(IdKind::Pool, id)]);
    assert_eq!(state(store), before, "a refusal changes nothing");
    refusal
}

fn list_has_each_pool_key_and_pattern_once(open: Open) {
    let store = open(&[("agent", 2), ("check", 1), ("merge:*", 1)]);
    hold(&store, "agent", "r1");
    hold(&store, "merge:shop/main", "r2");
    let pools = PoolOps::new(store);

    let list = pools.list(now()).unwrap();
    assert_eq!(
        keys(&list),
        ["agent", "check", "merge:*", "merge:shop/main"]
    );
    let patterns: Vec<bool> = list.iter().map(|p| p.is_pattern).collect();
    assert_eq!(patterns, [false, false, true, false]);
    let held: Vec<usize> = list.iter().map(|p| p.holders.len()).collect();
    assert_eq!(held, [1, 0, 0, 1], "a pattern has no holders itself");
    assert_eq!(list[3].id.as_str(), "merge:shop~2Fmain");
    for pool in &list {
        assert_eq!(pools.get(pool.id.as_str(), now()).unwrap(), *pool);
    }
}

fn get_shows_a_pool_in_use(open: Open) {
    let store = open(&[("merge:*", 1)]);
    hold(&store, "merge:shop/main", "r1");
    let later = now() + Duration::seconds(30);
    let waiter = Holder::queue_item("i1", "finish");
    assert!(take(&store, "merge:shop/main", &waiter, later).is_none());

    let view = PoolOps::new(store).get("merge:shop~2Fmain", later).unwrap();
    assert_eq!(
        serde_json::to_value(&view).unwrap(),
        serde_json::json!({
            "id": "merge:shop~2Fmain",
            "key": "merge:shop/main",
            "is_pattern": false,
            "size": { "kind": "limited", "places": 1, "default": 1, "live": null },
            "capacity": 1,
            "unlimited": false,
            "external": false,
            "default_capacity": 1,
            "override_capacity": null,
            "override_until": null,
            "sized_by": { "id": "merge:*", "key": "merge:*" },
            "holders": [{
                "holder": { "kind": "run", "run_id": "r1", "step": "step" },
                "label": "run r1",
                "since": "2031-01-01T00:00:00Z",
            }],
            "waiters": [{
                "holder": { "kind": "queue_item", "item_id": "i1", "phase": "finish" },
                "label": "queue_item i1",
                "since": "2031-01-01T00:00:30Z",
            }],
        })
    );
    let read: PoolView = serde_json::from_value(serde_json::to_value(&view).unwrap()).unwrap();
    assert_eq!(read, view);
}

fn get_shows_an_idle_key(open: Open) {
    let pools = PoolOps::new(open(&[("agent", 2)]));
    let view = pools.get("agent", now()).unwrap();
    assert_eq!(sizes(&view), (2, Some(2), None));
    assert_eq!(sized_by(&view), Some("agent"));
    assert!(!view.is_pattern);
    assert!(view.holders.is_empty() && view.waiters.is_empty());
}

fn a_pattern_works_with_no_pool_in_use(open: Open) {
    let store = open(&[("merge:*", 1)]);
    let pools = PoolOps::new(Arc::clone(&store));

    let pattern = pools.get("merge:*", now()).unwrap();
    assert!(pattern.is_pattern);
    assert_eq!(sizes(&pattern), (1, Some(1), None));
    assert_eq!(sized_by(&pattern), Some("merge:*"));
    assert!(pattern.holders.is_empty() && pattern.waiters.is_empty());
    assert_eq!(pools.list(now()).unwrap(), [pattern]);

    let set = pools.set_capacity("merge:*", &places(3), now()).unwrap();
    assert_eq!(keys(&set.pools), ["merge:*"]);
    assert_eq!(sizes(&set.pools[0]), (3, Some(1), Some(3)));

    let idle = pools.get("merge:b", now()).unwrap();
    assert!(!idle.is_pattern);
    assert_eq!(sizes(&idle), (3, Some(1), Some(3)));
    assert_eq!(sized_by(&idle), Some("merge:*"));
    assert!(idle.holders.is_empty() && idle.waiters.is_empty());
    assert_eq!(
        keys(&pools.list(now()).unwrap()),
        ["merge:*"],
        "an idle pool that only a pattern sizes isn't listed"
    );

    let reset = pools.reset_capacity("merge:*", now()).unwrap();
    assert!(reset.had_override);
    assert_eq!(keys(&reset.pools), ["merge:*"]);
    assert_eq!(sizes(&reset.pools[0]), (1, Some(1), None));

    refused(&store, RefusalCode::UnknownPool, "merg:*", || {
        pools.set_capacity("merg:*", &places(3), now())
    });
}

fn setting_a_pattern_returns_every_pool_it_sizes(open: Open) {
    let store = open(&[
        ("agent", 1),
        ("merge:*", 1),
        ("merge:main", 1),
        ("merge:repo/*", 1),
    ]);
    for pool in [
        "agent",
        "merge:b",
        "merge:a",
        "merge:main",
        "merge:repo/main",
    ] {
        hold(&store, pool, "r1");
    }
    let pools = PoolOps::new(store);

    let set = pools.set_capacity("merge:*", &places(4), now()).unwrap();
    assert_eq!(keys(&set.pools), ["merge:*", "merge:a", "merge:b"]);
    for pool in &set.pools {
        assert_eq!(sizes(pool), (4, Some(1), Some(4)), "{}", pool.key);
        assert_eq!(sized_by(pool), Some("merge:*"), "{}", pool.key);
    }
    assert_eq!(
        pools.get("merge:main", now()).unwrap().size.limit(),
        Some(1)
    );

    let reset = pools.reset_capacity("merge:*", now()).unwrap();
    assert_eq!(keys(&reset.pools), ["merge:*", "merge:a", "merge:b"]);
    assert!(reset.pools.iter().all(|p| p.size.limit() == Some(1)));
}

fn setting_an_idle_pool_gives_it_a_size_of_its_own(open: Open) {
    let store = open(&[("merge:*", 1)]);
    hold(&store, "merge:a", "r1");
    let pools = PoolOps::new(store);

    let set = pools.set_capacity("merge:b", &places(2), now()).unwrap();
    assert_eq!(keys(&set.pools), ["merge:b"]);
    assert_eq!(sizes(&set.pools[0]), (2, None, Some(2)));
    assert_eq!(sized_by(&set.pools[0]), Some("merge:b"));
    assert_eq!(pools.get("merge:a", now()).unwrap().size.limit(), Some(1));
    assert_eq!(
        keys(&pools.list(now()).unwrap()),
        ["merge:*", "merge:a", "merge:b"]
    );

    // Reset, it goes back to the pattern.
    let reset = pools.reset_capacity("merge:b", now()).unwrap();
    assert!(reset.had_override);
    assert_eq!(keys(&reset.pools), ["merge:b"]);
    assert_eq!(sizes(&reset.pools[0]), (1, Some(1), None));
    assert_eq!(sized_by(&reset.pools[0]), Some("merge:*"));
}

fn a_pool_in_use_that_nothing_sizes_is_known(open: Open) {
    let store = open(&[]);
    let gone = PoolKey::new("gone");
    store.set_capacity(&gone, 1, None, now()).unwrap();
    hold(&store, "gone", "r1");
    assert!(store.reset_capacity(&gone, now()).unwrap());
    let pools = PoolOps::new(store);

    let view = pools.get("gone", now()).unwrap();
    assert_eq!(sizes(&view), (0, None, None));
    assert_eq!(view.sized_by, None);
    assert_eq!(pools.list(now()).unwrap(), [view]);

    let set = pools.set_capacity("gone", &places(2), now()).unwrap();
    assert_eq!(sizes(&set.pools[0]), (2, None, Some(2)));
    assert_eq!(holder_ids(&set.pools[0].holders), ["r1"]);
}

fn lowering_a_capacity_keeps_the_holders(open: Open) {
    let store = open(&[("agent", 3)]);
    for run in ["r1", "r2", "r3"] {
        hold(&store, "agent", run);
    }
    let pools = PoolOps::new(Arc::clone(&store));

    let set = pools.set_capacity("agent", &places(1), now()).unwrap();
    assert_eq!(keys(&set.pools), ["agent"]);
    assert_eq!(sizes(&set.pools[0]), (1, Some(3), Some(1)));
    assert_eq!(holder_ids(&set.pools[0].holders), ["r1", "r2", "r3"]);
    assert!(take(&store, "agent", &Holder::run("r4", "step"), now()).is_none());
}

fn a_capacity_of_zero_holds_the_pool(open: Open) {
    let store = open(&[("agent", 1)]);
    let pools = PoolOps::new(Arc::clone(&store));
    let set = pools.set_capacity("agent", &places(0), now()).unwrap();
    assert_eq!(sizes(&set.pools[0]), (0, Some(1), Some(0)));
    assert!(take(&store, "agent", &Holder::run("r1", "step"), now()).is_none());
    let view = pools.get("agent", now()).unwrap();
    assert_eq!(holder_ids(&view.waiters), ["r1"]);
}

fn a_size_with_an_end_is_shown_until_it_passes(open: Open) {
    let pools = PoolOps::new(open(&[("agent", 1), ("merge:*", 1)]));
    let until = now() + Duration::hours(1);
    let request = SetCapacity {
        capacity: 2,
        until: Some(until),
    };
    for id in ["agent", "merge:*"] {
        let set = pools.set_capacity(id, &request, now()).unwrap();
        assert_eq!(sizes(&set.pools[0]), (2, Some(1), Some(2)), "{id}");
        assert_eq!(
            set.pools[0].size.live().and_then(|l| l.until),
            Some(until),
            "{id}"
        );

        let ended = pools.get(id, until).unwrap();
        assert_eq!(sizes(&ended), (1, Some(1), None), "{id}");
        assert_eq!(ended.size.live().and_then(|l| l.until), None, "{id}");
        let reset = pools.reset_capacity(id, until).unwrap();
        assert!(!reset.had_override, "{id}: it had ended by itself");
    }
}

fn setting_again_replaces_the_end(open: Open) {
    let pools = PoolOps::new(open(&[("agent", 1)]));
    let until = now() + Duration::hours(1);
    let request = SetCapacity {
        capacity: 2,
        until: Some(until),
    };
    pools.set_capacity("agent", &request, now()).unwrap();
    let set = pools.set_capacity("agent", &places(3), now()).unwrap();
    assert_eq!(set.pools[0].size.live().and_then(|l| l.until), None);
    assert_eq!(pools.get("agent", until).unwrap().size.limit(), Some(3));
}

fn reset_says_whether_there_was_an_override(open: Open) {
    let store = open(&[("agent", 1), ("merge:*", 1)]);
    hold(&store, "merge:a", "r1");
    let pools = PoolOps::new(store);
    pools.set_capacity("agent", &places(5), now()).unwrap();
    for had_override in [true, false] {
        let reset = pools.reset_capacity("agent", now()).unwrap();
        assert_eq!(reset.had_override, had_override);
        assert_eq!(keys(&reset.pools), ["agent"]);
        assert_eq!(sizes(&reset.pools[0]), (1, Some(1), None));
    }

    // The override is the pattern's, so there is none on the pool it sizes.
    pools.set_capacity("merge:*", &places(5), now()).unwrap();
    let reset = pools.reset_capacity("merge:a", now()).unwrap();
    assert!(!reset.had_override);
    assert_eq!(sizes(&reset.pools[0]), (5, Some(1), Some(5)));
    assert_eq!(sized_by(&reset.pools[0]), Some("merge:*"));
}

fn resetting_a_key_with_no_default_shows_the_pools_it_sized(open: Open) {
    let store = open(&[]);
    for key in ["idle", "lane:*"] {
        store
            .set_capacity(&PoolKey::new(key), 1, None, now())
            .unwrap();
    }
    hold(&store, "lane:a", "r1");
    let pools = PoolOps::new(Arc::clone(&store));

    let reset = pools.reset_capacity("lane:*", now()).unwrap();
    assert!(reset.had_override);
    assert_eq!(keys(&reset.pools), ["lane:a"], "the pattern is forgotten");
    assert_eq!(sizes(&reset.pools[0]), (0, None, None));
    assert_eq!(reset.pools[0].sized_by, None);
    assert_eq!(holder_ids(&reset.pools[0].holders), ["r1"]);

    let reset = pools.reset_capacity("idle", now()).unwrap();
    assert!(reset.had_override);
    assert!(reset.pools.is_empty(), "nothing is left to show");
    for id in ["lane:*", "idle"] {
        refused(&store, RefusalCode::UnknownPool, id, || {
            pools.get(id, now())
        });
    }
}

fn an_invalid_pool_id_is_refused(open: Open) {
    let store = open(&[("agent", 1), ("merge:*", 1)]);
    let pools = PoolOps::new(Arc::clone(&store));
    let code = RefusalCode::InvalidPoolId;
    // A key instead of its id, a lower-case escape, a cut-off one, and no id at all.
    for id in ["merge:shop/main", "merge:shop~2fmain", "merge:~2", ""] {
        refused(&store, code, id, || pools.get(id, now()));
        refused(&store, code, id, || {
            pools.set_capacity(id, &places(2), now())
        });
        refused(&store, code, id, || pools.reset_capacity(id, now()));
    }
    // Ids whose key can't have a size, whether or not a pattern covers it.
    let limited = pools.clone().with_max_capacity(1);
    for id in ["merge:*x", "lane:*x"] {
        refused(&store, code, id, || {
            pools.set_capacity(id, &places(2), now())
        });
        // Checked before the limit.
        refused(&store, code, id, || {
            limited.set_capacity(id, &places(2), now())
        });
        refused(&store, code, id, || pools.reset_capacity(id, now()));
    }
}

fn an_unknown_pool_is_refused(open: Open) {
    let store = open(&[("agent", 1), ("merge:*", 1)]);
    hold(&store, "merge:shop/main", "r1");
    let pools = PoolOps::new(Arc::clone(&store));
    let code = RefusalCode::UnknownPool;
    // `merge:sh*` is a pattern of its own, which nobody stored.
    for id in ["agents", "merg:*", "merge", "merge:sh*"] {
        let refusal = refused(&store, code, id, || pools.get(id, now()));
        assert!(refusal.message.contains(id), "{}", refusal.message);
        refused(&store, code, id, || {
            pools.set_capacity(id, &places(2), now())
        });
        refused(&store, code, id, || pools.reset_capacity(id, now()));
    }
}

fn an_end_that_is_not_after_now_is_refused(open: Open) {
    let store = open(&[("agent", 1)]);
    let pools = PoolOps::new(Arc::clone(&store));
    for until in [
        now(),
        now() - Duration::hours(1),
        now() + Duration::days(365 * 8000),
    ] {
        refused(&store, RefusalCode::InvalidUntil, "agent", || {
            let request = SetCapacity {
                capacity: 2,
                until: Some(until),
            };
            pools.set_capacity("agent", &request, now())
        });
    }
}

fn a_capacity_over_the_limit_is_refused(open: Open) {
    let store = open(&[("agent", 1)]);
    let pools = PoolOps::new(Arc::clone(&store)).with_max_capacity(8);
    let refusal = refused(&store, RefusalCode::CapacityTooLarge, "agent", || {
        pools.set_capacity("agent", &places(9), now())
    });
    assert!(refusal.message.contains('8'), "{}", refusal.message);
    let set = pools.set_capacity("agent", &places(8), now()).unwrap();
    assert_eq!(
        set.pools[0].size.limit(),
        Some(8),
        "the limit itself is allowed"
    );

    let unlimited = PoolOps::new(store);
    let set = unlimited
        .set_capacity("agent", &places(u32::MAX), now())
        .unwrap();
    assert_eq!(set.pools[0].size.limit(), Some(u32::MAX));
}

fn refusals_are_checked_in_order(open: Open) {
    let store = open(&[("agent", 1)]);
    let pools = PoolOps::new(Arc::clone(&store)).with_max_capacity(8);
    let set = |id: &str, capacity| {
        let request = SetCapacity {
            capacity,
            until: Some(now()),
        };
        pools.set_capacity(id, &request, now())
    };
    refused(&store, RefusalCode::InvalidPoolId, "a/b", || set("a/b", 9));
    refused(&store, RefusalCode::CapacityTooLarge, "nope", || {
        set("nope", 9)
    });
    refused(&store, RefusalCode::UnknownPool, "nope", || set("nope", 8));
    refused(&store, RefusalCode::InvalidUntil, "agent", || {
        set("agent", 8)
    });
}

fn since_stays_through_a_renewal_and_is_new_after_a_transfer(open: Open) {
    let store = open(&[("agent", 1)]);
    let pools = PoolOps::new(Arc::clone(&store));
    let item = Holder::queue_item("i1", "run");
    let place = take(&store, "agent", &item, now()).expect("a place is free");
    let holder = |at| {
        let mut holders = pools.get("agent", at).unwrap().holders;
        assert_eq!(holders.len(), 1);
        holders.remove(0)
    };
    assert_eq!(holder(now()).since, now());

    let t1 = now() + Duration::minutes(1);
    assert!(store.renew(&place, lease(), t1).unwrap().is_applied());
    assert_eq!(holder(t1).since, now());

    let t2 = now() + Duration::minutes(2);
    let run = Holder::run("r1", "build");
    let moved = store.transfer(&place, &run, lease(), t2).unwrap();
    assert!(moved.is_applied());
    assert_eq!(holder(t2).holder, run);
    assert_eq!(holder(t2).since, t2);

    // A waiter's is when it began to wait, also when it asks again.
    let waiter = Holder::run("r2", "build");
    let t3 = now() + Duration::minutes(3);
    for at in [t3, t3 + Duration::minutes(1)] {
        assert!(take(&store, "agent", &waiter, at).is_none());
        assert_eq!(pools.get("agent", at).unwrap().waiters[0].since, t3);
    }
}

fn labels_come_from_the_host_or_are_the_kind_and_id(open: Open) {
    let store = open(&[("agent", 2)]);
    hold(&store, "agent", "r1");
    hold(&store, "agent", "r2");
    for holder in [Holder::run("r3", "step"), Holder::queue_item("i1", "run")] {
        assert!(take(&store, "agent", &holder, now()).is_none());
    }
    let pools = PoolOps::new(store).with_labels(|holder| match holder {
        Holder::Run { run_id, .. } if run_id != "r2" => Some(format!("Ticket of {run_id}")),
        _ => None,
    });

    let view = pools.get("agent", now()).unwrap();
    let labels = |holders: &[HolderView]| -> Vec<String> {
        holders.iter().map(|h| h.label.clone()).collect()
    };
    assert_eq!(labels(&view.holders), ["Ticket of r1", "run r2"]);
    assert_eq!(labels(&view.waiters), ["queue_item i1", "Ticket of r3"]);
}

fn a_process_is_shown_with_its_kind_and_label(open: Open) {
    let store = open(&[("simulator", 1)]);
    let tests = Holder::process("p1", "ui tests");
    let unlabelled = Holder::process("p2", "");
    assert!(take(&store, "simulator", &tests, now()).is_some());
    assert!(take(&store, "simulator", &unlabelled, now()).is_none());
    let pools = PoolOps::new(Arc::clone(&store));

    let view = pools.get("simulator", now()).unwrap();
    assert_eq!(view.holders[0].holder, tests);
    assert_eq!(view.holders[0].label, "ui tests");
    assert_eq!(view.waiters[0].holder, unlabelled);
    assert_eq!(
        view.waiters[0].label, "process p2",
        "an empty label falls back"
    );

    let json = serde_json::to_value(&view.holders[0]).unwrap();
    assert_eq!(
        json["holder"],
        serde_json::json!({ "kind": "process", "id": "p1", "label": "ui tests" })
    );
    assert_eq!(json["label"], "ui tests");

    // The host's label still wins.
    let labelled = PoolOps::new(store).with_labels(|holder| match holder {
        Holder::Process { id, .. } => Some(format!("Script {id}")),
        _ => None,
    });
    let view = labelled.get("simulator", now()).unwrap();
    assert_eq!(view.holders[0].label, "Script p1");
}

thread_local! {
    /// The SQL traced on this thread, so tests running in parallel don't mix.
    static TRACED: std::cell::RefCell<Vec<String>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn record_statement(sql: &str) {
    TRACED.with_borrow_mut(|traced| traced.push(sql.to_string()));
}

/// One `list` on a store opened on a migrated database, with a place and a waiter: the
/// sizes are read once, in the same transaction as the places and waiters, and nothing
/// looks at the schema.
#[test]
fn a_list_on_an_opened_store_reads_the_sizes_once() {
    let conn = runkon_test_support::sql::memory_shared();
    let setup =
        SqlitePoolStore::open_checked(Arc::clone(&conn), specs(&[("agent", 1), ("merge:*", 2)]))
            .expect("open_checked");
    setup.migrate().expect("migrate");
    // A host opens the migrated database at startup.
    let store: Arc<dyn PoolStore> =
        Arc::new(SqlitePoolStore::open_checked(Arc::clone(&conn), vec![]).expect("open_checked"));
    hold(&store, "agent", "r1");
    assert!(take(&store, "agent", &Holder::run("r2", "step"), now()).is_none());
    let pools = PoolOps::new(Arc::clone(&store));

    TRACED.with_borrow_mut(Vec::clear);
    conn.lock().unwrap().trace(Some(record_statement));
    let listed = pools.list(now());
    conn.lock().unwrap().trace(None);
    // SQLite's legacy trace turned the recorder's profile callback off; turn it back on.
    runkon_test_support::sql::record_shared(&conn);
    let sql = TRACED.with_borrow_mut(std::mem::take);

    let listed = listed.unwrap();
    assert_eq!(keys(&listed), ["agent", "merge:*"]);
    assert_eq!(holder_ids(&listed[0].holders), ["r1"]);
    assert_eq!(holder_ids(&listed[0].waiters), ["r2"]);
    assert_eq!(sizes(&listed[0]), (1, Some(1), None));
    assert_eq!(sizes(&listed[1]), (2, Some(2), None));

    let specs_reads = sql.iter().filter(|s| s.contains("runkon_pool_specs"));
    assert_eq!(specs_reads.count(), 1, "{sql:#?}");
    assert!(sql.len() <= 8, "{} statements: {sql:#?}", sql.len());
    let lookups: Vec<&String> = sql
        .iter()
        .filter(|s| s.contains("sqlite_master") || s.contains("table_info"))
        .collect();
    assert!(lookups.is_empty(), "{lookups:#?}");
}

#[test]
fn a_store_error_is_a_failure_with_its_source() {
    // Never migrated, so the tables are missing.
    let pools = PoolOps::new(Arc::new(unmigrated_sqlite(&[("agent", 1)])));
    let errors = [
        pools.list(now()).unwrap_err(),
        pools.get("agent", now()).unwrap_err(),
        pools.set_capacity("agent", &places(2), now()).unwrap_err(),
        pools.reset_capacity("agent", now()).unwrap_err(),
    ];
    for error in errors {
        assert!(matches!(error, OpError::Failed(_)), "{error:?}");
        let source = std::error::Error::source(&error).expect("a source");
        assert!(source.to_string().contains("SQLite"), "{source}");
    }
}

#[test]
fn a_set_capacity_request_refuses_unknown_fields() {
    let read = |json| serde_json::from_value::<SetCapacity>(json);
    let no_end = read(serde_json::json!({ "capacity": 2 })).unwrap();
    assert_eq!(no_end, places(2));
    let with_end = read(serde_json::json!({ "capacity": 2, "until": "2031-01-01T00:00:00Z" }));
    assert_eq!(with_end.unwrap().until, Some(now()));
    let misspelled = serde_json::json!({ "capacity": 2, "untill": "2031-01-01T00:00:00Z" });
    assert!(read(misspelled).is_err());
}
