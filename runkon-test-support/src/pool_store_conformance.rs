//! The conformance suite for runkon-pool's pool stores.

/// Conformance tests for a runkon-pool store: the backend contract that
/// `runkon_pool::store` documents, checked through `PoolStore` and `SchemaStore` alone.
///
/// ```ignore
/// mod in_memory {
///     use runkon_pool::{InMemoryPoolStore, PoolSpec};
///     fn store(specs: Vec<PoolSpec>) -> InMemoryPoolStore {
///         InMemoryPoolStore::new(specs).unwrap()
///     }
///     runkon_test_support::pool_store_conformance!(store);
/// }
///
/// mod sqlite {
///     runkon_test_support::pool_store_conformance!(
///         sqlite_store,
///         newer_schema: sqlite_newer_schema
///     );
/// }
/// ```
///
/// - `make_store` is a function or closure taking the `Vec<runkon_pool::PoolSpec>` a test
///   sizes its pools with, and returning a fresh store that implements `PoolStore` and
///   `SchemaStore`, owns its data (`'static`) and is already migrated.
/// - `newer_schema` (optional) is a function or closure taking no arguments that builds a
///   database whose stored pool schema version is newer than this build's, and returns
///   `(opened, raw)`: `opened` is the result of opening it the checked way (which must be
///   `PoolError::NewerSchema`), and `raw` a store on the same database opened before the
///   newer version was recorded, whose `migrate` must refuse. Only a backend with a
///   persisted schema supplies it; the in-memory store has none to be newer.
///
/// The macro expands to a `pool_conformance` module of `#[test]` functions, so invoke it
/// once per module. It names types by absolute path (`::runkon_pool`, `::chrono`,
/// `::ulid`), so it expands only in a crate that depends on runkon-pool, chrono and ulid.
/// Times come from a [`FakeClock`](crate::FakeClock) far from the real one, which
/// catches a backend that reads its own clock.
///
/// It covers: concurrent `acquire` on a full pool taking exactly `capacity` places; grant
/// order (priority, then waiting since, then holder id) with no overtaking; `grantable`
/// capped at the free places; fencing of `renew` and `release` by token and generation;
/// `reap_expired` at the lease boundary; an expired place held until reaped; joining the waiters twice, releasing twice and
/// cancelling a wait twice as no-ops; `join` without a grant; fenced `transfer` to another
/// holder; re-acquiring returning the held place; pattern
/// capacity per concrete key; unknown pools and invalid leases; times from the caller and
/// ULID tokens; `set_priority` reordering a waiter while keeping its `waiting_since`, and
/// returning `false` for a holder not waiting or holding a place; idempotent migration and, with `newer_schema`, refusing a newer schema.
#[macro_export]
macro_rules! pool_store_conformance {
    (@module $make_store:expr; $($extra:item)*) => {
        mod pool_conformance {
            #[allow(unused_imports)]
            use super::*;

            use ::runkon_pool::{
                Fenced, Holder, Place, PoolError, PoolKey, PoolSpec, PoolStatus, PoolStore,
                SchemaStore,
            };
            use $crate::FakeClock;

            type Time = ::chrono::DateTime<::chrono::Utc>;

            fn specs(specs: &[(&str, u32)]) -> Vec<PoolSpec> {
                specs.iter().map(|(k, c)| PoolSpec::new(*k, *c)).collect()
            }

            fn lease() -> ::chrono::Duration {
                ::chrono::Duration::seconds(60)
            }

            fn key(k: &str) -> PoolKey {
                PoolKey::new(k)
            }

            fn run(id: &str) -> Holder {
                Holder::run(id, "step")
            }

            fn acquire(
                p: &dyn PoolStore,
                pool: &str,
                holder: &Holder,
                priority: i64,
                now: Time,
            ) -> Option<Place> {
                p.acquire(&key(pool), holder, priority, lease(), now)
                    .expect("acquire")
            }

            fn granted(p: &dyn PoolStore, pool: &str, holder: &Holder, now: Time) -> Place {
                acquire(p, pool, holder, 0, now).expect("a place is granted")
            }

            fn pool_status(p: &dyn PoolStore, pool: &str) -> PoolStatus {
                p.status()
                    .expect("status")
                    .into_iter()
                    .find(|s| s.pool.as_str() == pool)
                    .unwrap_or_else(|| PoolStatus {
                        pool: key(pool),
                        capacity: 0,
                        places: Vec::new(),
                        waiters: Vec::new(),
                    })
            }

            fn ids(holders: &[Holder]) -> Vec<String> {
                holders.iter().map(|h| h.id().to_string()).collect()
            }

            fn grantable_ids(p: &dyn PoolStore, pool: &str) -> Vec<String> {
                ids(&p.grantable(&key(pool)).expect("grantable"))
            }

            /// Concurrent `acquire`s by distinct holders on a pool of 3 take exactly 3
            /// places, with distinct generations; the rest wait.
            #[test]
            fn concurrent_acquire_on_a_full_pool_takes_exactly_capacity() {
                const THREADS: usize = 16;
                let store = ::std::sync::Arc::new(($make_store)(specs(&[("agent", 3)])));
                let clock = ::std::sync::Arc::new(FakeClock::new());
                let barrier = ::std::sync::Arc::new(::std::sync::Barrier::new(THREADS));
                let handles: Vec<_> = (0..THREADS)
                    .map(|i| {
                        let store = ::std::sync::Arc::clone(&store);
                        let clock = ::std::sync::Arc::clone(&clock);
                        let barrier = ::std::sync::Arc::clone(&barrier);
                        ::std::thread::spawn(move || {
                            barrier.wait();
                            store
                                .acquire(
                                    &key("agent"),
                                    &run(&format!("run-{i:02}")),
                                    0,
                                    lease(),
                                    clock.now(),
                                )
                                .expect("acquire")
                        })
                    })
                    .collect();
                let places: Vec<Place> = handles
                    .into_iter()
                    .filter_map(|h| h.join().expect("acquire thread"))
                    .collect();
                assert_eq!(places.len(), 3, "exactly capacity places are taken");

                let mut generations: Vec<u64> = places.iter().map(|p| p.generation).collect();
                generations.sort_unstable();
                generations.dedup();
                assert_eq!(generations.len(), 3, "generations are distinct");

                let p: &dyn PoolStore = &*store;
                let status = pool_status(p, "agent");
                assert_eq!(status.capacity, 3);
                assert_eq!(status.places.len(), 3);
                assert_eq!(status.waiters.len(), THREADS - 3);
                assert_eq!(acquire(p, "agent", &run("late"), 0, clock.now()), None);
            }

            /// Waiters are granted lowest priority value first, then earliest
            /// `waiting_since`, then holder id; a holder never overtakes a waiter ranked
            /// ahead of it.
            #[test]
            fn waiters_are_granted_in_priority_then_time_then_id_order() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let t0 = clock.now();
                let secs = ::chrono::Duration::seconds;

                let mut place = granted(p, "agent", &run("holder"), t0);
                for (id, priority, at) in [
                    ("w-late", 0, 3),
                    ("w-b", 0, 2),
                    ("w-a", 0, 2),
                    ("w-low", 5, 1),
                    ("w-first", -1, 4),
                ] {
                    assert_eq!(acquire(p, "agent", &run(id), priority, t0 + secs(at)), None);
                }
                let expected = ["w-first", "w-a", "w-b", "w-late", "w-low"];
                assert_eq!(
                    ids(&pool_status(p, "agent")
                        .waiters
                        .iter()
                        .map(|w| w.holder.clone())
                        .collect::<Vec<_>>()),
                    expected,
                    "status lists waiters in grant order"
                );

                clock.set(t0 + secs(10));
                for (i, next) in expected.iter().enumerate() {
                    assert!(p.release(&place).expect("release").is_applied());
                    assert_eq!(grantable_ids(p, "agent"), [*next]);

                    // A newcomer ranked behind the next in line can't take the free
                    // place, and a waiter further back can't overtake either.
                    assert_eq!(acquire(p, "agent", &run("newcomer"), 100, clock.now()), None);
                    assert!(p.cancel_wait(&key("agent"), &run("newcomer")).expect("cancel"));
                    if let Some(behind) = expected.get(i + 1) {
                        assert_eq!(acquire(p, "agent", &run(behind), 0, clock.now()), None);
                    }

                    place = acquire(p, "agent", &run(next), 0, clock.now())
                        .expect("the next in line is granted");
                    assert_eq!(place.holder.id(), *next);
                    clock.advance(1);
                }
                assert!(pool_status(p, "agent").waiters.is_empty());
            }

            /// `grantable` names at most as many waiters as there are free places.
            #[test]
            fn grantable_lists_at_most_the_free_places() {
                let store = ($make_store)(specs(&[("agent", 2)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let a = granted(p, "agent", &run("a"), clock.now());
                let b = granted(p, "agent", &run("b"), clock.now());
                for id in ["c", "d", "e"] {
                    assert_eq!(acquire(p, "agent", &run(id), 0, clock.advance(1)), None);
                }
                assert!(grantable_ids(p, "agent").is_empty(), "a full pool grants none");
                assert!(p.release(&a).expect("release").is_applied());
                assert_eq!(grantable_ids(p, "agent"), ["c"]);
                assert!(p.release(&b).expect("release").is_applied());
                assert_eq!(grantable_ids(p, "agent"), ["c", "d"]);
            }

            /// A place with a stale token or generation can't renew or release; the
            /// current place still can.
            #[test]
            fn stale_token_or_generation_cannot_renew_or_release() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let place = granted(p, "agent", &run("a"), clock.now());

                let wrong_token = Place {
                    token: ::ulid::Ulid::new().to_string(),
                    ..place.clone()
                };
                let wrong_generation = Place {
                    generation: place.generation + 1,
                    ..place.clone()
                };
                for stale in [&wrong_token, &wrong_generation] {
                    assert_eq!(
                        p.renew(stale, lease(), clock.advance(1)).expect("renew"),
                        Fenced::Stale
                    );
                    assert_eq!(p.release(stale).expect("release"), Fenced::Stale);
                    assert_eq!(pool_status(p, "agent").places, vec![place.clone()], "unchanged");
                }

                let now = clock.advance(10);
                let renewed = p
                    .renew(&place, lease(), now)
                    .expect("renew")
                    .applied()
                    .expect("the current place renews");
                assert_eq!(renewed.lease_until, now + lease());
                assert_eq!(renewed.token, place.token);
                assert_eq!(renewed.generation, place.generation);
                assert_eq!(pool_status(p, "agent").places, vec![renewed.clone()]);

                assert_eq!(p.release(&renewed).expect("release"), Fenced::Applied(()));
                assert!(pool_status(p, "agent").places.is_empty());
            }

            /// `reap_expired` keeps a lease at exactly `lease_until`, then removes and
            /// returns the place; its holder is stale afterwards and the place is free.
            #[test]
            fn reap_expired_returns_and_frees_places_whose_lease_ran_out() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let place = granted(p, "agent", &run("a"), clock.now());
                assert_eq!(acquire(p, "agent", &run("b"), 0, clock.now()), None);

                assert!(
                    p.reap_expired(place.lease_until).expect("reap").is_empty(),
                    "a lease still holds at exactly lease_until"
                );
                let after = place.lease_until + ::chrono::Duration::seconds(1);
                assert_eq!(p.reap_expired(after).expect("reap"), vec![place.clone()]);
                assert!(pool_status(p, "agent").places.is_empty());
                assert_eq!(grantable_ids(p, "agent"), ["b"]);

                assert_eq!(p.renew(&place, lease(), after).expect("renew"), Fenced::Stale);
                assert_eq!(p.release(&place).expect("release"), Fenced::Stale);

                let b = granted(p, "agent", &run("b"), after);
                assert!(p.reap_expired(after).expect("reap").is_empty(), "nothing left");
                assert_eq!(pool_status(p, "agent").places, vec![b]);
            }

            /// A lease that ran out changes nothing until `reap_expired`: the place still
            /// counts against capacity, its holder gets it back from `acquire`, and it
            /// can still be renewed.
            #[test]
            fn an_expired_place_is_held_until_it_is_reaped() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let place = granted(p, "agent", &run("a"), clock.now());
                let after = place.lease_until + ::chrono::Duration::seconds(1);

                assert_eq!(acquire(p, "agent", &run("b"), 0, after), None);
                assert!(grantable_ids(p, "agent").is_empty());
                assert_eq!(acquire(p, "agent", &run("a"), 0, after), Some(place.clone()));

                let renewed = p
                    .renew(&place, lease(), after)
                    .expect("renew")
                    .applied()
                    .expect("an expired, unreaped place renews");
                assert_eq!(renewed.lease_until, after + lease());
                assert_eq!(pool_status(p, "agent").places, vec![renewed]);
            }

            /// Joining the waiters again keeps the first row; releasing twice and
            /// cancelling a wait twice change nothing the second time.
            #[test]
            fn joining_the_waiters_twice_and_releasing_twice_are_no_ops() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let t0 = clock.now();
                let place = granted(p, "agent", &run("a"), t0);

                assert_eq!(acquire(p, "agent", &run("b"), 3, t0), None);
                assert_eq!(acquire(p, "agent", &run("b"), 0, clock.advance(5)), None);
                let waiters = pool_status(p, "agent").waiters;
                assert_eq!(waiters.len(), 1, "one waiter row");
                assert_eq!(waiters[0].priority, 3, "the first priority is kept");
                assert_eq!(waiters[0].waiting_since, t0, "the first time is kept");

                assert_eq!(p.release(&place).expect("release"), Fenced::Applied(()));
                assert_eq!(p.release(&place).expect("release"), Fenced::Stale);
                let status = pool_status(p, "agent");
                assert!(status.places.is_empty());
                assert_eq!(status.waiters.len(), 1, "release doesn't grant");

                assert!(p.cancel_wait(&key("agent"), &run("b")).expect("cancel_wait"));
                assert!(!p.cancel_wait(&key("agent"), &run("b")).expect("cancel_wait"));
                assert!(pool_status(p, "agent").waiters.is_empty());
            }

            /// `acquire` by a holder that holds a place returns that place unchanged,
            /// whatever step, priority or time it passes.
            #[test]
            fn acquire_by_a_holder_that_holds_a_place_returns_that_place() {
                let store = ($make_store)(specs(&[("agent", 2)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let place = granted(p, "agent", &Holder::run("a", "build"), clock.now());

                let again = p
                    .acquire(
                        &key("agent"),
                        &Holder::run("a", "test"),
                        9,
                        ::chrono::Duration::seconds(600),
                        clock.advance(30),
                    )
                    .expect("acquire");
                assert_eq!(again, Some(place.clone()), "the same place, unchanged");
                let status = pool_status(p, "agent");
                assert_eq!(status.places, vec![place]);
                assert!(status.waiters.is_empty());
            }

            /// A pattern spec gives each concrete key its own capacity, and an exact spec
            /// overrides it.
            #[test]
            fn pattern_capacity_applies_per_concrete_key() {
                let store = ($make_store)(specs(&[("merge:*", 1), ("merge:main", 2)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();

                assert!(acquire(p, "merge:a", &run("a1"), 0, now).is_some());
                assert!(acquire(p, "merge:b", &run("b1"), 0, now).is_some());
                assert_eq!(acquire(p, "merge:a", &run("a2"), 0, now), None);

                assert!(acquire(p, "merge:main", &run("m1"), 0, now).is_some());
                assert!(acquire(p, "merge:main", &run("m2"), 0, now).is_some());
                assert_eq!(acquire(p, "merge:main", &run("m3"), 0, now), None);

                assert_eq!(pool_status(p, "merge:a").capacity, 1);
                assert_eq!(pool_status(p, "merge:b").capacity, 1);
                assert_eq!(pool_status(p, "merge:main").capacity, 2);
                assert!(
                    p.status().expect("status").iter().all(|s| s.pool.as_str() != "merge:*"),
                    "a pattern is listed only through its concrete keys"
                );
            }

            /// An unknown pool and an invalid lease are errors that change nothing.
            #[test]
            fn unknown_pool_and_invalid_lease_are_errors() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let now = clock.now();

                assert!(matches!(
                    p.acquire(&key("nope"), &run("a"), 0, lease(), now),
                    Err(PoolError::UnknownPool(_))
                ));
                assert!(matches!(
                    p.grantable(&key("nope")),
                    Err(PoolError::UnknownPool(_))
                ));
                for bad in [::chrono::Duration::zero(), ::chrono::Duration::seconds(-5)] {
                    assert!(matches!(
                        p.acquire(&key("agent"), &run("a"), 0, bad, now),
                        Err(PoolError::InvalidLease(_))
                    ));
                }
                let status = p.status().expect("status");
                assert_eq!(status.len(), 1, "only the exact spec is listed: {status:?}");
                assert!(status[0].places.is_empty() && status[0].waiters.is_empty());

                let place = granted(p, "agent", &run("a"), now);
                assert!(matches!(
                    p.renew(&place, ::chrono::Duration::zero(), clock.advance(1)),
                    Err(PoolError::InvalidLease(_))
                ));
                assert_eq!(pool_status(p, "agent").places, vec![place]);
            }

            /// Every time is the caller's `now` (to the microsecond), and every grant gets
            /// a fresh ULID token.
            #[test]
            fn times_come_from_the_caller_and_tokens_are_ulids() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                clock.set(clock.now() + ::chrono::Duration::microseconds(123_456));
                let now = clock.now();

                let a = granted(p, "agent", &run("a"), now);
                assert_eq!(a.lease_until, now + lease());
                ::ulid::Ulid::from_string(&a.token).expect("the token is a ULID");

                assert_eq!(acquire(p, "agent", &run("b"), 0, now), None);
                assert_eq!(pool_status(p, "agent").waiters[0].waiting_since, now);

                assert!(p.release(&a).expect("release").is_applied());
                let b = granted(p, "agent", &run("b"), clock.advance(1));
                ::ulid::Ulid::from_string(&b.token).expect("the token is a ULID");
                assert_ne!(a.token, b.token, "each grant has its own token");
                assert_eq!(b.lease_until, clock.now() + lease());
            }

            /// Cancelling a wait removes the holder from `grantable`; queue items wait and
            /// are granted like runs.
            #[test]
            fn cancel_wait_removes_a_waiter_from_grantable() {
                let store = ($make_store)(specs(&[("merge:*", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let first = Holder::queue_item("item-1", "merge");
                let second = Holder::queue_item("item-2", "merge");
                let third = Holder::queue_item("item-3", "merge");

                let place = granted(p, "merge:main", &first, clock.now());
                assert_eq!(acquire(p, "merge:main", &second, 1, clock.now()), None);
                assert_eq!(acquire(p, "merge:main", &third, 2, clock.now()), None);
                assert!(p.release(&place).expect("release").is_applied());
                assert_eq!(p.grantable(&key("merge:main")).expect("grantable"), vec![second.clone()]);

                assert!(p.cancel_wait(&key("merge:main"), &second).expect("cancel_wait"));
                assert_eq!(p.grantable(&key("merge:main")).expect("grantable"), vec![third.clone()]);
                let granted_third = granted(p, "merge:main", &third, clock.now());
                assert_eq!(granted_third.holder, third);
            }

            /// `join` puts a holder in line without granting it, keeps its first row on a
            /// second call, and leaves a holder that holds a place alone.
            #[test]
            fn join_waits_without_being_granted() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let t0 = clock.now();

                assert!(p.join(&key("agent"), &run("a"), 5, t0).expect("join"));
                let status = pool_status(p, "agent");
                assert!(status.places.is_empty(), "join never grants");
                assert_eq!(status.waiters.len(), 1);
                assert_eq!(status.waiters[0].priority, 5);
                assert_eq!(status.waiters[0].waiting_since, t0);

                assert!(!p.join(&key("agent"), &run("a"), 1, clock.advance(5)).expect("join"));
                let status = pool_status(p, "agent");
                assert_eq!(status.waiters[0].priority, 5, "the first row is kept");
                assert_eq!(status.waiters[0].waiting_since, t0);

                assert_eq!(grantable_ids(p, "agent"), vec!["a".to_string()]);
                let place = granted(p, "agent", &run("a"), clock.now());
                assert!(pool_status(p, "agent").waiters.is_empty());
                assert!(!p.join(&key("agent"), &run("a"), 0, clock.now()).expect("join"));
                assert!(pool_status(p, "agent").waiters.is_empty(), "a holder doesn't wait");
                assert_eq!(pool_status(p, "agent").places, vec![place]);

                assert!(matches!(
                    p.join(&key("nope"), &run("a"), 0, clock.now()),
                    Err(PoolError::UnknownPool(_))
                ));
            }

            /// `set_priority` changes a waiter's priority, so `status` and `grantable` rank
            /// it anew; it keeps `waiting_since`, so a tie on the new priority still ranks
            /// by time. A holder that isn't waiting, or holds a place, gets `false` and
            /// nothing changes; an unknown pool is an error.
            #[test]
            fn set_priority_reorders_a_waiter_and_keeps_its_time() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let place = granted(p, "agent", &run("holder"), clock.now());
                for (id, priority) in [("a", 1), ("b", 2), ("c", 3)] {
                    assert_eq!(acquire(p, "agent", &run(id), priority, clock.advance(1)), None);
                }
                let before = pool_status(p, "agent").waiters;
                let waiter_ids = || {
                    ids(&pool_status(p, "agent")
                        .waiters
                        .iter()
                        .map(|w| w.holder.clone())
                        .collect::<Vec<_>>())
                };
                let set = |id: &str, priority: i64| {
                    p.set_priority(&key("agent"), &run(id), priority, clock.advance(1))
                        .expect("set_priority")
                };

                assert!(set("c", 0));
                assert_eq!(waiter_ids(), ["c", "a", "b"]);
                let status = pool_status(p, "agent");
                let c = status
                    .waiters
                    .iter()
                    .find(|w| w.holder.id() == "c")
                    .expect("c waits");
                assert_eq!(c.priority, 0);
                assert_eq!(c.waiting_since, before[2].waiting_since, "the time is kept");

                // A tie on the new priority ranks by the kept time: b joined before c.
                assert!(set("b", 0));
                assert_eq!(waiter_ids(), ["b", "c", "a"]);
                assert!(set("b", 0), "a waiter is written even with the same priority");

                assert!(p.release(&place).expect("release").is_applied());
                assert_eq!(grantable_ids(p, "agent"), ["b"]);

                assert!(!set("nobody", 0), "not waiting");
                let held = granted(p, "agent", &run("b"), clock.now());
                assert!(!set("b", 9), "holds a place");
                let status = pool_status(p, "agent");
                assert_eq!(status.places, vec![held]);
                assert_eq!(waiter_ids(), ["c", "a"]);

                assert!(matches!(
                    p.set_priority(&key("nope"), &run("a"), 0, clock.now()),
                    Err(PoolError::UnknownPool(_))
                ));
            }

            /// `transfer` hands a place to another holder with a fresh token, the next
            /// generation and a new lease; the old copy is stale, the new holder's waiter
            /// row is gone and the pool's count is unchanged.
            #[test]
            fn transfer_hands_a_place_over() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let item = Holder::queue_item("item-1", "run");
                let run_holder = Holder::run("run-1", "<start>");

                let place = granted(p, "agent", &item, clock.now());
                assert!(p.join(&key("agent"), &run_holder, 0, clock.now()).expect("join"));
                let now = clock.advance(10);
                let moved = p
                    .transfer(&place, &run_holder, lease(), now)
                    .expect("transfer")
                    .applied()
                    .expect("a current place is handed over");
                assert_eq!(moved.holder, run_holder);
                assert_eq!(moved.pool, key("agent"));
                assert_ne!(moved.token, place.token);
                assert_eq!(moved.generation, place.generation + 1);
                assert_eq!(moved.lease_until, now + lease());

                let status = pool_status(p, "agent");
                assert_eq!(status.places, vec![moved.clone()]);
                assert!(status.waiters.is_empty(), "the new holder's waiter row is gone");

                // The old copy is fenced out.
                assert!(p.renew(&place, lease(), now).expect("renew").is_stale());
                assert!(p.release(&place).expect("release").is_stale());
                assert!(p
                    .transfer(&place, &run("other"), lease(), now)
                    .expect("transfer")
                    .is_stale());
                // The new one works.
                assert!(p.renew(&moved, lease(), now).expect("renew").is_applied());
            }

            /// A transfer to a holder that already holds a place in the pool, or to the
            /// place's own holder, is refused and changes nothing.
            #[test]
            fn transfer_to_a_holder_with_a_place_is_refused() {
                let store = ($make_store)(specs(&[("agent", 2)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let a = granted(p, "agent", &run("a"), clock.now());
                let b = granted(p, "agent", &run("b"), clock.now());

                assert!(matches!(
                    p.transfer(&a, &run("b"), lease(), clock.now()),
                    Err(PoolError::InvalidTransfer { .. })
                ));
                assert!(matches!(
                    p.transfer(&a, &Holder::run("a", "other-step"), lease(), clock.now()),
                    Err(PoolError::InvalidTransfer { .. })
                ));
                let mut places = pool_status(p, "agent").places;
                places.sort_by(|x, y| x.token.cmp(&y.token));
                let mut expected = vec![a.clone(), b];
                expected.sort_by(|x, y| x.token.cmp(&y.token));
                assert_eq!(places, expected, "nothing changed");
                assert!(matches!(
                    p.transfer(&a, &run("c"), ::chrono::Duration::zero(), clock.now()),
                    Err(PoolError::InvalidLease(_))
                ));
            }

            /// `migrate` is idempotent, and a migrated store holds this build's version.
            #[test]
            fn migrate_is_idempotent() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                store.migrate().expect("first migrate");
                store.migrate().expect("second migrate");
                let v = store.schema_version().expect("schema_version");
                assert_eq!(v.expected, ::runkon_pool::POOL_SCHEMA_VERSION);
                assert_eq!(v.stored, Some(v.expected));
                assert!(v.is_current());
                assert!(!v.is_newer());

                // The store still works after a repeated migrate.
                let p: &dyn PoolStore = &store;
                assert!(acquire(p, "agent", &run("a"), 0, FakeClock::new().now()).is_some());
            }

            $($extra)*
        }
    };
    ($make_store:expr $(,)?) => {
        $crate::pool_store_conformance!(@module $make_store;);
    };
    ($make_store:expr, newer_schema: $open_newer:expr $(,)?) => {
        $crate::pool_store_conformance!(@module $make_store;
            /// A database migrated by a newer build is refused when opened the checked
            /// way, and `migrate` won't touch it.
            #[test]
            fn newer_schema_is_refused() {
                let (opened, raw) = ($open_newer)();
                assert!(
                    matches!(opened, Err(PoolError::NewerSchema { .. })),
                    "opening a newer schema must be refused"
                );
                let v = raw.schema_version().expect("schema_version");
                assert!(v.is_newer(), "the database must hold a newer version: {v:?}");
                assert!(
                    matches!(raw.migrate(), Err(PoolError::NewerSchema { .. })),
                    "migrate must refuse a newer schema"
                );
                assert_eq!(raw.schema_version().expect("schema_version"), v, "unchanged");
            }
        );
    };
}
