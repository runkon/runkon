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
///         reopen: |store: &SqlitePoolStore, specs| store.reopen(specs).unwrap(),
///         newer_schema: sqlite_newer_schema
///     );
/// }
/// ```
///
/// - `make_store` is a function or closure taking the `Vec<runkon_pool::PoolSpec>` a test
///   sizes its pools with, and returning a fresh store that implements `PoolStore` and
///   `SchemaStore`, owns its data (`'static`) and is already migrated.
/// - `reopen` (optional) is a function or closure taking `(&store, specs)` and returning
///   another store on the same data opened with `specs`, as a second process opening the
///   same database: it records `specs` as defaults. With it the suite checks that stores
///   opened with different specs agree on the stored capacity.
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
/// holder; `reinstate` over a full pool and a capacity of 0, ahead of waiters, removing the
/// holder's own waiter row, renewing a held or expired place and granting a reaped one anew;
/// re-acquiring returning the held place; `reacquire` keeping a place under its new step's
/// name, giving back only the places over the capacity (one by one and concurrently),
/// following temporary capacities, joining the line in grant order, doing what `acquire` does
/// for a holder with no place and changing nothing on an error; pattern
/// capacity per concrete key; unknown pools and invalid leases; times from the caller and
/// ULID tokens; `set_priority` reordering a waiter while keeping its `waiting_since`, and
/// returning `false` for a holder not waiting or holding a place; `set_capacity` raising,
/// lowering (taking no place back) and zeroing capacity, `reset_capacity` bringing back
/// the default, overrides on patterns and unknown keys, bad keys, and `status` reporting
/// default, override and capacity in force; `sized_by` naming the key or pattern in force;
/// an override's `until` ending it in every method that reads capacity, refused when not
/// after `now`, replaced by the next `set_capacity` and cleared by `reset_capacity`; `sizes`
/// listing every stored key and pattern with a capacity in force, also when no pool uses it,
/// and agreeing with `status`; `status_and_sizes` giving both; `granted_at` set by `acquire`,
/// `transfer` and a granting `reinstate`, and kept by `renew` and by `reinstate` of a held
/// place;
/// unlimited and external pools granting every `acquire` and `reacquire` at once with no
/// waiters, listing every holder with no capacity, naming every waiter grantable, refusing
/// `set_capacity` and `reset_capacity` and marking their places `external`;
/// process holders waiting in line with runs, joining with a waiter lease, renewing it
/// with `renew_wait` or `acquire`, being reaped once it runs out (never a waiter with no
/// lease), and renewing a reaped place as `Stale` without taking one;
/// idempotent migration; with `reopen`, stores
/// opened with different specs enforcing the stored capacity, the last open's defaults
/// winning without touching an override, a dropped default staying and a time limit holding
/// in each store, an open making a key unlimited (clearing its override) and a later one
/// limiting it again; and, with
/// `newer_schema`, refusing a newer schema.
#[macro_export]
macro_rules! pool_store_conformance {
    (@module $make_store:expr; $($extra:item)*) => {
        mod pool_conformance {
            #[allow(unused_imports)]
            use super::*;

            use ::runkon_pool::{
                Fenced, Holder, Place, PoolError, PoolKey, PoolSize, PoolSpec, PoolStatus,
                PoolStore, SchemaStore,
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

            fn pool_status(p: &dyn PoolStore, pool: &str, now: Time) -> PoolStatus {
                p.status(now)
                    .expect("status")
                    .into_iter()
                    .find(|s| s.pool.as_str() == pool)
                    .unwrap_or_else(|| PoolStatus {
                        pool: key(pool),
                        capacity: Some(0),
                        unlimited: false,
                        external: false,
                        default_capacity: None,
                        override_capacity: None,
                        override_until: None,
                        sized_by: None,
                        places: Vec::new(),
                        waiters: Vec::new(),
                    })
            }

            fn ids(holders: &[Holder]) -> Vec<String> {
                holders.iter().map(|h| h.id().to_string()).collect()
            }

            fn grantable_ids(p: &dyn PoolStore, pool: &str, now: Time) -> Vec<String> {
                ids(&p.grantable(&key(pool), now).expect("grantable"))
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
                let status = pool_status(p, "agent", clock.now());
                assert_eq!(status.capacity, Some(3));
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
                    ids(&pool_status(p, "agent", clock.now())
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
                    assert_eq!(grantable_ids(p, "agent", clock.now()), [*next]);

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
                assert!(pool_status(p, "agent", clock.now()).waiters.is_empty());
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
                assert!(grantable_ids(p, "agent", clock.now()).is_empty(), "a full pool grants none");
                assert!(p.release(&a).expect("release").is_applied());
                assert_eq!(grantable_ids(p, "agent", clock.now()), ["c"]);
                assert!(p.release(&b).expect("release").is_applied());
                assert_eq!(grantable_ids(p, "agent", clock.now()), ["c", "d"]);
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
                    assert_eq!(pool_status(p, "agent", clock.now()).places, vec![place.clone()], "unchanged");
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
                assert_eq!(pool_status(p, "agent", clock.now()).places, vec![renewed.clone()]);

                assert_eq!(p.release(&renewed).expect("release"), Fenced::Applied(()));
                assert!(pool_status(p, "agent", clock.now()).places.is_empty());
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
                assert!(pool_status(p, "agent", clock.now()).places.is_empty());
                assert_eq!(grantable_ids(p, "agent", clock.now()), ["b"]);

                assert_eq!(p.renew(&place, lease(), after).expect("renew"), Fenced::Stale);
                assert_eq!(p.release(&place).expect("release"), Fenced::Stale);

                let b = granted(p, "agent", &run("b"), after);
                assert!(p.reap_expired(after).expect("reap").is_empty(), "nothing left");
                assert_eq!(pool_status(p, "agent", clock.now()).places, vec![b]);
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
                assert!(grantable_ids(p, "agent", clock.now()).is_empty());
                assert_eq!(acquire(p, "agent", &run("a"), 0, after), Some(place.clone()));

                let renewed = p
                    .renew(&place, lease(), after)
                    .expect("renew")
                    .applied()
                    .expect("an expired, unreaped place renews");
                assert_eq!(renewed.lease_until, after + lease());
                assert_eq!(pool_status(p, "agent", clock.now()).places, vec![renewed]);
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
                let waiters = pool_status(p, "agent", clock.now()).waiters;
                assert_eq!(waiters.len(), 1, "one waiter row");
                assert_eq!(waiters[0].priority, 3, "the first priority is kept");
                assert_eq!(waiters[0].waiting_since, t0, "the first time is kept");

                assert_eq!(p.release(&place).expect("release"), Fenced::Applied(()));
                assert_eq!(p.release(&place).expect("release"), Fenced::Stale);
                let status = pool_status(p, "agent", clock.now());
                assert!(status.places.is_empty());
                assert_eq!(status.waiters.len(), 1, "release doesn't grant");

                assert!(p.cancel_wait(&key("agent"), &run("b")).expect("cancel_wait"));
                assert!(!p.cancel_wait(&key("agent"), &run("b")).expect("cancel_wait"));
                assert!(pool_status(p, "agent", clock.now()).waiters.is_empty());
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
                let status = pool_status(p, "agent", clock.now());
                assert_eq!(status.places, vec![place]);
                assert!(status.waiters.is_empty());
            }

            fn reacquire(
                p: &dyn PoolStore,
                pool: &str,
                holder: &Holder,
                priority: i64,
                now: Time,
            ) -> Option<Place> {
                p.reacquire(&key(pool), holder, priority, lease(), now)
                    .expect("reacquire")
            }

            /// `reacquire` in a pool that isn't over its capacity keeps the place, whoever
            /// waits, and stores the step that uses it now.
            #[test]
            fn reacquire_keeps_the_place_and_names_its_new_step() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let place = granted(p, "agent", &Holder::run("a", "build"), clock.now());
                assert_eq!(acquire(p, "agent", &run("ahead"), -5, clock.advance(1)), None);

                let kept = p
                    .reacquire(
                        &key("agent"),
                        &Holder::run("a", "test"),
                        9,
                        ::chrono::Duration::seconds(600),
                        clock.advance(30),
                    )
                    .expect("reacquire");
                let expected = Place {
                    holder: Holder::run("a", "test"),
                    ..place
                };
                assert_eq!(kept, Some(expected.clone()), "only the step changed");
                let status = pool_status(p, "agent", clock.now());
                assert_eq!(status.places, vec![expected.clone()]);
                assert_eq!(status.waiters.len(), 1, "the waiter got nothing");

                // Again, also once the lease ran out but before it is reaped.
                let after = expected.lease_until + ::chrono::Duration::seconds(1);
                let holder = Holder::run("a", "test");
                assert_eq!(reacquire(p, "agent", &holder, 0, after), Some(expected.clone()));
                assert!(p.renew(&expected, lease(), after).expect("renew").is_applied());
            }

            /// At a capacity of 0 `reacquire` gives the place back and puts the holder in
            /// line, and a raise makes it grantable again.
            #[test]
            fn reacquire_at_capacity_0_gives_the_place_back_and_waits() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let place = granted(p, "agent", &Holder::run("a", "build"), clock.now());
                p.set_capacity(&key("agent"), 0, None, clock.now()).expect("set_capacity");

                let asked = clock.advance(5);
                let holder = Holder::run("a", "test");
                assert_eq!(reacquire(p, "agent", &holder, 4, asked), None);
                assert_eq!(reacquire(p, "agent", &holder, 0, clock.advance(5)), None);
                let status = pool_status(p, "agent", clock.now());
                assert!(status.places.is_empty());
                assert_eq!(status.waiters.len(), 1);
                assert_eq!(status.waiters[0].holder, holder);
                assert_eq!(status.waiters[0].priority, 4);
                assert_eq!(status.waiters[0].waiting_since, asked);
                assert_eq!(p.release(&place).expect("release"), Fenced::Stale);

                p.set_capacity(&key("agent"), 1, None, clock.now()).expect("set_capacity");
                assert_eq!(grantable_ids(p, "agent", clock.now()), ["a"]);
                let again = reacquire(p, "agent", &holder, 0, clock.now()).expect("granted");
                assert_ne!(again.token, place.token);
                assert_eq!(again.granted_at, clock.now());
                assert!(pool_status(p, "agent", clock.now()).waiters.is_empty());
            }

            /// Of three holders in a pool lowered to 2, the first to ask gives way and the
            /// others keep their places.
            #[test]
            fn reacquire_takes_back_only_the_places_over_the_capacity() {
                let store = ($make_store)(specs(&[("agent", 3)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let [_, b, c] = ["a", "b", "c"].map(|id| granted(p, "agent", &run(id), clock.now()));
                p.set_capacity(&key("agent"), 2, None, clock.now()).expect("set_capacity");

                assert_eq!(reacquire(p, "agent", &run("a"), 0, clock.advance(1)), None);
                for _ in 0..2 {
                    let now = clock.advance(1);
                    assert_eq!(reacquire(p, "agent", &run("b"), 0, now), Some(b.clone()));
                    assert_eq!(reacquire(p, "agent", &run("c"), 0, now), Some(c.clone()));
                    assert_eq!(reacquire(p, "agent", &run("a"), 0, now), None);
                }
            }

            /// Three holders that ask at the same moment in a pool lowered to 2: exactly one
            /// gives way.
            #[test]
            fn concurrent_reacquires_take_back_only_the_places_over_the_capacity() {
                const HOLDERS: [&str; 3] = ["a", "b", "c"];
                let store = ::std::sync::Arc::new(($make_store)(specs(&[("agent", 3)])));
                let now = FakeClock::new().now();
                for id in HOLDERS {
                    granted(&*store, "agent", &run(id), now);
                }
                store.set_capacity(&key("agent"), 2, None, now).expect("set_capacity");

                let barrier = ::std::sync::Arc::new(::std::sync::Barrier::new(HOLDERS.len()));
                let handles = HOLDERS.map(|id| {
                    let store = ::std::sync::Arc::clone(&store);
                    let barrier = ::std::sync::Arc::clone(&barrier);
                    ::std::thread::spawn(move || {
                        barrier.wait();
                        reacquire(&*store, "agent", &run(id), 0, now)
                    })
                });
                let kept = handles
                    .into_iter()
                    .filter_map(|h| h.join().expect("reacquire thread"))
                    .count();
                assert_eq!(kept, 2, "exactly one holder gives way");
                let status = pool_status(&*store, "agent", now);
                assert_eq!(status.places.len(), 2);
                assert_eq!(status.waiters.len(), 1);
            }

            /// `reacquire` goes by the capacity in force at `now`: a temporary one counts
            /// until just before its `until`, and the default from then on.
            #[test]
            fn reacquire_goes_by_a_temporary_capacity_until_it_ends() {
                let store = ($make_store)(specs(&[("raised", 1), ("held", 1)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let until = now + ::chrono::Duration::hours(1);
                let last = until - ::chrono::Duration::microseconds(1);

                p.set_capacity(&key("raised"), 2, Some(until), now).expect("set_capacity");
                granted(p, "raised", &run("a"), now);
                granted(p, "raised", &run("b"), now);
                assert!(reacquire(p, "raised", &run("a"), 0, last).is_some());
                assert_eq!(reacquire(p, "raised", &run("a"), 0, until), None);
                assert!(reacquire(p, "raised", &run("b"), 0, until).is_some());

                let place = granted(p, "held", &run("a"), now);
                p.set_capacity(&key("held"), 0, Some(until), now).expect("set_capacity");
                assert_eq!(reacquire(p, "held", &run("a"), 0, until), Some(place));
                assert_eq!(reacquire(p, "held", &run("a"), 0, last), None);
                assert_eq!(grantable_ids(p, "held", until), ["a"]);
            }

            /// A holder that gives way ranks among the waiters by priority, then time.
            #[test]
            fn a_holder_that_gives_way_waits_in_grant_order() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                granted(p, "agent", &run("a"), clock.now());
                for (id, priority) in [("first", -1), ("earlier", 0), ("last", 5)] {
                    assert_eq!(acquire(p, "agent", &run(id), priority, clock.advance(1)), None);
                }
                p.set_capacity(&key("agent"), 0, None, clock.now()).expect("set_capacity");
                assert_eq!(reacquire(p, "agent", &run("a"), 0, clock.advance(1)), None);

                p.set_capacity(&key("agent"), 4, None, clock.now()).expect("set_capacity");
                assert_eq!(
                    grantable_ids(p, "agent", clock.now()),
                    ["first", "earlier", "a", "last"]
                );
            }

            /// With no place held, never taken or reaped, `reacquire` is `acquire`: it
            /// grants a free place, waits in a full pool and never overtakes.
            #[test]
            fn reacquire_without_a_place_is_acquire() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let t0 = clock.now();
                let a = reacquire(p, "agent", &run("a"), 0, t0).expect("the pool has room");
                assert_eq!(a.lease_until, t0 + lease());
                assert_eq!(a.granted_at, t0);
                assert_eq!(pool_status(p, "agent", t0).places, vec![a.clone()]);
                assert_eq!(reacquire(p, "agent", &run("b"), 2, t0), None);
                assert_eq!(pool_status(p, "agent", t0).waiters[0].priority, 2);

                let after = a.lease_until + ::chrono::Duration::seconds(1);
                assert_eq!(p.reap_expired(after).expect("reap").len(), 1);
                assert_eq!(
                    reacquire(p, "agent", &run("a"), 9, after),
                    None,
                    "b is ahead of the holder whose place was reaped"
                );
                assert!(reacquire(p, "agent", &run("b"), 0, after).is_some());
            }

            /// `reacquire` in an unknown pool or with a bad lease changes nothing.
            #[test]
            fn a_refused_reacquire_changes_nothing() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let until = now + ::chrono::Duration::hours(1);
                granted(p, "agent", &run("a"), now);
                p.set_capacity(&key("agent"), 0, None, now).expect("set_capacity");
                p.set_capacity(&key("simulator"), 1, Some(until), now).expect("set_capacity");
                granted(p, "simulator", &run("a"), now);
                let before = p.status(until).expect("status");

                for pool in ["nope", "simulator"] {
                    assert!(matches!(
                        p.reacquire(&key(pool), &Holder::run("a", "next"), 0, lease(), until),
                        Err(PoolError::UnknownPool(_))
                    ));
                }
                for bad in [::chrono::Duration::zero(), ::chrono::Duration::seconds(-5)] {
                    assert!(matches!(
                        p.reacquire(&key("agent"), &Holder::run("a", "next"), 0, bad, until),
                        Err(PoolError::InvalidLease(_))
                    ));
                }
                assert_eq!(p.status(until).expect("status"), before);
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

                assert_eq!(pool_status(p, "merge:a", now).capacity, Some(1));
                assert_eq!(pool_status(p, "merge:b", now).capacity, Some(1));
                assert_eq!(pool_status(p, "merge:main", now).capacity, Some(2));
                assert!(
                    p.status(now).expect("status").iter().all(|s| s.pool.as_str() != "merge:*"),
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
                    p.grantable(&key("nope"), clock.now()),
                    Err(PoolError::UnknownPool(_))
                ));
                for bad in [::chrono::Duration::zero(), ::chrono::Duration::seconds(-5)] {
                    assert!(matches!(
                        p.acquire(&key("agent"), &run("a"), 0, bad, now),
                        Err(PoolError::InvalidLease(_))
                    ));
                }
                let status = p.status(clock.now()).expect("status");
                assert_eq!(status.len(), 1, "only the exact spec is listed: {status:?}");
                assert!(status[0].places.is_empty() && status[0].waiters.is_empty());

                let place = granted(p, "agent", &run("a"), now);
                assert!(matches!(
                    p.renew(&place, ::chrono::Duration::zero(), clock.advance(1)),
                    Err(PoolError::InvalidLease(_))
                ));
                assert_eq!(pool_status(p, "agent", clock.now()).places, vec![place]);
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
                assert_eq!(pool_status(p, "agent", clock.now()).waiters[0].waiting_since, now);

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
                assert_eq!(p.grantable(&key("merge:main"), clock.now()).expect("grantable"), vec![second.clone()]);

                assert!(p.cancel_wait(&key("merge:main"), &second).expect("cancel_wait"));
                assert_eq!(p.grantable(&key("merge:main"), clock.now()).expect("grantable"), vec![third.clone()]);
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

                assert!(p.join(&key("agent"), &run("a"), 5, None, t0).expect("join"));
                let status = pool_status(p, "agent", clock.now());
                assert!(status.places.is_empty(), "join never grants");
                assert_eq!(status.waiters.len(), 1);
                assert_eq!(status.waiters[0].priority, 5);
                assert_eq!(status.waiters[0].waiting_since, t0);

                assert!(!p.join(&key("agent"), &run("a"), 1, None, clock.advance(5)).expect("join"));
                let status = pool_status(p, "agent", clock.now());
                assert_eq!(status.waiters[0].priority, 5, "the first row is kept");
                assert_eq!(status.waiters[0].waiting_since, t0);

                assert_eq!(grantable_ids(p, "agent", clock.now()), vec!["a".to_string()]);
                let place = granted(p, "agent", &run("a"), clock.now());
                assert!(pool_status(p, "agent", clock.now()).waiters.is_empty());
                assert!(!p.join(&key("agent"), &run("a"), 0, None, clock.now()).expect("join"));
                assert!(pool_status(p, "agent", clock.now()).waiters.is_empty(), "a holder doesn't wait");
                assert_eq!(pool_status(p, "agent", clock.now()).places, vec![place]);

                assert!(matches!(
                    p.join(&key("nope"), &run("a"), 0, None, clock.now()),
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
                let before = pool_status(p, "agent", clock.now()).waiters;
                let waiter_ids = || {
                    ids(&pool_status(p, "agent", clock.now())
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
                let status = pool_status(p, "agent", clock.now());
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
                assert_eq!(grantable_ids(p, "agent", clock.now()), ["b"]);

                assert!(!set("nobody", 0), "not waiting");
                let held = granted(p, "agent", &run("b"), clock.now());
                assert!(!set("b", 9), "holds a place");
                let status = pool_status(p, "agent", clock.now());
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
                assert!(p.join(&key("agent"), &run_holder, 0, None, clock.now()).expect("join"));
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

                let status = pool_status(p, "agent", clock.now());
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
                let mut places = pool_status(p, "agent", clock.now()).places;
                places.sort_by(|x, y| x.token.cmp(&y.token));
                let mut expected = vec![a.clone(), b];
                expected.sort_by(|x, y| x.token.cmp(&y.token));
                assert_eq!(places, expected, "nothing changed");
                assert!(matches!(
                    p.transfer(&a, &run("c"), ::chrono::Duration::zero(), clock.now()),
                    Err(PoolError::InvalidLease(_))
                ));
            }

            /// `reinstate` grants a place over a full pool; nobody else is granted until the
            /// count is below the capacity.
            #[test]
            fn reinstate_grants_over_a_full_pool() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let a = granted(p, "agent", &run("a"), clock.now());
                let now = clock.advance(5);
                let b = p
                    .reinstate(&key("agent"), &run("b"), lease(), now)
                    .expect("reinstate");
                assert_eq!(b.pool, key("agent"));
                assert_eq!(b.holder, run("b"));
                assert_eq!(b.generation, a.generation + 1);
                assert_eq!(b.lease_until, now + lease());
                assert_eq!(pool_status(p, "agent", clock.now()).places, vec![a.clone(), b.clone()]);

                assert_eq!(acquire(p, "agent", &run("c"), 0, now), None);
                assert!(grantable_ids(p, "agent", clock.now()).is_empty());
                assert!(p.release(&a).expect("release").is_applied());
                assert!(grantable_ids(p, "agent", clock.now()).is_empty(), "b still fills the pool");
                assert_eq!(acquire(p, "agent", &run("c"), 0, now), None);
                assert!(p.release(&b).expect("release").is_applied());
                assert_eq!(grantable_ids(p, "agent", clock.now()), ["c"]);
                assert!(acquire(p, "agent", &run("c"), 0, now).is_some());
            }

            /// `reinstate` grants a place in a pool of capacity 0, which still grants
            /// nobody else.
            #[test]
            fn reinstate_grants_in_a_pool_of_zero() {
                let store = ($make_store)(specs(&[("agent", 0)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let a = p
                    .reinstate(&key("agent"), &run("a"), lease(), now)
                    .expect("reinstate");
                assert_eq!(a.generation, 1);
                assert_eq!(pool_status(p, "agent", now).places, vec![a.clone()]);
                assert_eq!(acquire(p, "agent", &run("b"), 0, now), None);
                assert!(p.release(&a).expect("release").is_applied());
                assert!(grantable_ids(p, "agent", now).is_empty());
            }

            /// `reinstate` goes ahead of a waiter ranked first, whose row is kept, and
            /// removes the holder's own waiter row.
            #[test]
            fn reinstate_passes_the_line_by() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let first = clock.now();
                assert!(p.join(&key("agent"), &run("first"), 0, None, first).expect("join"));
                let now = clock.advance(1);
                assert!(p.join(&key("agent"), &run("a"), 5, None, now).expect("join"));

                let a = p
                    .reinstate(&key("agent"), &run("a"), lease(), now)
                    .expect("reinstate");
                let status = pool_status(p, "agent", clock.now());
                assert_eq!(status.places, vec![a.clone()]);
                assert_eq!(status.waiters.len(), 1, "only a's own row is gone");
                assert_eq!(status.waiters[0].holder, run("first"));
                assert_eq!(status.waiters[0].priority, 0);
                assert_eq!(status.waiters[0].waiting_since, first);
                assert!(p.release(&a).expect("release").is_applied());
                assert_eq!(grantable_ids(p, "agent", clock.now()), ["first"]);
            }

            /// `reinstate` on a held place, also one whose lease ran out, only extends its
            /// lease: the token, generation and step or phase stay.
            #[test]
            fn reinstate_renews_a_held_place() {
                let store = ($make_store)(specs(&[("merge", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let place = granted(p, "merge", &Holder::queue_item("i", "merge"), clock.now());
                let holder = Holder::queue_item("i", "other-phase");
                // Once while the lease holds, once after it ran out.
                for secs in [10, 600] {
                    let now = clock.advance(secs);
                    let renewed = p
                        .reinstate(&key("merge"), &holder, lease(), now)
                        .expect("reinstate");
                    let expected = Place {
                        lease_until: now + lease(),
                        ..place.clone()
                    };
                    assert_eq!(renewed, expected);
                    assert_eq!(pool_status(p, "merge", clock.now()).places, vec![expected]);
                }
                // The first copy is still good.
                assert!(p.release(&place).expect("release").is_applied());
            }

            /// `reinstate` after the place was reaped grants a new one, and the old copy
            /// stays stale.
            #[test]
            fn reinstate_after_a_reap_fences_the_old_copy() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let old = granted(p, "agent", &run("a"), clock.now());
                let now = clock.advance(600);
                assert_eq!(p.reap_expired(now).expect("reap"), vec![old.clone()]);

                let new = p
                    .reinstate(&key("agent"), &run("a"), lease(), now)
                    .expect("reinstate");
                ::ulid::Ulid::from_string(&new.token).expect("the token is a ULID");
                assert_ne!(new.token, old.token);
                assert!(p.renew(&old, lease(), now).expect("renew").is_stale());
                assert!(p.release(&old).expect("release").is_stale());
                assert_eq!(pool_status(p, "agent", clock.now()).places, vec![new.clone()]);
                assert!(p.renew(&new, lease(), now).expect("renew").is_applied());
            }

            /// `reinstate` in an unknown pool or with an invalid lease is an error that
            /// changes nothing.
            #[test]
            fn reinstate_errors_change_nothing() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let place = granted(p, "agent", &run("a"), clock.now());
                assert_eq!(acquire(p, "agent", &run("b"), 0, clock.now()), None);
                let before = p.status(clock.now()).expect("status");
                let now = clock.advance(1);

                assert!(matches!(
                    p.reinstate(&key("nope"), &run("a"), lease(), now),
                    Err(PoolError::UnknownPool(_))
                ));
                for bad in [::chrono::Duration::zero(), ::chrono::Duration::seconds(-5)] {
                    for holder in [&place.holder, &run("b")] {
                        assert!(matches!(
                            p.reinstate(&key("agent"), holder, bad, now),
                            Err(PoolError::InvalidLease(_))
                        ));
                    }
                }
                assert_eq!(p.status(clock.now()).expect("status"), before);
            }

            /// The lease `reinstate` sets comes from the caller's time, truncated to whole
            /// microseconds, on a new place and on a held one.
            #[test]
            fn reinstate_takes_its_time_from_the_caller() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let micros = FakeClock::new().now() + ::chrono::Duration::microseconds(123_456);
                for secs in [0, 1] {
                    let now = micros + ::chrono::Duration::seconds(secs);
                    let nanos = now + ::chrono::Duration::nanoseconds(789);
                    let place = p
                        .reinstate(&key("agent"), &run("a"), lease(), nanos)
                        .expect("reinstate");
                    assert_eq!(place.lease_until, now + lease());
                    assert_eq!(pool_status(p, "agent", now).places, vec![place]);
                }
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

            /// The capacity in force, default and override `status` reports for `pool`.
            fn capacities(
                p: &dyn PoolStore,
                pool: &str,
                now: Time,
            ) -> (u32, Option<u32>, Option<u32>) {
                let s = pool_status(p, pool, now);
                let capacity = s.capacity.expect("a limited pool");
                (capacity, s.default_capacity, s.override_capacity)
            }

            /// Raising capacity makes waiters grantable at once, in grant order, with no
            /// reopen; `acquire` then grants them.
            #[test]
            fn set_capacity_up_makes_waiters_grantable_in_grant_order() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                granted(p, "agent", &run("a"), clock.now());
                for (id, priority) in [("b", 2), ("c", 1), ("d", 3)] {
                    assert_eq!(acquire(p, "agent", &run(id), priority, clock.advance(1)), None);
                }
                assert!(grantable_ids(p, "agent", clock.now()).is_empty());

                p.set_capacity(&key("agent"), 3, None, clock.now()).expect("set_capacity");
                assert_eq!(grantable_ids(p, "agent", clock.now()), ["c", "b"]);
                assert!(acquire(p, "agent", &run("c"), 1, clock.now()).is_some());
                assert!(acquire(p, "agent", &run("b"), 2, clock.now()).is_some());
                assert_eq!(acquire(p, "agent", &run("d"), 3, clock.now()), None);
                assert_eq!(capacities(p, "agent", clock.now()), (3, Some(1), Some(3)));
                assert_eq!(pool_status(p, "agent", clock.now()).places.len(), 3);
            }

            /// Lowering capacity takes no place back: holders keep (and renew) their
            /// places, and new holders wait until the count is below the new capacity.
            #[test]
            fn set_capacity_down_takes_no_place_back() {
                let store = ($make_store)(specs(&[("agent", 3)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let a = granted(p, "agent", &run("a"), clock.now());
                let b = granted(p, "agent", &run("b"), clock.now());
                let c = granted(p, "agent", &run("c"), clock.now());

                p.set_capacity(&key("agent"), 1, None, clock.now()).expect("set_capacity");
                let status = pool_status(p, "agent", clock.now());
                assert_eq!(status.capacity, Some(1));
                assert_eq!(status.places.len(), 3, "no place is taken back");
                assert!(p.renew(&c, lease(), clock.advance(1)).expect("renew").is_applied());
                assert_eq!(acquire(p, "agent", &run("d"), 0, clock.advance(1)), None);
                assert!(grantable_ids(p, "agent", clock.now()).is_empty());

                assert!(p.release(&a).expect("release").is_applied());
                assert!(p.release(&b).expect("release").is_applied());
                assert_eq!(acquire(p, "agent", &run("e"), 0, clock.advance(1)), None);
                assert!(grantable_ids(p, "agent", clock.now()).is_empty(), "one place is still held");

                let c = pool_status(p, "agent", clock.now()).places.remove(0);
                assert!(p.release(&c).expect("release").is_applied());
                assert_eq!(grantable_ids(p, "agent", clock.now()), ["d"]);
                assert!(acquire(p, "agent", &run("d"), 0, clock.now()).is_some());
                assert_eq!(acquire(p, "agent", &run("e"), 0, clock.now()), None);
            }

            /// A capacity of 0 holds every new `acquire`; places already held renew.
            #[test]
            fn set_capacity_zero_holds_every_new_acquire() {
                let store = ($make_store)(specs(&[("agent", 2)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let a = granted(p, "agent", &run("a"), clock.now());

                p.set_capacity(&key("agent"), 0, None, clock.now()).expect("set_capacity");
                assert_eq!(acquire(p, "agent", &run("b"), 0, clock.advance(1)), None);
                assert!(grantable_ids(p, "agent", clock.now()).is_empty());
                assert!(p.renew(&a, lease(), clock.advance(1)).expect("renew").is_applied());
                let a = pool_status(p, "agent", clock.now()).places.remove(0);
                assert!(p.release(&a).expect("release").is_applied());
                assert!(grantable_ids(p, "agent", clock.now()).is_empty(), "an empty pool of 0 grants none");
                assert_eq!(acquire(p, "agent", &run("b"), 0, clock.now()), None);
                assert_eq!(capacities(p, "agent", clock.now()), (0, Some(2), Some(0)));
            }

            /// `reset_capacity` clears the override, so the default applies again; a
            /// second reset returns `false`.
            #[test]
            fn reset_capacity_brings_back_the_default() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();

                p.set_capacity(&key("agent"), 5, None, clock.now()).expect("set_capacity");
                assert_eq!(capacities(p, "agent", clock.now()), (5, Some(1), Some(5)));
                granted(p, "agent", &run("a"), clock.now());
                granted(p, "agent", &run("b"), clock.now());

                assert!(p.reset_capacity(&key("agent"), clock.now()).expect("reset_capacity"));
                assert_eq!(capacities(p, "agent", clock.now()), (1, Some(1), None));
                assert_eq!(pool_status(p, "agent", clock.now()).places.len(), 2, "no place is taken back");
                assert_eq!(acquire(p, "agent", &run("c"), 0, clock.now()), None);
                assert!(!p.reset_capacity(&key("agent"), clock.now()).expect("reset_capacity"));
                assert_eq!(capacities(p, "agent", clock.now()), (1, Some(1), None));
            }

            /// An override on a pattern sizes each concrete key it matches, and an exact
            /// key still beats it.
            #[test]
            fn an_override_on_a_pattern_applies_per_concrete_key_and_exact_still_wins() {
                let store = ($make_store)(specs(&[("merge:*", 2), ("merge:main", 3)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();

                p.set_capacity(&key("merge:*"), 0, None, now).expect("set_capacity");
                assert_eq!(acquire(p, "merge:a", &run("a1"), 0, now), None);
                assert_eq!(acquire(p, "merge:b", &run("b1"), 0, now), None);
                assert!(acquire(p, "merge:main", &run("m1"), 0, now).is_some());
                assert_eq!(capacities(p, "merge:a", now), (0, Some(2), Some(0)));
                assert_eq!(capacities(p, "merge:main", now), (3, Some(3), None));
                assert!(
                    p.status(now).expect("status").iter().all(|s| s.pool.as_str() != "merge:*"),
                    "a pattern is listed only through its concrete keys"
                );

                p.set_capacity(&key("merge:*"), 1, None, now).expect("set_capacity");
                assert_eq!(grantable_ids(p, "merge:a", now), ["a1"]);
                assert!(p.reset_capacity(&key("merge:*"), now).expect("reset_capacity"));
                assert_eq!(capacities(p, "merge:b", now), (2, Some(2), None));
            }

            /// `set_capacity` on a key nothing sizes makes it known, and resetting it
            /// forgets the key again.
            #[test]
            fn set_capacity_on_an_unknown_key_makes_it_known_and_reset_forgets_it() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                assert!(matches!(
                    p.acquire(&key("simulator"), &run("a"), 0, lease(), now),
                    Err(PoolError::UnknownPool(_))
                ));

                p.set_capacity(&key("simulator"), 1, None, now).expect("set_capacity");
                let place = granted(p, "simulator", &run("a"), now);
                assert_eq!(capacities(p, "simulator", now), (1, None, Some(1)));
                assert!(p.release(&place).expect("release").is_applied());

                p.set_capacity(&key("lane:*"), 1, None, now).expect("set_capacity on a pattern");
                assert!(acquire(p, "lane:x", &run("x"), 0, now).is_some());

                assert!(p.reset_capacity(&key("simulator"), now).expect("reset_capacity"));
                assert!(matches!(
                    p.acquire(&key("simulator"), &run("a"), 0, lease(), now),
                    Err(PoolError::UnknownPool(_))
                ));
                assert!(matches!(
                    p.grantable(&key("simulator"), now),
                    Err(PoolError::UnknownPool(_))
                ));
                assert!(
                    p.status(now).expect("status").iter().all(|s| s.pool.as_str() != "simulator"),
                    "a forgotten key with no rows isn't listed"
                );
                assert!(!p.reset_capacity(&key("nothing"), now).expect("reset_capacity"));
            }

            /// An empty key, or a `*` anywhere but at the end, is `InvalidSpec` for both
            /// `set_capacity` and `reset_capacity`, and changes nothing.
            #[test]
            fn bad_capacity_keys_are_invalid_specs() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let before = p.status(now).expect("status");
                for bad in ["", "me*rge", "*:x"] {
                    assert!(matches!(
                        p.set_capacity(&key(bad), 1, None, now),
                        Err(PoolError::InvalidSpec(_))
                    ));
                    assert!(matches!(
                        p.reset_capacity(&key(bad), now),
                        Err(PoolError::InvalidSpec(_))
                    ));
                }
                assert_eq!(p.status(now).expect("status"), before, "nothing changed");
            }

            /// `status` lists every exact key with its capacity in force, default and
            /// override, whether or not it is in use.
            #[test]
            fn status_shows_default_override_and_capacity() {
                let store = ($make_store)(specs(&[("agent", 2), ("check", 1)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                p.set_capacity(&key("check"), 4, None, now).expect("set_capacity");
                let listed: Vec<(String, Option<u32>, Option<u32>, Option<u32>)> = p
                    .status(now)
                    .expect("status")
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
                        ("agent".to_string(), Some(2), Some(2), None),
                        ("check".to_string(), Some(4), Some(1), Some(4)),
                    ]
                );
            }

            /// What sizes `pool`, as `status` reports it.
            fn sized_by(p: &dyn PoolStore, pool: &str, now: Time) -> Option<String> {
                pool_status(p, pool, now).sized_by.map(|k| k.to_string())
            }

            /// `sized_by` names the key or pattern whose override or default is in force.
            #[test]
            fn sized_by_names_the_key_or_pattern_in_force() {
                let store = ($make_store)(specs(&[
                    ("agent", 2),
                    ("check", 1),
                    ("merge:*", 1),
                    ("lane:*", 1),
                ]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                p.set_capacity(&key("check"), 3, None, now).expect("set_capacity");
                p.set_capacity(&key("lane:*"), 4, None, now).expect("set_capacity");
                p.set_capacity(&key("gone"), 1, None, now).expect("set_capacity");
                for pool in ["merge:a", "lane:a", "gone"] {
                    granted(p, pool, &run("a"), now);
                }
                // A pool that still holds a place but that nothing sizes any more.
                assert!(p.reset_capacity(&key("gone"), now).expect("reset_capacity"));

                for (pool, capacity, by) in [
                    ("agent", 2, Some("agent")),
                    ("check", 3, Some("check")),
                    ("merge:a", 1, Some("merge:*")),
                    ("lane:a", 4, Some("lane:*")),
                    ("gone", 0, None),
                ] {
                    assert_eq!(sized_by(p, pool, now).as_deref(), by, "{pool}");
                    assert_eq!(pool_status(p, pool, now).capacity, Some(capacity), "{pool}");
                }
                assert_eq!(pool_status(p, "gone", now).places.len(), 1);
            }

            /// An exact key with only a default beats a pattern with an override, in
            /// `sized_by` as in `acquire`.
            #[test]
            fn an_exact_default_beats_a_patterns_override() {
                let store = ($make_store)(specs(&[("merge:*", 1), ("merge:main", 1)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                p.set_capacity(&key("merge:*"), 2, None, now).expect("set_capacity");

                assert!(acquire(p, "merge:main", &run("a"), 0, now).is_some());
                assert_eq!(acquire(p, "merge:main", &run("b"), 0, now), None);
                assert_eq!(capacities(p, "merge:main", now), (1, Some(1), None));
                assert_eq!(sized_by(p, "merge:main", now).as_deref(), Some("merge:main"));

                assert!(acquire(p, "merge:a", &run("a"), 0, now).is_some());
                assert!(acquire(p, "merge:a", &run("b"), 0, now).is_some());
                assert_eq!(sized_by(p, "merge:a", now).as_deref(), Some("merge:*"));
            }

            /// A raised capacity counts until just before its `until`; from then on
            /// `acquire`, `grantable` and `status` use the default, and no place is taken
            /// back.
            #[test]
            fn a_raise_past_its_until_no_longer_counts() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let until = now + ::chrono::Duration::hours(1);
                let last = until - ::chrono::Duration::microseconds(1);
                p.set_capacity(&key("agent"), 3, Some(until), now).expect("set_capacity");

                let a = granted(p, "agent", &run("a"), now);
                granted(p, "agent", &run("b"), last);
                assert_eq!(pool_status(p, "agent", last).override_until, Some(until));
                assert_eq!(capacities(p, "agent", last), (3, Some(1), Some(3)));
                assert!(p.join(&key("agent"), &run("c"), 0, None, last).expect("join"));
                assert_eq!(grantable_ids(p, "agent", last), ["c"]);

                for later in [until, until + ::chrono::Duration::days(30)] {
                    assert!(grantable_ids(p, "agent", later).is_empty());
                    assert_eq!(acquire(p, "agent", &run("c"), 0, later), None);
                    assert_eq!(capacities(p, "agent", later), (1, Some(1), None));
                    let status = pool_status(p, "agent", later);
                    assert_eq!(status.override_until, None);
                    assert_eq!(status.sized_by, Some(key("agent")));
                    assert_eq!(status.places.len(), 2, "no place is taken back");
                }
                assert!(p.release(&a).expect("release").is_applied());
                assert!(grantable_ids(p, "agent", until).is_empty(), "b still fills the pool");

                // Reading at a later time removed nothing: the caller's time decides.
                assert_eq!(capacities(p, "agent", last), (3, Some(1), Some(3)));
            }

            /// A hold at 0 ends by itself at its `until`: the waiters are grantable again.
            #[test]
            fn a_hold_past_its_until_no_longer_counts() {
                let store = ($make_store)(specs(&[("merge:*", 1)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let until = now + ::chrono::Duration::hours(1);
                let last = until - ::chrono::Duration::microseconds(1);
                p.set_capacity(&key("merge:*"), 0, Some(until), now).expect("set_capacity");

                assert_eq!(acquire(p, "merge:a", &run("a"), 0, now), None);
                assert_eq!(acquire(p, "merge:a", &run("a"), 0, last), None);
                assert!(grantable_ids(p, "merge:a", last).is_empty());
                assert_eq!(capacities(p, "merge:a", last), (0, Some(1), Some(0)));
                assert_eq!(pool_status(p, "merge:a", last).override_until, Some(until));

                assert_eq!(grantable_ids(p, "merge:a", until), ["a"]);
                assert_eq!(capacities(p, "merge:a", until), (1, Some(1), None));
                assert!(acquire(p, "merge:a", &run("a"), 0, until).is_some());
            }

            /// Once the override of an exact key with no default ends, a matching pattern
            /// sizes the pool; with none it is unknown to every method.
            #[test]
            fn an_expired_override_with_no_default_falls_through_or_is_unknown() {
                let store = ($make_store)(specs(&[("merge:*", 2)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let until = now + ::chrono::Duration::hours(1);
                for pool in ["merge:a", "simulator"] {
                    p.set_capacity(&key(pool), 1, Some(until), now).expect("set_capacity");
                    granted(p, pool, &run("a"), now);
                    assert_eq!(acquire(p, pool, &run("b"), 0, now), None);
                    assert_eq!(sized_by(p, pool, now).as_deref(), Some(pool));
                }

                assert_eq!(sized_by(p, "merge:a", until).as_deref(), Some("merge:*"));
                assert_eq!(grantable_ids(p, "merge:a", until), ["b"]);
                assert!(acquire(p, "merge:a", &run("b"), 0, until).is_some());

                let simulator = key("simulator");
                let before = pool_status(p, "simulator", until);
                assert_eq!(before.sized_by, None);
                assert_eq!(capacities(p, "simulator", until), (0, None, None));
                assert!(matches!(
                    p.acquire(&simulator, &run("b"), 0, lease(), until),
                    Err(PoolError::UnknownPool(_))
                ));
                assert!(matches!(
                    p.grantable(&simulator, until),
                    Err(PoolError::UnknownPool(_))
                ));
                assert!(matches!(
                    p.join(&simulator, &run("c"), 0, None, until),
                    Err(PoolError::UnknownPool(_))
                ));
                assert!(matches!(
                    p.reinstate(&simulator, &run("a"), lease(), until),
                    Err(PoolError::UnknownPool(_))
                ));
                assert!(matches!(
                    p.set_priority(&simulator, &run("b"), 5, until),
                    Err(PoolError::UnknownPool(_))
                ));
                assert_eq!(pool_status(p, "simulator", until), before, "nothing changed");

                // With no rows left, the key is listed only while its override counts.
                assert!(p.release(&before.places[0]).expect("release").is_applied());
                assert!(p.cancel_wait(&simulator, &run("b")).expect("cancel_wait"));
                let listed = |at| {
                    p.status(at).expect("status").iter().any(|s| s.pool == simulator)
                };
                assert!(listed(now));
                assert!(!listed(until));
            }

            /// An `until` that isn't after `now` (to the microsecond), or that is past the
            /// year 9999, is refused and leaves the earlier override as it was.
            #[test]
            fn an_until_not_after_now_is_refused_and_changes_nothing() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let until = now + ::chrono::Duration::hours(1);
                let refused = |pool: &str| {
                    for bad in [
                        now - ::chrono::Duration::hours(1),
                        now,
                        now + ::chrono::Duration::nanoseconds(900),
                        now + ::chrono::Duration::days(365 * 8000),
                    ] {
                        assert!(
                            matches!(
                                p.set_capacity(&key(pool), 7, Some(bad), now),
                                Err(PoolError::InvalidUntil(_))
                            ),
                            "{pool} until {bad}"
                        );
                    }
                };

                let before = p.status(now).expect("status");
                refused("agent");
                refused("simulator");
                assert_eq!(p.status(now).expect("status"), before);

                p.set_capacity(&key("agent"), 3, Some(until), now).expect("set_capacity");
                let before = p.status(now).expect("status");
                refused("agent");
                assert_eq!(p.status(now).expect("status"), before);
                assert_eq!(before[0].override_until, Some(until));
            }

            /// An `until` is kept to whole microseconds.
            #[test]
            fn an_until_is_truncated_to_microseconds() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let until = now + ::chrono::Duration::microseconds(1_500_001);
                let finer = until + ::chrono::Duration::nanoseconds(789);
                p.set_capacity(&key("agent"), 2, Some(finer), now).expect("set_capacity");
                assert_eq!(pool_status(p, "agent", now).override_until, Some(until));
                assert_eq!(capacities(p, "agent", until), (1, Some(1), None));
            }

            /// Each `set_capacity` replaces the whole override, its time limit included.
            #[test]
            fn set_capacity_replaces_an_earlier_time_limit() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let soon = now + ::chrono::Duration::minutes(5);
                let late = now + ::chrono::Duration::hours(5);

                p.set_capacity(&key("agent"), 2, Some(soon), now).expect("set_capacity");
                p.set_capacity(&key("agent"), 3, Some(late), now).expect("set_capacity");
                assert_eq!(pool_status(p, "agent", soon).override_until, Some(late));
                assert_eq!(capacities(p, "agent", soon), (3, Some(1), Some(3)));
                assert_eq!(capacities(p, "agent", late), (1, Some(1), None));

                p.set_capacity(&key("agent"), 4, None, now).expect("set_capacity");
                assert_eq!(pool_status(p, "agent", late).override_until, None);
                assert_eq!(capacities(p, "agent", late), (4, Some(1), Some(4)));

                // One that has ended is replaced like any other.
                p.set_capacity(&key("agent"), 2, Some(soon), now).expect("set_capacity");
                p.set_capacity(&key("agent"), 5, Some(late), soon).expect("set_capacity");
                assert_eq!(capacities(p, "agent", soon), (5, Some(1), Some(5)));
            }

            /// `reset_capacity` before the `until` clears the override and its limit; from
            /// the `until` on there is none to clear, so it returns `false`.
            #[test]
            fn reset_capacity_before_and_after_the_until() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let until = now + ::chrono::Duration::hours(1);

                for pool in ["agent", "lane:*"] {
                    p.set_capacity(&key(pool), 2, Some(until), now).expect("set_capacity");
                    assert!(p.reset_capacity(&key(pool), now).expect("reset_capacity"));
                    assert!(!p.reset_capacity(&key(pool), now).expect("reset_capacity"));

                    p.set_capacity(&key(pool), 2, Some(until), now).expect("set_capacity");
                    assert!(!p.reset_capacity(&key(pool), until).expect("reset_capacity"));
                    // The leftover is gone, whatever the time.
                    assert!(!p.reset_capacity(&key(pool), now).expect("reset_capacity"));
                }
                assert_eq!(capacities(p, "agent", now), (1, Some(1), None));
                assert_eq!(pool_status(p, "agent", now).override_until, None);
            }

            /// The entry `sizes` is expected to have for a key with this default and
            /// override.
            fn size(
                k: &str,
                default_capacity: Option<u32>,
                live: Option<(u32, Option<Time>)>,
            ) -> PoolSize {
                let override_capacity = live.map(|(capacity, _)| capacity);
                PoolSize {
                    key: key(k),
                    capacity: Some(override_capacity.or(default_capacity).expect("a capacity")),
                    unlimited: false,
                    external: false,
                    default_capacity,
                    override_capacity,
                    override_until: live.and_then(|(_, until)| until),
                }
            }

            /// `sizes` lists every stored key and pattern in key order, each with its own
            /// default, override and time limit, though no pool is in use.
            #[test]
            fn sizes_lists_stored_keys_and_patterns_nobody_uses() {
                let store = ($make_store)(specs(&[("merge:*", 1), ("agent", 2), ("merge:main", 3)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let until = now + ::chrono::Duration::hours(1);
                assert_eq!(
                    p.sizes(now).expect("sizes"),
                    [
                        size("agent", Some(2), None),
                        size("merge:*", Some(1), None),
                        size("merge:main", Some(3), None),
                    ]
                );

                p.set_capacity(&key("merge:*"), 4, Some(until), now).expect("set_capacity");
                p.set_capacity(&key("agent"), 0, None, now).expect("set_capacity");
                p.set_capacity(&key("lane:*"), 5, None, now).expect("set_capacity");
                assert_eq!(
                    p.sizes(now).expect("sizes"),
                    [
                        size("agent", Some(2), Some((0, None))),
                        size("lane:*", None, Some((5, None))),
                        size("merge:*", Some(1), Some((4, Some(until)))),
                        size("merge:main", Some(3), None),
                    ]
                );
            }

            /// `sizes` ignores an override from its `until` on, and leaves out a key that has
            /// nothing else; a read at an earlier time still has both. A reset forgets a key
            /// with no default.
            #[test]
            fn sizes_leaves_out_what_no_longer_counts() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let until = now + ::chrono::Duration::hours(1);
                for k in ["agent", "lane:*", "simulator"] {
                    p.set_capacity(&key(k), 2, Some(until), now).expect("set_capacity");
                }
                let live = Some((2, Some(until)));
                let before = [
                    size("agent", Some(1), live),
                    size("lane:*", None, live),
                    size("simulator", None, live),
                ];
                assert_eq!(p.sizes(now).expect("sizes"), before);
                assert_eq!(p.sizes(until).expect("sizes"), [size("agent", Some(1), None)]);
                assert_eq!(p.sizes(now).expect("sizes"), before, "a read removes nothing");

                for k in ["agent", "lane:*", "simulator"] {
                    assert!(p.reset_capacity(&key(k), now).expect("reset_capacity"));
                }
                assert_eq!(p.sizes(now).expect("sizes"), [size("agent", Some(1), None)]);
            }

            /// `status_and_sizes` gives what `status` and `sizes` give at the same time, with
            /// places, waiters and an override with a time limit, before and after it.
            #[test]
            fn status_and_sizes_is_status_and_sizes() {
                let store = ($make_store)(specs(&[("agent", 1), ("merge:*", 1)]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let until = now + ::chrono::Duration::hours(1);
                assert_eq!(
                    p.status_and_sizes(now).expect("status_and_sizes"),
                    (p.status(now).expect("status"), p.sizes(now).expect("sizes")),
                    "nothing held"
                );
                granted(p, "agent", &run("a"), now);
                assert!(acquire(p, "agent", &run("b"), 0, now).is_none(), "b waits");
                p.set_capacity(&key("merge:*"), 2, Some(until), now).expect("set_capacity");
                granted(p, "merge:a", &run("c"), now);
                for at in [now, until] {
                    let (status, sizes) = p.status_and_sizes(at).expect("status_and_sizes");
                    assert_eq!(status, p.status(at).expect("status"), "{at}");
                    assert_eq!(sizes, p.sizes(at).expect("sizes"), "{at}");
                    assert_eq!(status.len(), 2, "{status:?}");
                    assert_eq!(status[0].waiters.len(), 1, "{status:?}");
                }
            }

            /// For each pool in use, the entry of `sizes` that sizes it is the one `status`
            /// names, with the same numbers. A pool nothing sizes is only in `status`.
            #[test]
            fn sizes_agrees_with_status() {
                let store = ($make_store)(specs(&[
                    ("agent", 2),
                    ("merge:*", 1),
                    ("merge:main", 3),
                    ("merge:repo/*", 4),
                ]));
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let until = now + ::chrono::Duration::hours(1);
                p.set_capacity(&key("merge:*"), 5, Some(until), now).expect("set_capacity");
                p.set_capacity(&key("merge:b"), 6, Some(until), now).expect("set_capacity");
                p.set_capacity(&key("gone"), 1, Some(until), now).expect("set_capacity");
                for pool in ["agent", "merge:a", "merge:b", "merge:main", "merge:repo/x", "gone"] {
                    granted(p, pool, &run("a"), now);
                }

                for (at, b, gone) in [(now, Some("merge:b"), Some("gone")), (until, Some("merge:*"), None)] {
                    let sizes = p.sizes(at).expect("sizes");
                    for (pool, expected) in [
                        ("agent", Some("agent")),
                        ("merge:a", Some("merge:*")),
                        ("merge:b", b),
                        ("merge:main", Some("merge:main")),
                        ("merge:repo/x", Some("merge:repo/*")),
                        ("gone", gone),
                    ] {
                        let status = pool_status(p, pool, at);
                        let sizing = PoolSize::sizing(&sizes, &key(pool));
                        assert_eq!(sizing.map(|s| s.key.as_str()), expected, "{pool}");
                        assert_eq!(status.sized_by.as_ref(), sizing.map(|s| &s.key), "{pool}");
                        let Some(sizing) = sizing else { continue };
                        assert_eq!(
                            (
                                status.capacity,
                                status.default_capacity,
                                status.override_capacity,
                                status.override_until,
                            ),
                            (
                                sizing.capacity,
                                sizing.default_capacity,
                                sizing.override_capacity,
                                sizing.override_until,
                            ),
                            "{pool}"
                        );
                    }
                }
            }

            /// The `granted_at` that `status` reports for `pool`'s only place.
            fn granted_at(p: &dyn PoolStore, pool: &str, now: Time) -> Time {
                let places = pool_status(p, pool, now).places;
                assert_eq!(places.len(), 1, "{pool} has one place");
                places[0].granted_at
            }

            /// `acquire` sets `granted_at` to the caller's `now`, in whole microseconds. A
            /// repeated `acquire`, a `renew` and a `reinstate` of the held place keep it.
            #[test]
            fn granted_at_stays_while_the_place_is_held() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let t0 = FakeClock::new().now() + ::chrono::Duration::microseconds(123_456);
                let later = |secs| t0 + ::chrono::Duration::seconds(secs);

                let place = granted(
                    p,
                    "agent",
                    &run("a"),
                    t0 + ::chrono::Duration::nanoseconds(789),
                );
                assert_eq!(place.granted_at, t0);
                assert_eq!(granted_at(p, "agent", t0), t0);

                assert_eq!(granted(p, "agent", &run("a"), later(1)).granted_at, t0);
                let renewed = p
                    .renew(&place, lease(), later(2))
                    .expect("renew")
                    .applied()
                    .expect("the place renews");
                assert_eq!(renewed.granted_at, t0);
                assert_eq!(granted_at(p, "agent", later(2)), t0);

                // While the lease holds, and once it ran out but wasn't reaped.
                for secs in [3, 600] {
                    let held = p
                        .reinstate(&key("agent"), &run("a"), lease(), later(secs))
                        .expect("reinstate");
                    assert_eq!(held.granted_at, t0);
                    assert_eq!(granted_at(p, "agent", later(secs)), t0);
                }
            }

            /// `transfer`, and a `reinstate` that grants a new place, set `granted_at` to
            /// their own `now`, in whole microseconds.
            #[test]
            fn granted_at_is_new_after_a_transfer_and_a_granting_reinstate() {
                let store = ($make_store)(specs(&[("agent", 1)]));
                let p: &dyn PoolStore = &store;
                let t0 = FakeClock::new().now() + ::chrono::Duration::microseconds(123_456);
                let nanos = ::chrono::Duration::nanoseconds(789);
                let place = granted(p, "agent", &Holder::queue_item("i", "run"), t0);

                let t1 = t0 + ::chrono::Duration::seconds(5);
                let moved = p
                    .transfer(&place, &run("a"), lease(), t1 + nanos)
                    .expect("transfer")
                    .applied()
                    .expect("the place moves");
                assert_eq!(moved.granted_at, t1);
                assert_eq!(granted_at(p, "agent", t1), t1);

                let t2 = t1 + ::chrono::Duration::seconds(600);
                assert_eq!(p.reap_expired(t2).expect("reap"), vec![moved]);
                let again = p
                    .reinstate(&key("agent"), &run("a"), lease(), t2 + nanos)
                    .expect("reinstate");
                assert_eq!(again.granted_at, t2);
                assert_eq!(granted_at(p, "agent", t2), t2);
            }

            /// The specs of the unlimited and external tests: a limited `agent`, an
            /// external `ci`, an unlimited `net:*` pattern and a limited key under it.
            fn kinds_specs() -> Vec<PoolSpec> {
                vec![
                    PoolSpec::new("agent", 1),
                    PoolSpec::new("ci", 0).external(),
                    PoolSpec::new("net:*", 0).unlimited(),
                    PoolSpec::new("net:limited", 1),
                ]
            }

            /// An unlimited pool grants every `acquire` at once, nobody waits, and
            /// `status` lists every holder with no capacity and `unlimited`.
            #[test]
            fn an_unlimited_pool_grants_every_acquire_at_once() {
                let store = ($make_store)(kinds_specs());
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                for pool in ["ci", "net:a"] {
                    let holders: Vec<Holder> = (0..25).map(|i| run(&format!("r{i:02}"))).collect();
                    for (i, holder) in holders.iter().enumerate() {
                        let place = acquire(p, pool, holder, i as i64, now);
                        assert!(place.is_some(), "{pool}: {} is granted at once", holder.id());
                    }
                    let status = pool_status(p, pool, now);
                    assert_eq!(status.capacity, None, "{pool}");
                    assert!(status.unlimited, "{pool}");
                    assert_eq!(status.external, pool == "ci", "{pool}");
                    assert_eq!((status.default_capacity, status.override_capacity), (None, None));
                    assert_eq!(status.places.len(), 25, "{pool} lists every holder");
                    assert!(status.waiters.is_empty(), "{pool} has no waiters");
                    assert!(grantable_ids(p, pool, now).is_empty());
                }
                let limited = pool_status(p, "net:limited", now);
                assert_eq!((limited.capacity, limited.unlimited), (Some(1), false));
                let agent = pool_status(p, "agent", now);
                assert_eq!((agent.capacity, agent.unlimited, agent.external), (Some(1), false, false));
            }

            /// `reacquire` in an unlimited pool keeps the place, under the new step's name.
            #[test]
            fn reacquire_in_an_unlimited_pool_keeps_the_place() {
                let store = ($make_store)(kinds_specs());
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                let places: Vec<Place> =
                    (0..5).map(|i| granted(p, "net:a", &run(&format!("r{i}")), now)).collect();
                let next = Holder::run("r0", "next");
                let kept = p
                    .reacquire(&key("net:a"), &next, 0, lease(), now)
                    .expect("reacquire")
                    .expect("kept");
                assert_eq!((kept.token.as_str(), kept.generation), (places[0].token.as_str(), places[0].generation));
                assert_eq!(kept.holder, next);
                let fresh = p
                    .reacquire(&key("net:a"), &run("new"), 0, lease(), now)
                    .expect("reacquire");
                assert!(fresh.is_some(), "a holder with no place is granted at once");
            }

            /// `set_capacity` and `reset_capacity` refuse an unlimited key, an unlimited
            /// pattern and a concrete key an unlimited pattern sizes, and change nothing.
            #[test]
            fn an_unlimited_pool_refuses_set_and_reset_capacity() {
                let store = ($make_store)(kinds_specs());
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                granted(p, "net:a", &run("a"), now);
                let before = (p.status(now).expect("status"), p.sizes(now).expect("sizes"));
                for k in ["ci", "net:*", "net:a", "net:b"] {
                    match p.set_capacity(&key(k), 3, None, now) {
                        Err(PoolError::Unlimited(refused)) => assert_eq!(refused, key(k)),
                        other => panic!("{k}: set_capacity gave {other:?}"),
                    }
                    let until = Some(now + ::chrono::Duration::hours(1));
                    assert!(matches!(
                        p.set_capacity(&key(k), 3, until, now),
                        Err(PoolError::Unlimited(_))
                    ));
                    match p.reset_capacity(&key(k), now) {
                        Err(PoolError::Unlimited(refused)) => assert_eq!(refused, key(k)),
                        other => panic!("{k}: reset_capacity gave {other:?}"),
                    }
                    let message = p.reset_capacity(&key(k), now).unwrap_err().to_string();
                    assert!(message.contains("is unlimited"), "{message}");
                }
                assert_eq!(
                    (p.status(now).expect("status"), p.sizes(now).expect("sizes")),
                    before,
                    "nothing changed"
                );
                // A limited key under the pattern, and a new pattern, can still be sized.
                p.set_capacity(&key("net:limited"), 2, None, now).expect("set_capacity");
                assert_eq!(capacities(p, "net:limited", now), (2, Some(1), Some(2)));
                p.set_capacity(&key("net:sub*"), 2, None, now).expect("set_capacity");
                granted(p, "net:sub1", &run("a"), now);
                assert_eq!(capacities(p, "net:sub1", now), (2, None, Some(2)));
                assert_eq!(sized_by(p, "net:sub1", now).as_deref(), Some("net:sub*"));
            }

            /// An external spec is unlimited, and every place a store returns in an
            /// external pool says so: from `acquire`, `reacquire`, `reinstate`, `renew`,
            /// `transfer`, `status` and `reap_expired`. Places in other pools don't.
            #[test]
            fn an_external_pool_marks_its_places() {
                let store = ($make_store)(kinds_specs());
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let now = clock.now();
                let size = p
                    .sizes(now)
                    .expect("sizes")
                    .into_iter()
                    .find(|s| s.key == key("ci"))
                    .expect("ci is sized");
                assert_eq!((size.capacity, size.unlimited, size.external), (None, true, true));

                let place = granted(p, "ci", &run("a"), now);
                assert!(place.external, "acquire");
                assert!(granted(p, "ci", &run("a"), now).external, "a repeated acquire");
                let kept = p
                    .reacquire(&key("ci"), &Holder::run("a", "next"), 0, lease(), now)
                    .expect("reacquire")
                    .expect("kept");
                assert!(kept.external, "reacquire");
                let renewed = p.renew(&kept, lease(), now).expect("renew").applied().expect("renewed");
                assert!(renewed.external, "renew");
                let held = p.reinstate(&key("ci"), &run("a"), lease(), now).expect("reinstate");
                assert!(held.external, "reinstate");
                let moved = p
                    .transfer(&held, &run("b"), lease(), now)
                    .expect("transfer")
                    .applied()
                    .expect("moved");
                assert!(moved.external, "transfer");
                let status = pool_status(p, "ci", now);
                assert!(status.places.iter().all(|pl| pl.external), "status");
                let reaped = p.reap_expired(clock.advance(600)).expect("reap");
                assert_eq!(reaped.len(), 1);
                assert!(reaped[0].external, "reap_expired");

                let later = clock.now();
                for pool in ["agent", "net:a"] {
                    let place = granted(p, pool, &run("a"), later);
                    assert!(!place.external, "{pool}");
                    assert!(pool_status(p, pool, later).places.iter().all(|pl| !pl.external));
                }
                let granted_anew = p.reinstate(&key("ci"), &run("c"), lease(), later).expect("reinstate");
                assert!(granted_anew.external, "a granting reinstate");
            }

            /// A holder that joined the line of an unlimited pool is grantable at once.
            #[test]
            fn a_waiter_in_an_unlimited_pool_is_grantable_at_once() {
                let store = ($make_store)(kinds_specs());
                let p: &dyn PoolStore = &store;
                let now = FakeClock::new().now();
                for id in ["a", "b", "c"] {
                    assert!(p.join(&key("ci"), &run(id), 0, None, now).expect("join"));
                }
                assert_eq!(grantable_ids(p, "ci", now), ["a", "b", "c"]);
                assert!(p.set_priority(&key("ci"), &run("c"), -1, now).expect("set_priority"));
                assert_eq!(grantable_ids(p, "ci", now), ["c", "a", "b"]);
                assert!(granted(p, "ci", &run("b"), now).external);
                assert_eq!(grantable_ids(p, "ci", now), ["c", "a"]);
            }

            fn process(id: &str) -> Holder {
                Holder::process(id, "ui tests")
            }

            fn waiter_ids(p: &dyn PoolStore, pool: &str, now: Time) -> Vec<String> {
                let waiters = pool_status(p, pool, now).waiters;
                ids(&waiters.into_iter().map(|w| w.holder).collect::<Vec<_>>())
            }

            /// A process waits in line with runs by priority and `waiting_since`, is
            /// shown with its kind and label, and takes its place with `acquire` only
            /// when its turn has come.
            #[test]
            fn a_process_waits_in_line_with_runs_and_is_granted_in_order() {
                let store = ($make_store)(specs(&[("simulator", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let t0 = clock.now();
                let secs = ::chrono::Duration::seconds;

                let first = granted(p, "simulator", &run("holder"), t0);
                assert_eq!(acquire(p, "simulator", &run("r1"), 0, t0 + secs(1)), None);
                assert_eq!(acquire(p, "simulator", &process("p"), 0, t0 + secs(2)), None);
                assert_eq!(acquire(p, "simulator", &run("r2"), 0, t0 + secs(3)), None);
                let status = pool_status(p, "simulator", t0 + secs(3));
                assert_eq!(waiter_ids(p, "simulator", t0), ["r1", "p", "r2"]);
                let waiter = &status.waiters[1];
                assert_eq!(waiter.holder, process("p"));
                assert_eq!((waiter.holder.kind(), waiter.holder.part()), ("process", "ui tests"));
                assert_eq!(waiter.lease_until, Some(t0 + secs(2) + lease()));
                assert_eq!(status.waiters[0].lease_until, None, "a run's wait has no lease");

                let now = clock.advance(10);
                assert!(p.release(&first).expect("release").is_applied());
                assert_eq!(grantable_ids(p, "simulator", now), ["r1"]);
                assert_eq!(acquire(p, "simulator", &process("p"), 0, now), None, "r1 is ahead");
                let r1 = granted(p, "simulator", &run("r1"), now);
                assert!(p.release(&r1).expect("release").is_applied());
                assert_eq!(grantable_ids(p, "simulator", now), ["p"]);
                assert_eq!(acquire(p, "simulator", &run("r2"), 0, now), None, "p is ahead");
                let place = granted(p, "simulator", &process("p"), now);
                assert_eq!(place.holder, process("p"));
                assert_eq!(waiter_ids(p, "simulator", now), ["r2"]);
                assert_eq!(pool_status(p, "simulator", now).places, vec![place]);
            }

            /// `join` takes a waiter lease from a process, and none from a run or a queue
            /// item; a lease that doesn't fit is refused and changes nothing. A second
            /// `join` keeps the process's row and moves its lease on.
            #[test]
            fn join_takes_a_waiter_lease_only_for_a_process() {
                let store = ($make_store)(specs(&[("simulator", 0)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let t0 = clock.now();
                let pool = key("simulator");
                let some = Some(lease());
                for (holder, lease) in [
                    (process("p"), None),
                    (process("p"), Some(::chrono::Duration::zero())),
                    (run("r"), some),
                    (Holder::queue_item("q", "merge"), some),
                ] {
                    assert!(
                        matches!(p.join(&pool, &holder, 0, lease, t0), Err(PoolError::InvalidLease(_))),
                        "{holder:?} {lease:?}"
                    );
                }
                assert!(pool_status(p, "simulator", t0).waiters.is_empty(), "nothing changed");
                assert!(matches!(
                    p.join(&key("nope"), &process("p"), 0, some, t0),
                    Err(PoolError::UnknownPool(_))
                ));

                assert!(p.join(&pool, &process("p"), 4, some, t0).expect("join"));
                let waiter = pool_status(p, "simulator", t0).waiters.remove(0);
                assert_eq!(waiter.lease_until, Some(t0 + lease()));

                let later = clock.advance(5);
                assert!(!p.join(&pool, &process("p"), 9, some, later).expect("join"));
                let again = pool_status(p, "simulator", later).waiters.remove(0);
                assert_eq!((again.priority, again.waiting_since), (4, t0), "the row is kept");
                assert_eq!(again.lease_until, Some(later + lease()), "the lease moves on");
            }

            /// `renew_wait` extends a waiting process's lease and nothing else, returns
            /// `false` for a process that isn't waiting, and refuses a run.
            #[test]
            fn renew_wait_extends_a_waiting_process_lease() {
                let store = ($make_store)(specs(&[("simulator", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let t0 = clock.now();
                let pool = key("simulator");
                let place = granted(p, "simulator", &run("holder"), t0);
                assert!(p.join(&pool, &process("p"), 2, Some(lease()), t0).expect("join"));
                assert!(p.join(&pool, &run("r"), 3, None, t0).expect("join"));

                let now = clock.advance(30);
                assert!(p.renew_wait(&pool, &process("p"), lease(), now).expect("renew_wait"));
                let waiter = pool_status(p, "simulator", now).waiters.remove(0);
                assert_eq!(waiter.holder, process("p"));
                assert_eq!((waiter.priority, waiter.waiting_since), (2, t0));
                assert_eq!(waiter.lease_until, Some(now + lease()));

                assert!(!p.renew_wait(&pool, &process("other"), lease(), now).expect("renew_wait"));
                for holder in [run("r"), Holder::queue_item("q", "merge")] {
                    assert!(matches!(
                        p.renew_wait(&pool, &holder, lease(), now),
                        Err(PoolError::InvalidLease(_))
                    ));
                }
                assert!(matches!(
                    p.renew_wait(&pool, &process("p"), ::chrono::Duration::zero(), now),
                    Err(PoolError::InvalidLease(_))
                ));
                assert!(matches!(
                    p.renew_wait(&key("nope"), &process("p"), lease(), now),
                    Err(PoolError::UnknownPool(_))
                ));
                assert_eq!(
                    pool_status(p, "simulator", now).waiters[0].lease_until,
                    Some(now + lease()),
                    "a refused renew_wait changes nothing"
                );

                assert!(p.release(&place).expect("release").is_applied());
                granted(p, "simulator", &process("p"), now);
                assert!(
                    !p.renew_wait(&pool, &process("p"), lease(), now).expect("renew_wait"),
                    "a process with a place isn't waiting"
                );
            }

            /// A waiting process that asks again with `acquire` keeps its priority and
            /// `waiting_since`, and its waiter lease moves on, so polling keeps it in line.
            #[test]
            fn acquire_refreshes_a_waiting_process_lease() {
                let store = ($make_store)(specs(&[("simulator", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let t0 = clock.now();
                granted(p, "simulator", &run("holder"), t0);
                assert_eq!(acquire(p, "simulator", &process("p"), 3, t0), None);
                let now = clock.advance(10);
                assert_eq!(acquire(p, "simulator", &process("p"), 9, now), None);
                let waiter = pool_status(p, "simulator", now).waiters.remove(0);
                assert_eq!((waiter.priority, waiter.waiting_since), (3, t0));
                assert_eq!(waiter.lease_until, Some(now + lease()));
                // Past the first lease (and the holder's place), not the refreshed one.
                let past_first = t0 + lease() + ::chrono::Duration::seconds(1);
                p.reap_expired(past_first).expect("reap");
                assert_eq!(
                    waiter_ids(p, "simulator", past_first),
                    ["p"],
                    "the refreshed lease holds"
                );
            }

            /// `reap_expired` removes a process waiter whose lease ran out (it holds at
            /// exactly `lease_until`), and never a run or queue item waiter, however long
            /// it has waited.
            #[test]
            fn reap_expired_removes_expired_process_waiters_only() {
                let store = ($make_store)(specs(&[("simulator", 0)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let t0 = clock.now();
                let pool = key("simulator");
                let short = ::chrono::Duration::seconds(30);
                assert!(p.join(&pool, &run("r"), 0, None, t0).expect("join"));
                assert!(p.join(&pool, &Holder::queue_item("q", "merge"), 0, None, t0).expect("join"));
                assert!(p.join(&pool, &process("p"), 0, Some(short), t0).expect("join"));

                assert!(p.reap_expired(t0 + short).expect("reap").is_empty());
                assert_eq!(waiter_ids(p, "simulator", t0), ["p", "q", "r"], "a lease holds at its end");
                let after = t0 + short + ::chrono::Duration::microseconds(1);
                assert!(p.reap_expired(after).expect("reap").is_empty(), "no place is returned");
                assert_eq!(waiter_ids(p, "simulator", after), ["q", "r"]);
                let years = after + ::chrono::Duration::days(3650);
                p.reap_expired(years).expect("reap");
                assert_eq!(waiter_ids(p, "simulator", years), ["q", "r"], "no lease, no reap");
                assert!(!p.renew_wait(&pool, &process("p"), lease(), years).expect("renew_wait"));
            }

            /// A process whose place was reaped (it slept past its lease) gets `Stale` from
            /// `renew`, which takes no place: the pool never holds more than its capacity.
            #[test]
            fn a_reaped_process_place_renews_stale_and_takes_no_place() {
                let store = ($make_store)(specs(&[("simulator", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let t0 = clock.now();
                let place = granted(p, "simulator", &process("p"), t0);
                assert_eq!(acquire(p, "simulator", &run("r"), 0, t0), None);

                let after = place.lease_until + ::chrono::Duration::seconds(1);
                assert_eq!(p.reap_expired(after).expect("reap"), vec![place.clone()]);
                assert_eq!(p.renew(&place, lease(), after).expect("renew"), Fenced::Stale);
                assert!(pool_status(p, "simulator", after).places.is_empty());

                let taken = granted(p, "simulator", &run("r"), after);
                assert_eq!(p.renew(&place, lease(), after).expect("renew"), Fenced::Stale);
                let status = pool_status(p, "simulator", after);
                assert_eq!(status.places, vec![taken]);
                assert!(status.places.len() <= 1, "within capacity");
                assert_eq!(
                    acquire(p, "simulator", &process("p"), 0, after),
                    None,
                    "it waits in line again"
                );
            }

            /// A run behind a process waiter isn't next in line until the process's waiter
            /// is reaped; then `grantable` names the run.
            #[test]
            fn a_run_behind_a_reaped_process_waiter_is_grantable() {
                let store = ($make_store)(specs(&[("simulator", 1)]));
                let p: &dyn PoolStore = &store;
                let clock = FakeClock::new();
                let t0 = clock.now();
                let pool = key("simulator");
                let short = ::chrono::Duration::seconds(30);
                let place = granted(p, "simulator", &run("holder"), t0);
                assert!(p.join(&pool, &process("p"), 0, Some(short), t0).expect("join"));
                assert!(p.join(&pool, &run("r"), 0, None, clock.advance(1)).expect("join"));
                assert!(p.release(&place).expect("release").is_applied());
                assert_eq!(grantable_ids(p, "simulator", clock.now()), ["p"]);
                assert_eq!(acquire(p, "simulator", &run("r"), 0, clock.now()), None);

                let after = clock.advance(60);
                p.reap_expired(after).expect("reap");
                assert_eq!(grantable_ids(p, "simulator", after), ["r"]);
                granted(p, "simulator", &run("r"), after);
            }

            $($extra)*
        }
    };
    (@reopen $make_store:expr, $reopen:expr) => {
        /// Two stores on the same data opened with different specs enforce the same
        /// capacity, the stored one (the later open's default), and agree in `status`.
        #[test]
        fn stores_opened_with_different_specs_enforce_the_stored_capacity() {
            let first = ($make_store)(specs(&[("agent", 1)]));
            let second = ($reopen)(&first, specs(&[("agent", 3)]));
            let p: &dyn PoolStore = &first;
            let q: &dyn PoolStore = &second;
            let now = FakeClock::new().now();

            assert!(acquire(p, "agent", &run("a"), 0, now).is_some());
            assert!(acquire(p, "agent", &run("b"), 0, now).is_some());
            assert!(acquire(q, "agent", &run("c"), 0, now).is_some());
            assert_eq!(acquire(p, "agent", &run("d"), 0, now), None);
            assert_eq!(acquire(q, "agent", &run("e"), 0, now), None);
            assert_eq!(capacities(p, "agent", now), (3, Some(3), None));
            assert_eq!(p.status(now).expect("status"), q.status(now).expect("status"));
        }

        /// An open records its specs as defaults (the last open wins) and never
        /// touches an override; a reset through either store brings back the stored
        /// default in both.
        #[test]
        fn an_open_records_defaults_and_never_touches_an_override() {
            let first = ($make_store)(specs(&[("agent", 1)]));
            let now = FakeClock::new().now();
            first.set_capacity(&key("agent"), 5, None, now).expect("set_capacity");
            let second = ($reopen)(&first, specs(&[("agent", 2)]));
            let p: &dyn PoolStore = &first;
            let q: &dyn PoolStore = &second;
            assert_eq!(capacities(p, "agent", now), (5, Some(2), Some(5)));
            assert_eq!(capacities(q, "agent", now), (5, Some(2), Some(5)));

            let third = ($reopen)(&first, specs(&[("agent", 4)]));
            assert_eq!(capacities(&third, "agent", now), (5, Some(4), Some(5)));

            assert!(q.reset_capacity(&key("agent"), now).expect("reset_capacity"));
            for store in [p, q, &third as &dyn PoolStore] {
                assert_eq!(capacities(store, "agent", now), (4, Some(4), None));
            }
            assert!(!p.reset_capacity(&key("agent"), now).expect("reset_capacity"));

            // A live change through one store is enforced by the other's next call.
            q.set_capacity(&key("agent"), 1, None, now).expect("set_capacity");
            assert!(acquire(p, "agent", &run("a"), 0, now).is_some());
            assert_eq!(acquire(p, "agent", &run("b"), 0, now), None);
            p.set_capacity(&key("agent"), 2, None, now).expect("set_capacity");
            assert_eq!(grantable_ids(q, "agent", now), ["b"]);
        }

        /// A time limit set through one store ends the override in the other at the same
        /// time, and an open doesn't touch it.
        #[test]
        fn a_time_limit_holds_in_every_store_on_the_same_data() {
            let first = ($make_store)(specs(&[("agent", 1)]));
            let now = FakeClock::new().now();
            let until = now + ::chrono::Duration::hours(1);
            let p: &dyn PoolStore = &first;
            p.set_capacity(&key("agent"), 2, Some(until), now).expect("set_capacity");
            let second = ($reopen)(&first, specs(&[("agent", 1)]));
            let q: &dyn PoolStore = &second;

            for store in [p, q] {
                assert_eq!(pool_status(store, "agent", now).override_until, Some(until));
                assert_eq!(capacities(store, "agent", now), (2, Some(1), Some(2)));
                assert_eq!(capacities(store, "agent", until), (1, Some(1), None));
            }
            assert!(acquire(q, "agent", &run("a"), 0, until).is_some());
            assert_eq!(acquire(q, "agent", &run("b"), 0, until), None);
            assert!(acquire(q, "agent", &run("b"), 0, now).is_some());

            // Removing the limit through one store removes it in the other.
            q.set_capacity(&key("agent"), 3, None, now).expect("set_capacity");
            assert_eq!(capacities(p, "agent", until), (3, Some(1), Some(3)));
        }

        /// An open that records a key as unlimited clears its override, and a later open
        /// that records it as limited makes it limited again, its places kept.
        #[test]
        fn an_open_makes_a_key_unlimited_and_a_later_one_limits_it_again() {
            let first = ($make_store)(specs(&[("agent", 1)]));
            let now = FakeClock::new().now();
            first.set_capacity(&key("agent"), 5, None, now).expect("set_capacity");
            assert!(acquire(&first, "agent", &run("a"), 0, now).is_some());

            let second = ($reopen)(&first, vec![PoolSpec::new("agent", 0).external()]);
            for store in [&first as &dyn PoolStore, &second] {
                let status = pool_status(store, "agent", now);
                assert_eq!((status.capacity, status.unlimited, status.external), (None, true, true));
                assert_eq!(status.override_capacity, None);
                assert!(status.places.iter().all(|pl| pl.external));
            }
            for id in ["b", "c", "d"] {
                assert!(acquire(&second, "agent", &run(id), 0, now).is_some(), "{id}");
            }

            let third = ($reopen)(&first, specs(&[("agent", 2)]));
            let status = pool_status(&third, "agent", now);
            assert_eq!((status.capacity, status.unlimited, status.external), (Some(2), false, false));
            assert_eq!(status.override_capacity, None, "the override was cleared");
            assert_eq!(status.places.len(), 4, "no place is taken back");
            assert!(status.places.iter().all(|pl| !pl.external));
            assert_eq!(acquire(&third, "agent", &run("e"), 0, now), None);
        }

        /// A default whose spec a later open no longer lists stays in force.
        #[test]
        fn a_default_a_later_open_drops_stays() {
            let first = ($make_store)(specs(&[("agent", 1), ("check", 2)]));
            let second = ($reopen)(&first, specs(&[("agent", 1)]));
            let q: &dyn PoolStore = &second;
            let now = FakeClock::new().now();
            assert_eq!(capacities(q, "check", now), (2, Some(2), None));
            let expected = [size("agent", Some(1), None), size("check", Some(2), None)];
            for store in [&first as &dyn PoolStore, q] {
                assert_eq!(store.sizes(now).expect("sizes"), expected);
            }
            assert!(acquire(q, "check", &run("a"), 0, now).is_some());
            assert!(acquire(q, "check", &run("b"), 0, now).is_some());
            assert_eq!(acquire(q, "check", &run("c"), 0, now), None);
        }
    };
    (@newer_schema $open_newer:expr) => {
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
    };
    ($make_store:expr $(,)?) => {
        $crate::pool_store_conformance!(@module $make_store;);
    };
    ($make_store:expr, newer_schema: $open_newer:expr $(,)?) => {
        $crate::pool_store_conformance!(@module $make_store;
            $crate::pool_store_conformance!(@newer_schema $open_newer);
        );
    };
    ($make_store:expr, reopen: $reopen:expr $(,)?) => {
        $crate::pool_store_conformance!(@module $make_store;
            $crate::pool_store_conformance!(@reopen $make_store, $reopen);
        );
    };
    ($make_store:expr, reopen: $reopen:expr, newer_schema: $open_newer:expr $(,)?) => {
        $crate::pool_store_conformance!(@module $make_store;
            $crate::pool_store_conformance!(@reopen $make_store, $reopen);
            $crate::pool_store_conformance!(@newer_schema $open_newer);
        );
    };
}
