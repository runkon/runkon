//! The conformance suite for runkon-queue's runner stores.

/// Conformance tests for a runkon-queue `RunnerStore`: the backend contract that
/// `runkon_queue::runner_store` documents, checked through `RunnerStore` alone.
///
/// ```ignore
/// mod in_memory {
///     use runkon_queue::InMemoryQueueStore;
///     runkon_test_support::runner_store_conformance!(InMemoryQueueStore::new);
/// }
/// ```
///
/// `make_store` is a function or closure taking no arguments and returning a fresh store
/// that implements `RunnerStore`, owns its data (`'static`) and is already migrated.
///
/// The macro expands to a `runner_conformance` module of `#[test]` functions, so invoke it
/// once per module. It names types by absolute path (`::runkon_queue`, `::runkon_pool`,
/// `::chrono`), so it expands only in a crate that depends on them. Times come from a
/// [`FakeClock`](crate::FakeClock) far from the real one.
///
/// It covers: a second runner refused while the first is live (at exactly `lease_until`
/// too), naming it; taking over a lease that ran out or was released, with the next
/// generation; concurrent acquires granting exactly one; heartbeats fenced by token and
/// generation, storing holds and reporting the stop flag; `request_stop` with and without
/// a live runner; a second release being stale; and resume counts kept per run until
/// cleared.
#[macro_export]
macro_rules! runner_store_conformance {
    ($make_store:expr $(,)?) => {
        mod runner_conformance {
            #[allow(unused_imports)]
            use super::*;

            use ::runkon_queue::{
                Fenced, PoolHold, RunnerClaim, RunnerInfo, RunnerLease, RunnerStore,
            };
            use $crate::FakeClock;

            fn lease() -> ::chrono::Duration {
                ::chrono::Duration::seconds(60)
            }

            fn info(id: &str) -> RunnerInfo {
                RunnerInfo {
                    id: id.to_string(),
                    label: format!("host-{id}"),
                }
            }

            fn granted(claim: RunnerClaim) -> RunnerLease {
                match claim {
                    RunnerClaim::Granted(lease) => lease,
                    RunnerClaim::Held(record) => panic!("expected a grant, held by {record:?}"),
                }
            }

            /// A second runner is refused while the first is live, and told who it is.
            #[test]
            fn a_second_runner_is_refused_while_the_first_is_live() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let clock = FakeClock::new();
                let first = granted(
                    s.acquire_runner(&info("a"), lease(), clock.now())
                        .expect("acquire"),
                );
                assert_eq!(first.runner_id, "a");
                assert_eq!(first.generation, 1);
                assert_eq!(first.lease_until, clock.now() + lease());
                ::ulid::Ulid::from_string(&first.token).expect("the token is a ULID");

                for t in [clock.now(), first.lease_until] {
                    match s.acquire_runner(&info("b"), lease(), t).expect("acquire") {
                        RunnerClaim::Held(record) => {
                            assert_eq!(record.runner_id, "a");
                            assert_eq!(record.label, "host-a");
                            assert_eq!(record.lease_until, first.lease_until);
                            assert!(record.is_live(t));
                        }
                        RunnerClaim::Granted(l) => panic!("granted a second runner: {l:?}"),
                    }
                }
                let record = s.runner().expect("runner").expect("a record");
                assert_eq!(record.runner_id, "a");
                assert_eq!(record.started_at, clock.now());
                assert_eq!(record.heartbeat_at, clock.now());
            }

            /// A lease that ran out is taken over with the next generation, and the old
            /// runner's heartbeat and release are then stale.
            #[test]
            fn an_expired_lease_is_taken_over() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let clock = FakeClock::new();
                let first = granted(
                    s.acquire_runner(&info("a"), lease(), clock.now())
                        .expect("acquire"),
                );
                let later = first.lease_until + ::chrono::Duration::microseconds(1);
                let second = granted(
                    s.acquire_runner(&info("b"), lease(), later)
                        .expect("acquire"),
                );
                assert_eq!(second.generation, 2);
                assert_ne!(second.token, first.token);
                assert!(s
                    .heartbeat(&first, lease(), &[], later)
                    .expect("heartbeat")
                    .is_stale());
                assert!(s.release_runner(&first, later).expect("release").is_stale());
                assert_eq!(s.runner().expect("runner").expect("record").runner_id, "b");
            }

            /// Concurrent acquires grant exactly one runner.
            #[test]
            fn concurrent_acquires_grant_one() {
                let store = ::std::sync::Arc::new(($make_store)());
                let now = FakeClock::new().now();
                let handles: Vec<_> = (0..8)
                    .map(|i| {
                        let store = ::std::sync::Arc::clone(&store);
                        ::std::thread::spawn(move || {
                            store
                                .acquire_runner(&info(&format!("r{i}")), lease(), now)
                                .expect("acquire")
                        })
                    })
                    .collect();
                let granted = handles
                    .into_iter()
                    .map(|h| h.join().expect("thread"))
                    .filter(|c| matches!(c, RunnerClaim::Granted(_)))
                    .count();
                assert_eq!(granted, 1);
            }

            /// A heartbeat renews the lease, stores the holds and reports a stop asked for
            /// from elsewhere; a forged token or generation is stale.
            #[test]
            fn heartbeats_are_fenced_and_carry_holds_and_the_stop_flag() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let clock = FakeClock::new();
                let lease0 = granted(
                    s.acquire_runner(&info("a"), lease(), clock.now())
                        .expect("acquire"),
                );
                let holds = vec![PoolHold {
                    pool: ::runkon_pool::PoolKey::new("agent"),
                    until: Some(clock.now() + ::chrono::Duration::minutes(30)),
                    reason: "usage limit".to_string(),
                }];
                // Past the lease: an unreplaced lease still beats.
                let now = clock.advance(90);
                let beat = s
                    .heartbeat(&lease0, lease(), &holds, now)
                    .expect("heartbeat")
                    .applied()
                    .expect("the lease is current");
                assert_eq!(beat.lease.lease_until, now + lease());
                assert!(!beat.stop_requested);
                let record = s.runner().expect("runner").expect("record");
                assert_eq!(record.holds, holds);
                assert_eq!(record.heartbeat_at, now);
                assert_eq!(record.lease_until, now + lease());

                let forged = RunnerLease {
                    token: ::ulid::Ulid::new().to_string(),
                    ..beat.lease.clone()
                };
                assert!(s
                    .heartbeat(&forged, lease(), &[], now)
                    .expect("heartbeat")
                    .is_stale());
                let forged = RunnerLease {
                    generation: beat.lease.generation + 1,
                    ..beat.lease.clone()
                };
                assert!(s
                    .heartbeat(&forged, lease(), &[], now)
                    .expect("heartbeat")
                    .is_stale());

                assert!(s.request_stop(now).expect("request_stop"));
                let beat = s
                    .heartbeat(&beat.lease, lease(), &[], clock.advance(1))
                    .expect("heartbeat")
                    .applied()
                    .expect("current");
                assert!(beat.stop_requested);
                assert!(s
                    .runner()
                    .expect("runner")
                    .expect("record")
                    .holds
                    .is_empty());
            }

            /// Releasing marks the record stopped and lets another runner start at once; a
            /// stop asked for with no live runner changes nothing.
            #[test]
            fn release_lets_another_runner_start() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let clock = FakeClock::new();
                assert!(
                    !s.request_stop(clock.now()).expect("request_stop"),
                    "no runner"
                );
                assert_eq!(s.runner().expect("runner"), None);

                let first = granted(
                    s.acquire_runner(&info("a"), lease(), clock.now())
                        .expect("acquire"),
                );
                assert!(s.request_stop(clock.now()).expect("request_stop"));
                let now = clock.advance(5);
                assert_eq!(
                    s.release_runner(&first, now).expect("release"),
                    Fenced::Applied(())
                );
                assert!(s.release_runner(&first, now).expect("release").is_stale());
                assert!(s
                    .heartbeat(&first, lease(), &[], now)
                    .expect("heartbeat")
                    .is_stale());
                let record = s.runner().expect("runner").expect("record");
                assert_eq!(record.stopped_at, Some(now));
                assert!(!record.stop_requested);
                assert!(!record.is_live(now));
                assert!(
                    !s.request_stop(now).expect("request_stop"),
                    "nobody is live"
                );

                let second = granted(s.acquire_runner(&info("b"), lease(), now).expect("acquire"));
                assert_eq!(second.generation, 2);
                let record = s.runner().expect("runner").expect("record");
                assert!(record.is_live(now));
                assert!(!record.stop_requested);
                assert_eq!(record.stopped_at, None);
            }

            /// Resume counts are kept per run until cleared.
            #[test]
            fn resume_counts_are_kept_per_run_until_cleared() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let clock = FakeClock::new();
                assert_eq!(s.run_resumes("r1").expect("run_resumes"), 0);
                assert_eq!(s.record_resume("r1", clock.now()).expect("record"), 1);
                assert_eq!(s.record_resume("r1", clock.advance(1)).expect("record"), 2);
                assert_eq!(s.record_resume("r2", clock.now()).expect("record"), 1);
                assert_eq!(s.run_resumes("r1").expect("run_resumes"), 2);
                assert!(s.clear_resumes("r1").expect("clear"));
                assert!(!s.clear_resumes("r1").expect("clear"));
                assert_eq!(s.run_resumes("r1").expect("run_resumes"), 0);
                assert_eq!(s.run_resumes("r2").expect("run_resumes"), 1);
            }

            /// An invalid lease is refused and changes nothing.
            #[test]
            fn an_invalid_lease_is_refused() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let now = FakeClock::new().now();
                assert!(matches!(
                    s.acquire_runner(&info("a"), ::chrono::Duration::zero(), now),
                    Err(::runkon_queue::QueueError::InvalidLease(_))
                ));
                assert_eq!(s.runner().expect("runner"), None);
            }
        }
    };
}
