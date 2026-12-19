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
/// a live runner; a second release being stale; resume counts kept per run until
/// cleared; gate deaths kept per run across a runner restart, cleared by `record_resume`
/// and `clear_resumes`, and apart from the count otherwise; and the pause: set and cleared with no runner, kept across acquire, release,
/// takeover and `request_stop`, carried by the record and (while active) the heartbeat,
/// checked, and truncated to whole microseconds.
#[macro_export]
macro_rules! runner_store_conformance {
    ($make_store:expr $(,)?) => {
        mod runner_conformance {
            #[allow(unused_imports)]
            use super::*;

            use ::runkon_queue::{
                Fenced, GateDeath, Pause, PauseAllow, PoolHold, RunnerClaim, RunnerInfo,
                RunnerLease, RunnerStore,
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

            /// A gate death is set, replaced and cleared, per run, and leaves the count alone.
            #[test]
            fn a_gate_death_is_kept_per_run_apart_from_the_count() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let clock = FakeClock::new();
                assert_eq!(s.gate_death("r1").expect("gate_death"), None);
                s.set_gate_death("r1", None, clock.now())
                    .expect("clearing nothing is fine");
                assert_eq!(s.record_resume("r1", clock.now()).expect("record"), 1);

                for death in [GateDeath::Waiting, GateDeath::Waiting, GateDeath::Resumed] {
                    s.set_gate_death("r1", Some(death), clock.advance(1))
                        .expect("set");
                    assert_eq!(s.gate_death("r1").expect("gate_death"), Some(death));
                }
                assert_eq!(s.gate_death("r2").expect("gate_death"), None);
                assert_eq!(s.run_resumes("r2").expect("run_resumes"), 0);

                s.set_gate_death("r2", Some(GateDeath::Waiting), clock.now())
                    .expect("set");
                s.set_gate_death("r1", None, clock.now()).expect("clear");
                assert_eq!(s.gate_death("r1").expect("gate_death"), None);
                assert_eq!(
                    s.gate_death("r2").expect("gate_death"),
                    Some(GateDeath::Waiting)
                );
                assert_eq!(s.run_resumes("r1").expect("run_resumes"), 1);
            }

            /// A gate death outlives the runner that stored it.
            #[test]
            fn a_gate_death_survives_a_runner_restart() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let clock = FakeClock::new();
                let now = clock.now();
                let first = granted(s.acquire_runner(&info("a"), lease(), now).expect("acquire"));
                s.set_gate_death("r1", Some(GateDeath::Waiting), now)
                    .expect("set");
                assert_eq!(
                    s.release_runner(&first, now).expect("release"),
                    Fenced::Applied(())
                );
                granted(s.acquire_runner(&info("b"), lease(), now).expect("acquire"));
                assert_eq!(
                    s.gate_death("r1").expect("gate_death"),
                    Some(GateDeath::Waiting)
                );
            }

            /// Counting a resume clears the run's gate death and no other run's.
            #[test]
            fn record_resume_clears_the_gate_death_and_counts_one() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let clock = FakeClock::new();
                for run in ["r1", "r2"] {
                    s.set_gate_death(run, Some(GateDeath::Resumed), clock.now())
                        .expect("set");
                }
                assert_eq!(s.record_resume("r1", clock.now()).expect("record"), 1);
                assert_eq!(s.gate_death("r1").expect("gate_death"), None);
                assert_eq!(
                    s.gate_death("r2").expect("gate_death"),
                    Some(GateDeath::Resumed)
                );
            }

            /// Clearing a run's resumes removes its gate death too, with or without a count.
            #[test]
            fn clear_resumes_removes_the_gate_death() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let clock = FakeClock::new();
                s.set_gate_death("r1", Some(GateDeath::Waiting), clock.now())
                    .expect("set");
                assert!(s.clear_resumes("r1").expect("clear"), "a gate death only");
                assert!(!s.clear_resumes("r1").expect("clear"));

                assert_eq!(s.record_resume("r1", clock.now()).expect("record"), 1);
                s.set_gate_death("r1", Some(GateDeath::Waiting), clock.now())
                    .expect("set");
                assert!(s.clear_resumes("r1").expect("clear"));
                assert_eq!(s.gate_death("r1").expect("gate_death"), None);
                assert_eq!(s.run_resumes("r1").expect("run_resumes"), 0);
            }

            fn a_pause(clock: &FakeClock) -> Pause {
                Pause::new("release", clock.now())
                    .until(clock.now() + ::chrono::Duration::hours(1))
                    .allowing(PauseAllow::FinishPhases)
            }

            /// The pause is set, read back and cleared with no runner record.
            #[test]
            fn the_pause_is_set_and_cleared_with_no_runner() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let clock = FakeClock::new();
                assert_eq!(s.pause().expect("pause"), None);
                let pause = a_pause(&clock);
                assert_eq!(
                    s.set_paused(Some(pause.clone()), clock.now())
                        .expect("set_paused"),
                    None
                );
                assert_eq!(s.pause().expect("pause"), Some(pause.clone()));
                assert_eq!(s.runner().expect("runner"), None, "no runner record");

                let other = Pause::new("investigating", clock.now());
                assert_eq!(
                    s.set_paused(Some(other.clone()), clock.now())
                        .expect("set_paused"),
                    Some(pause),
                    "returns the pause before"
                );
                assert_eq!(
                    s.set_paused(None, clock.now()).expect("set_paused"),
                    Some(other)
                );
                assert_eq!(s.pause().expect("pause"), None);
                assert_eq!(
                    s.set_paused(None, clock.now()).expect("set_paused"),
                    None,
                    "clearing nothing is fine"
                );
            }

            /// The pause survives acquire, release and a takeover, and request_stop leaves
            /// it alone; every record carries it.
            #[test]
            fn the_pause_survives_acquire_release_and_takeover() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let clock = FakeClock::new();
                let pause = Pause::new("release", clock.now());
                s.set_paused(Some(pause.clone()), clock.now())
                    .expect("set_paused");

                let first = granted(
                    s.acquire_runner(&info("a"), lease(), clock.now())
                        .expect("acquire"),
                );
                let record = s.runner().expect("runner").expect("record");
                assert_eq!(record.paused, Some(pause.clone()));
                assert_eq!(record.pause_at(clock.now()), Some(&pause));
                match s
                    .acquire_runner(&info("b"), lease(), clock.now())
                    .expect("acquire")
                {
                    RunnerClaim::Held(record) => assert_eq!(record.paused, Some(pause.clone())),
                    RunnerClaim::Granted(l) => panic!("granted a second runner: {l:?}"),
                }
                assert!(s.request_stop(clock.now()).expect("request_stop"));
                assert_eq!(s.pause().expect("pause"), Some(pause.clone()));

                assert!(s
                    .release_runner(&first, clock.now())
                    .expect("release")
                    .is_applied());
                assert_eq!(s.pause().expect("pause"), Some(pause.clone()));
                let record = s.runner().expect("runner").expect("record");
                assert_eq!(record.paused, Some(pause.clone()));

                let second = granted(
                    s.acquire_runner(&info("b"), lease(), clock.now())
                        .expect("acquire"),
                );
                assert_eq!(
                    s.runner().expect("runner").expect("record").paused,
                    Some(pause.clone())
                );
                let later = second.lease_until + ::chrono::Duration::microseconds(1);
                granted(
                    s.acquire_runner(&info("c"), lease(), later)
                        .expect("acquire"),
                );
                let record = s.runner().expect("runner").expect("record");
                assert_eq!(record.runner_id, "c");
                assert_eq!(record.paused, Some(pause), "kept across a takeover");
            }

            /// A heartbeat reports the pause while it is active, and drops it once its
            /// `until` passed; the record keeps what is stored.
            #[test]
            fn heartbeats_report_an_active_pause() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let clock = FakeClock::new();
                let lease0 = granted(
                    s.acquire_runner(&info("a"), lease(), clock.now())
                        .expect("acquire"),
                );
                let beat = s
                    .heartbeat(&lease0, lease(), &[], clock.now())
                    .expect("heartbeat")
                    .applied()
                    .expect("applied");
                assert_eq!(beat.paused, None);

                let until = clock.now() + ::chrono::Duration::seconds(30);
                let pause = Pause::new("release", clock.now()).until(until);
                s.set_paused(Some(pause.clone()), clock.now())
                    .expect("set_paused");
                let beat = s
                    .heartbeat(&beat.lease, lease(), &[], clock.now())
                    .expect("heartbeat")
                    .applied()
                    .expect("applied");
                assert_eq!(beat.paused, Some(pause.clone()));

                clock.advance(30);
                let beat = s
                    .heartbeat(&beat.lease, lease(), &[], clock.now())
                    .expect("heartbeat")
                    .applied()
                    .expect("applied");
                assert_eq!(beat.paused, None, "until passed");
                let record = s.runner().expect("runner").expect("record");
                assert_eq!(record.paused, Some(pause));
                assert_eq!(record.pause_at(clock.now()), None);
            }

            /// An empty reason or an `until` not after now is refused, changing nothing.
            #[test]
            fn an_invalid_pause_is_refused() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let clock = FakeClock::new();
                let pause = a_pause(&clock);
                s.set_paused(Some(pause.clone()), clock.now())
                    .expect("set_paused");
                for bad in [
                    Pause::new("", clock.now()),
                    Pause::new("r", clock.now()).until(clock.now()),
                    Pause::new("r", clock.now())
                        .until(clock.now() - ::chrono::Duration::seconds(1)),
                ] {
                    assert!(matches!(
                        s.set_paused(Some(bad), clock.now()),
                        Err(::runkon_queue::QueueError::InvalidPause(_))
                    ));
                }
                assert_eq!(s.pause().expect("pause"), Some(pause));
            }

            /// The pause's times are kept to whole microseconds.
            #[test]
            fn pause_times_are_truncated() {
                let store = ($make_store)();
                let s: &dyn RunnerStore = &store;
                let clock = FakeClock::new();
                let since = clock.now() + ::chrono::Duration::nanoseconds(1_500);
                let until = clock.now() + ::chrono::Duration::nanoseconds(3_600_000_000_999);
                s.set_paused(Some(Pause::new("r", since).until(until)), clock.now())
                    .expect("set_paused");
                let stored = s.pause().expect("pause").expect("a pause");
                assert_eq!(
                    stored.since,
                    clock.now() + ::chrono::Duration::microseconds(1)
                );
                assert_eq!(
                    stored.until,
                    Some(clock.now() + ::chrono::Duration::microseconds(3_600_000_000))
                );
                assert_eq!(stored.allow, PauseAllow::Nothing);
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
