//! The conformance suite for runkon-flow's workflow stores.

/// Conformance tests for a runkon-flow workflow store: the backend contract that
/// `runkon_flow::traits::persistence` documents, checked through the store traits alone.
///
/// ```ignore
/// mod in_memory {
///     use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
///     runkon_test_support::flow_store_conformance!(InMemoryWorkflowPersistence::new());
/// }
///
/// mod sqlite {
///     runkon_test_support::flow_store_conformance!(
///         sqlite_store(),
///         newer_schema: sqlite_newer_schema
///     );
/// }
/// ```
///
/// - `make_store` is an expression, evaluated once per test, giving a fresh store that
///   implements `WorkflowPersistence` and `SchemaStore` and is already migrated.
/// - `newer_schema` (optional) is a function or closure taking no arguments that builds a
///   database whose stored schema version is newer than this build's, and returns
///   `(opened, raw)`: `opened` is the result of opening it the checked way (which must be
///   an error), and `raw` a store on the same database opened without the check, whose
///   `migrate` must refuse. Only a backend with a persisted schema supplies it; the
///   in-memory store has none to be newer.
///
/// The macro expands to a `conformance` module of `#[test]` functions, so invoke it once
/// per module. It names runkon-flow's types by absolute path (`::runkon_flow`,
/// `::chrono`, `::ulid`), so it expands only in a crate that depends on runkon-flow,
/// chrono and ulid (runkon-flow's own integration tests do). Times come from a
/// [`FakeClock`](crate::FakeClock) far from the real one, which catches a backend that
/// reads its own clock.
///
/// It covers: stale-writer fencing after a lease takeover, the lease-expiry boundary and
/// refresh, an out-of-range TTL, release then takeover, run-status transitions and their guards, the fenced reopen of a
/// failed or stopped run (and its refusal of completed and cancelled runs), the
/// waiting/cleared contract with propagation to a parent, times taken from the caller,
/// crate-made ULID ids, idempotent fan-out inserts, a `NULL` `gate_timeout` for a gate
/// with no time limit, idempotent migration and, with
/// `newer_schema`, refusing a newer schema.
#[macro_export]
macro_rules! flow_store_conformance {
    (@module $make_store:expr; $($extra:item)*) => {
        mod conformance {
            #[allow(unused_imports)]
            use super::*;

            use ::runkon_flow::traits::persistence::prelude::*;
            use ::runkon_flow::traits::persistence::{
                FanOutItemStatus, FanOutItemUpdate, GateStepInfo, NewRun, NewStep,
                RunStatusWrite, StepUpdate,
            };
            use ::runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
            use ::runkon_flow::engine_error::EngineError;
            use ::runkon_flow::types::{GateWait, WaitingOn, WorkflowRun};
            use ::runkon_flow::CancellationReason;
            use $crate::FakeClock;

            type Time = ::chrono::DateTime<::chrono::Utc>;

            const TTL: i64 = 60;

            fn new_run(p: &dyn WorkflowPersistence, parent: Option<&str>, now: Time) -> String {
                p.create_run(
                    NewRun {
                        workflow_name: "wf".to_string(),
                        parent_run_id: String::new(),
                        dry_run: false,
                        trigger: "conformance".to_string(),
                        definition_snapshot: None,
                        parent_workflow_run_id: parent.map(String::from),
                    },
                    now,
                )
                .expect("create_run")
                .id
            }

            /// A run leased by `token` and written `running`; returns (id, generation).
            fn running_run(
                p: &dyn WorkflowPersistence,
                parent: Option<&str>,
                token: &str,
                now: Time,
            ) -> (String, i64) {
                let id = new_run(p, parent, now);
                let generation = p
                    .acquire_lease(&id, token, TTL, now)
                    .expect("acquire_lease")
                    .expect("a new run's lease is free");
                assert_eq!(
                    p.update_run_status_fenced(
                        &id,
                        token,
                        generation,
                        WorkflowRunStatus::Running,
                        None,
                        None,
                        now,
                    )
                    .expect("update_run_status_fenced"),
                    RunStatusWrite::Applied
                );
                (id, generation)
            }

            fn run(p: &dyn WorkflowPersistence, id: &str) -> WorkflowRun {
                p.get_run(id).expect("get_run").expect("run exists")
            }

            fn new_step(run_id: &str, generation: i64, running: bool) -> NewStep {
                NewStep {
                    generation,
                    workflow_run_id: run_id.to_string(),
                    step_name: "step".to_string(),
                    role: "actor".to_string(),
                    can_commit: false,
                    position: 0,
                    iteration: 0,
                    retry_count: running.then_some(0),
                    gate: None,
                }
            }

            fn status_only(generation: i64, status: WorkflowStepStatus) -> StepUpdate {
                StepUpdate {
                    generation,
                    status,
                    child_run_id: None,
                    result_text: None,
                    context_out: None,
                    markers_out: None,
                    retry_count: None,
                    structured_output: None,
                    step_error: None,
                    output_file: None,
                }
            }

            /// A gate step moved to `waiting` at `now`; returns its id.
            fn waiting_gate(
                p: &dyn WorkflowPersistence,
                run_id: &str,
                generation: i64,
                now: Time,
            ) -> String {
                let mut step = new_step(run_id, generation, false);
                step.role = "gate".to_string();
                step.gate = Some(GateStepInfo {
                    gate_type: ::runkon_flow::dsl::GateKind::HumanApproval,
                    prompt: None,
                    timeout_secs: Some(60),
                    options: vec![],
                });
                let id = p.insert_step(step, now).expect("insert gate step");
                p.update_step(&id, status_only(generation, WorkflowStepStatus::Waiting), now)
                    .expect("gate step to waiting");
                id
            }

            fn person_wait(run_id: &str, since: Time) -> WaitingOn {
                WaitingOn::Person(GateWait {
                    run_id: run_id.to_string(),
                    step_id: None,
                    gate_name: "approve".to_string(),
                    kind: ::runkon_flow::dsl::GateKind::HumanApproval,
                    prompt: None,
                    options: vec![],
                    approvals_needed: None,
                    since: since.to_rfc3339(),
                })
            }

            /// A stored time, in RFC 3339 or SQLite's `YYYY-MM-DD HH:MM:SS` (UTC).
            fn parse_time(s: &str) -> Time {
                ::chrono::DateTime::parse_from_rfc3339(s)
                    .map(|t| t.with_timezone(&::chrono::Utc))
                    .or_else(|_| {
                        ::chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
                            .map(|t| t.and_utc())
                    })
                    .unwrap_or_else(|e| panic!("unparseable stored time {s:?}: {e}"))
            }

            fn assert_time(stored: Option<&str>, expected: Time, what: &str) {
                let stored = stored.unwrap_or_else(|| panic!("{what} is not set"));
                assert_eq!(parse_time(stored), expected, "{what} must be the caller's now");
            }

            fn is_lease_lost<T>(r: &Result<T, EngineError>) -> bool {
                matches!(r, Err(EngineError::Cancelled(CancellationReason::LeaseLost)))
            }

            /// A run's status, wait, `ended_at`, owner and generation, and its step rows.
            type Snapshot = (String, Option<WaitingOn>, Option<String>, Option<String>, i64, Vec<String>);

            /// What a stale writer must leave unchanged on a run and its steps.
            fn snapshot(p: &dyn WorkflowPersistence, id: &str) -> Snapshot {
                let r = run(p, id);
                let mut steps: Vec<String> = p
                    .get_steps(id)
                    .expect("get_steps")
                    .into_iter()
                    .map(|s| format!("{}:{}:{:?}:{:?}", s.id, s.status, s.started_at, s.ended_at))
                    .collect();
                steps.sort();
                (
                    r.status.to_string(),
                    r.waiting_on,
                    r.ended_at,
                    r.owner_token,
                    r.generation,
                    steps,
                )
            }

            /// After B takes an expired lease over, every write fenced by A's token and
            /// generation changes nothing and tells A so.
            #[test]
            fn stale_writer_is_fenced_after_a_takeover() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let (id, gen_a) = running_run(p, None, "a", clock.now());
                let step_a = p
                    .insert_step(new_step(&id, gen_a, true), clock.now())
                    .expect("A inserts a step while it holds the lease");

                clock.advance(TTL / 2);
                assert_eq!(
                    p.acquire_lease(&id, "b", TTL, clock.now()).unwrap(),
                    None,
                    "A's lease has not expired"
                );
                clock.advance(TTL);
                let gen_b = p
                    .acquire_lease(&id, "b", TTL, clock.now())
                    .unwrap()
                    .expect("A's lease expired at the caller's now, so B takes over");
                assert_ne!(gen_a, gen_b, "a takeover bumps the generation");
                assert_eq!(run(p, &id).owner_token.as_deref(), Some("b"));
                assert!(p
                    .set_run_waiting(&id, "b", gen_b, &person_wait(&id, clock.now()))
                    .unwrap());

                let before = snapshot(p, &id);
                let now = clock.advance(1);
                assert!(is_lease_lost(&p.insert_step(new_step(&id, gen_a, true), now)));
                assert!(is_lease_lost(&p.update_step(
                    &step_a,
                    status_only(gen_a, WorkflowStepStatus::Running),
                    now
                )));
                assert!(is_lease_lost(&p.update_step(
                    &step_a,
                    StepUpdate::completed(gen_a, None, Some("stale".into()), None, None, 0, None),
                    now
                )));
                for status in [
                    WorkflowRunStatus::Running,
                    WorkflowRunStatus::Completed,
                    WorkflowRunStatus::Failed,
                    WorkflowRunStatus::Cancelled,
                ] {
                    assert!(is_lease_lost(&p.update_run_status_fenced(
                        &id,
                        "a",
                        gen_a,
                        status,
                        Some("stale"),
                        None,
                        now
                    )));
                }
                assert!(!p.set_run_waiting(&id, "a", gen_a, &person_wait(&id, now)).unwrap());
                assert!(!p.clear_run_waiting(&id, "a", gen_a).unwrap());
                assert!(is_lease_lost(&p.reopen_ended_run(&id, "a", gen_a)));
                assert!(!p.release_lease(&id, "a", gen_a).unwrap());
                // A's token at B's generation is no better.
                assert!(is_lease_lost(&p.update_run_status_fenced(
                    &id,
                    "a",
                    gen_b,
                    WorkflowRunStatus::Completed,
                    None,
                    None,
                    now
                )));
                assert_eq!(snapshot(p, &id), before, "a stale writer changes nothing");
                assert!(run(p, &id).result_summary.is_none());
            }

            /// A lease holds until its `lease_until`, measured against the caller's now; the
            /// holder's refresh keeps the generation and extends the lease from its now.
            #[test]
            fn lease_expiry_follows_the_callers_clock() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let t0 = clock.now();
                let id = new_run(p, None, t0);
                let gen = p.acquire_lease(&id, "a", TTL, t0).unwrap().unwrap();

                let secs = |s: i64| t0 + ::chrono::Duration::seconds(s);
                assert_eq!(p.acquire_lease(&id, "b", TTL, secs(TTL - 1)).unwrap(), None);
                assert_eq!(
                    p.acquire_lease(&id, "b", TTL, secs(TTL)).unwrap(),
                    None,
                    "a lease holds at exactly its lease_until"
                );

                // The holder refreshes at t0 + 30: same generation, lease to t0 + 90.
                assert_eq!(p.acquire_lease(&id, "a", TTL, secs(30)).unwrap(), Some(gen));
                assert_eq!(
                    p.acquire_lease(&id, "b", TTL, secs(TTL + 1)).unwrap(),
                    None,
                    "the refresh extended the lease from the holder's now"
                );
                assert_eq!(
                    p.acquire_lease(&id, "b", TTL, secs(30 + TTL + 1)).unwrap(),
                    Some(gen + 1),
                    "an expired lease is taken over at the next generation"
                );
                assert_eq!(
                    p.acquire_lease(&id, "b", TTL, secs(30 + TTL + 2)).unwrap(),
                    Some(gen + 1),
                    "the new holder re-acquires without a generation bump"
                );
                assert_eq!(p.acquire_lease("missing", "a", TTL, t0).unwrap(), None);
            }

            /// A TTL whose expiry can't be represented is an error, not a panic, and
            /// changes nothing.
            #[test]
            fn out_of_range_ttl_is_an_error() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let (id, gen) = running_run(p, None, "a", clock.now());
                let before = run(p, &id);
                // Too big for a duration, past year 9999, and before year 0.
                for ttl in [i64::MAX, 10_000 * 366 * 86_400, -10_000 * 366 * 86_400] {
                    let result = p.acquire_lease(&id, "a", ttl, clock.now());
                    assert!(
                        matches!(
                            &result,
                            Err(EngineError::Persistence(m))
                                if m.contains(&id) && m.contains(&ttl.to_string())
                        ),
                        "ttl {ttl}: {result:?}"
                    );
                }
                let after = run(p, &id);
                assert_eq!(after.owner_token.as_deref(), Some("a"));
                assert_eq!(after.generation, gen);
                assert_eq!(after.lease_until, before.lease_until);
                // The store still works after the refusals.
                assert_eq!(p.acquire_lease(&id, "a", TTL, clock.now()).unwrap(), Some(gen));
            }

            /// A released lease is free at once, to any token, at the next generation; a
            /// second release changes nothing.
            #[test]
            fn released_lease_is_taken_over_at_once() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let (id, gen) = running_run(p, None, "a", clock.now());
                assert!(p.release_lease(&id, "a", gen).unwrap());
                assert!(!p.release_lease(&id, "a", gen).unwrap(), "release is idempotent");
                let after = run(p, &id);
                assert!(after.owner_token.is_none());
                assert_eq!(after.generation, gen, "release leaves the generation");
                assert_eq!(after.status, WorkflowRunStatus::Running, "and the status");

                assert_eq!(
                    p.acquire_lease(&id, "c", TTL, clock.now()).unwrap(),
                    Some(gen + 1),
                    "no wait for the old lease to expire"
                );
                assert!(is_lease_lost(&p.update_run_status_fenced(
                    &id,
                    "a",
                    gen,
                    WorkflowRunStatus::Completed,
                    None,
                    None,
                    clock.now()
                )));
                assert!(is_lease_lost(&p.insert_step(new_step(&id, gen, true), clock.now())));
            }

            /// #270's guards: terminal statuses are sticky, `cancelling` only finishes as
            /// `cancelled`, `waiting` is refused, and an applied terminal write sets
            /// `ended_at` to the caller's now.
            #[test]
            fn run_status_transitions_are_guarded() {
                use WorkflowRunStatus::*;
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();

                for terminal in [Completed, Failed, Cancelled, Stopped] {
                    let (id, gen) = running_run(p, None, "tok", clock.now());
                    let ended = clock.advance(5);
                    assert_eq!(
                        p.update_run_status_fenced(
                            &id,
                            "tok",
                            gen,
                            terminal.clone(),
                            Some("sum"),
                            None,
                            ended
                        )
                        .unwrap(),
                        RunStatusWrite::Applied
                    );
                    assert_time(run(p, &id).ended_at.as_deref(), ended, "ended_at");
                    let later = clock.advance(5);
                    for next in [Pending, Running, Completed, Failed, Cancelled, Stopped, Cancelling] {
                        assert_eq!(
                            p.update_run_status(&id, next.clone(), None, None, later).unwrap(),
                            RunStatusWrite::Kept { status: terminal.clone() },
                            "{terminal} -> {next}"
                        );
                    }
                    let got = run(p, &id);
                    assert_eq!(got.status, terminal);
                    assert_time(got.ended_at.as_deref(), ended, "ended_at, unchanged");
                    assert_eq!(got.result_summary.as_deref(), Some("sum"));
                }

                let (id, gen) = running_run(p, None, "tok", clock.now());
                let gate = waiting_gate(p, &id, gen, clock.now());
                assert_eq!(
                    p.update_run_status(&id, Cancelling, None, None, clock.now()).unwrap(),
                    RunStatusWrite::Applied
                );
                for next in [Running, Completed, Failed, Stopped] {
                    assert_eq!(
                        p.update_run_status_fenced(&id, "tok", gen, next, None, None, clock.now())
                            .unwrap(),
                        RunStatusWrite::Kept { status: Cancelling }
                    );
                }
                let cancelled = clock.advance(5);
                assert_eq!(
                    p.update_run_status_fenced(&id, "tok", gen, Cancelled, None, None, cancelled)
                        .unwrap(),
                    RunStatusWrite::Applied
                );
                let gate_row = p
                    .get_steps(&id)
                    .unwrap()
                    .into_iter()
                    .find(|s| s.id == gate)
                    .expect("gate row");
                assert_eq!(gate_row.status, WorkflowStepStatus::Failed, "cancel settles gates");
                assert_eq!(gate_row.step_error.as_deref(), Some("cancelled"));
                assert_time(gate_row.ended_at.as_deref(), cancelled, "settled gate's ended_at");

                let (id, gen) = running_run(p, None, "tok", clock.now());
                assert!(matches!(
                    p.update_run_status(&id, Waiting, None, None, clock.now()),
                    Err(EngineError::Persistence(_))
                ));
                assert!(matches!(
                    p.update_run_status_fenced(&id, "tok", gen, Waiting, None, None, clock.now()),
                    Err(EngineError::Persistence(_))
                ));
                assert!(matches!(
                    p.update_run_status("missing", Running, None, None, clock.now()),
                    Err(EngineError::Persistence(_))
                ));
            }

            /// `reopen_ended_run` is fenced and reopens only a `failed` or `stopped` run,
            /// clearing what the ended run recorded; `completed` and `cancelled` are final.
            #[test]
            fn reopen_ended_run_reopens_failed_and_stopped_only() {
                use WorkflowRunStatus::*;
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();

                let (id, gen) = running_run(p, None, "tok", clock.now());
                assert!(!p.reopen_ended_run(&id, "tok", gen).unwrap(), "running");
                assert_eq!(run(p, &id).status, Running);

                let pending = new_run(p, None, clock.now());
                let pending_gen = p
                    .acquire_lease(&pending, "tok", TTL, clock.now())
                    .unwrap()
                    .expect("a new run's lease is free");
                assert!(
                    !p.reopen_ended_run(&pending, "tok", pending_gen).unwrap(),
                    "pending"
                );
                assert_eq!(run(p, &pending).status, Pending);

                for ended in [Failed, Stopped] {
                    let (id, gen) = running_run(p, None, "tok", clock.now());
                    assert!(p.set_run_waiting(&id, "tok", gen, &person_wait(&id, clock.now())).unwrap());
                    let at = clock.advance(5);
                    assert_eq!(
                        p.update_run_status_fenced(
                            &id,
                            "tok",
                            gen,
                            ended.clone(),
                            Some("sum"),
                            Some("boom"),
                            at
                        )
                        .unwrap(),
                        RunStatusWrite::Applied
                    );

                    // A stale token or a stale generation is refused and changes nothing.
                    assert!(is_lease_lost(&p.reopen_ended_run(&id, "other", gen)), "{ended}");
                    assert!(is_lease_lost(&p.reopen_ended_run(&id, "tok", gen + 1)), "{ended}");
                    let kept = run(p, &id);
                    assert_eq!(kept.status, ended);
                    assert_eq!(kept.error.as_deref(), Some("boom"));
                    assert_eq!(kept.result_summary.as_deref(), Some("sum"));
                    assert_time(kept.ended_at.as_deref(), at, "ended_at, kept");

                    assert!(p.reopen_ended_run(&id, "tok", gen).unwrap(), "{ended}");
                    let got = run(p, &id);
                    assert_eq!(got.status, Running, "{ended}");
                    assert!(got.ended_at.is_none(), "{ended}");
                    assert!(got.error.is_none(), "{ended}");
                    assert!(got.result_summary.is_none(), "{ended}");
                    assert!(got.waiting_on.is_none(), "{ended}");
                }

                for terminal in [Completed, Cancelled] {
                    let (id, gen) = running_run(p, None, "tok", clock.now());
                    let at = clock.advance(5);
                    assert_eq!(
                        p.update_run_status_fenced(
                            &id,
                            "tok",
                            gen,
                            terminal.clone(),
                            Some("sum"),
                            None,
                            at
                        )
                        .unwrap(),
                        RunStatusWrite::Applied
                    );
                    assert!(!p.reopen_ended_run(&id, "tok", gen).unwrap(), "{terminal}");
                    let got = run(p, &id);
                    assert_eq!(got.status, terminal);
                    assert_time(got.ended_at.as_deref(), at, "ended_at, unchanged");
                    assert_eq!(got.result_summary.as_deref(), Some("sum"));
                }

                assert!(matches!(
                    p.reopen_ended_run("missing", "tok", 1),
                    Err(EngineError::Persistence(_))
                ));
            }

            /// `set_run_waiting` is the way into `waiting` and is idempotent;
            /// `clear_run_waiting` on a run that isn't waiting changes nothing; a child's
            /// wait shows on its parent until it clears.
            #[test]
            fn waiting_and_cleared_contract() {
                use WorkflowRunStatus::*;
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();

                let (parent, _) = running_run(p, None, "parent", clock.now());
                let (child, gen) = running_run(p, Some(&parent), "child", clock.now());
                assert!(!p.clear_run_waiting(&child, "child", gen).unwrap(), "not waiting");
                assert_eq!(run(p, &child).status, Running);

                let wait = person_wait(&child, clock.now());
                assert!(p.set_run_waiting(&child, "child", gen, &wait).unwrap());
                let first = snapshot(p, &child);
                assert!(p.set_run_waiting(&child, "child", gen, &wait).unwrap());
                assert_eq!(snapshot(p, &child), first, "setting the same wait is idempotent");
                let got = run(p, &child);
                assert_eq!(got.status, Waiting);
                assert_eq!(got.waiting_on.as_ref(), Some(&wait));

                let up = run(p, &parent);
                assert_eq!(up.status, Waiting, "the child's wait shows on its parent");
                assert_eq!(up.waiting_on.as_ref(), Some(&wait));

                assert!(p.clear_run_waiting(&child, "child", gen).unwrap());
                assert!(!p.clear_run_waiting(&child, "child", gen).unwrap(), "idempotent");
                let got = run(p, &child);
                assert_eq!(got.status, Running);
                assert!(got.waiting_on.is_none());
                let up = run(p, &parent);
                assert_eq!(up.status, Running, "clearing returns the parent to running");
                assert!(up.waiting_on.is_none());

                // Refused on cancelling and terminal runs.
                assert_eq!(
                    p.update_run_status(&child, Cancelling, None, None, clock.now()).unwrap(),
                    RunStatusWrite::Applied
                );
                assert!(!p.set_run_waiting(&child, "child", gen, &wait).unwrap());
                assert_eq!(run(p, &child).status, Cancelling);
                let (done, gen) = running_run(p, None, "tok", clock.now());
                assert_eq!(
                    p.update_run_status(&done, Completed, None, None, clock.now()).unwrap(),
                    RunStatusWrite::Applied
                );
                assert!(!p
                    .set_run_waiting(&done, "tok", gen, &person_wait(&done, clock.now()))
                    .unwrap());
                assert_eq!(run(p, &done).status, Completed);
            }

            /// Every time a store writes comes from the caller's now, never a clock of
            /// its own.
            #[test]
            fn written_times_come_from_the_caller() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();

                let created = clock.now();
                let (id, gen) = running_run(p, None, "tok", created);
                assert_time(Some(run(p, &id).started_at.as_str()), created, "run started_at");

                let started = clock.advance(3);
                let step = p.insert_step(new_step(&id, gen, true), started).unwrap();
                let ended = clock.advance(3);
                p.update_step(
                    &step,
                    StepUpdate::completed(gen, None, None, None, None, 0, None),
                    ended,
                )
                .unwrap();
                let row = p
                    .get_steps(&id)
                    .unwrap()
                    .into_iter()
                    .find(|s| s.id == step)
                    .expect("step row");
                assert_time(row.started_at.as_deref(), started, "step started_at");
                assert_time(row.ended_at.as_deref(), ended, "step ended_at");

                let pending = p.insert_step(new_step(&id, gen, false), clock.now()).unwrap();
                let restarted = clock.advance(3);
                p.update_step(&pending, status_only(gen, WorkflowStepStatus::Running), restarted)
                    .unwrap();
                let row = p
                    .get_steps(&id)
                    .unwrap()
                    .into_iter()
                    .find(|s| s.id == pending)
                    .expect("step row");
                assert_time(row.started_at.as_deref(), restarted, "started_at on update");

                let ctx = ::std::collections::HashMap::new();
                let a = p.insert_fan_out_item(&step, "t", "a", "ref-a", &ctx).unwrap();
                let b = p.insert_fan_out_item(&step, "t", "b", "ref-b", &ctx).unwrap();
                let dispatched = clock.advance(3);
                p.update_fan_out_item(
                    &a,
                    FanOutItemUpdate::Running { child_run_id: "child".into() },
                    dispatched,
                )
                .unwrap();
                let completed = clock.advance(3);
                p.batch_update_fan_out_items(
                    &[
                        (a.clone(), FanOutItemUpdate::Terminal { status: FanOutItemStatus::Completed }),
                        (b.clone(), FanOutItemUpdate::Terminal { status: FanOutItemStatus::Failed }),
                    ],
                    completed,
                )
                .unwrap();
                let items = p.get_fan_out_items(&step, None).unwrap();
                let item_a = items.iter().find(|i| i.id == a).expect("item a");
                let item_b = items.iter().find(|i| i.id == b).expect("item b");
                assert_time(item_a.dispatched_at.as_deref(), dispatched, "dispatched_at");
                assert_time(item_a.completed_at.as_deref(), completed, "completed_at");
                assert_time(item_b.completed_at.as_deref(), completed, "batch completed_at");

                let approve = waiting_gate(p, &id, gen, clock.now());
                let reject = waiting_gate(p, &id, gen, clock.now());
                let approved = clock.advance(3);
                assert_eq!(
                    p.approve_gate(&approve, "alice", None, None, approved).unwrap(),
                    ::runkon_flow::traits::persistence::GateAnswer::Recorded
                );
                let rejected = clock.advance(3);
                assert_eq!(
                    p.reject_gate(&reject, "bob", Some("no"), rejected).unwrap(),
                    ::runkon_flow::traits::persistence::GateAnswer::Recorded
                );
                let steps = p.get_steps(&id).unwrap();
                let row = steps.iter().find(|s| s.id == approve).expect("approved gate");
                assert_time(row.gate_approved_at.as_deref(), approved, "gate_approved_at");
                assert_time(row.ended_at.as_deref(), approved, "approved gate's ended_at");
                let row = steps.iter().find(|s| s.id == reject).expect("rejected gate");
                assert_time(row.ended_at.as_deref(), rejected, "rejected gate's ended_at");

                let finished = clock.advance(3);
                assert_eq!(
                    p.update_run_status_fenced(
                        &id,
                        "tok",
                        gen,
                        WorkflowRunStatus::Completed,
                        None,
                        None,
                        finished
                    )
                    .unwrap(),
                    RunStatusWrite::Applied
                );
                assert_time(run(p, &id).ended_at.as_deref(), finished, "run ended_at");
            }

            /// Run, step and fan-out item ids are ULIDs made by the crate; a duplicate
            /// fan-out item writes no second row.
            #[test]
            fn ids_are_crate_made_ulids() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let (id, gen) = running_run(p, None, "tok", clock.now());
                let step = p.insert_step(new_step(&id, gen, true), clock.now()).unwrap();
                let ctx = ::std::collections::HashMap::new();
                let item = p.insert_fan_out_item(&step, "t", "x", "ref", &ctx).unwrap();
                for (what, value) in [("run", &id), ("step", &step), ("fan-out item", &item)] {
                    assert!(
                        ::ulid::Ulid::from_string(value).is_ok(),
                        "{what} id {value:?} is not a ULID"
                    );
                }
                let second = p.insert_step(new_step(&id, gen, true), clock.now()).unwrap();
                assert_ne!(step, second, "each insert makes a new id");

                p.insert_fan_out_item(&step, "t", "x", "ref", &ctx).unwrap();
                assert_eq!(
                    p.get_fan_out_items(&step, None).unwrap().len(),
                    1,
                    "a duplicate (step, type, id) is idempotent"
                );
            }

            /// A gate step's `gate_timeout` reads back as `"{secs}s"`, and as `None`
            /// (`NULL`) for a gate with no time limit (`timeout = none`).
            #[test]
            fn gate_timeout_is_null_for_a_gate_with_no_limit() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let (id, gen) = running_run(p, None, "tok", clock.now());
                let limited = waiting_gate(p, &id, gen, clock.now());
                let mut step = new_step(&id, gen, false);
                step.role = "gate".to_string();
                step.gate = Some(GateStepInfo {
                    gate_type: ::runkon_flow::dsl::GateKind::HumanReview,
                    prompt: None,
                    timeout_secs: None,
                    options: vec![],
                });
                let unlimited = p.insert_step(step, clock.now()).expect("insert gate step");
                let steps = p.get_steps(&id).expect("get_steps");
                let row = |step_id: &str| {
                    steps
                        .iter()
                        .find(|s| s.id == step_id)
                        .expect("gate step row")
                        .clone()
                };
                assert_eq!(row(&limited).gate_timeout.as_deref(), Some("60s"));
                let unlimited = row(&unlimited);
                assert_eq!(unlimited.gate_type.as_deref(), Some("human_review"));
                assert_eq!(unlimited.gate_timeout, None, "no limit is stored as NULL");
            }

            /// `migrate` is idempotent, and a migrated store holds this build's version.
            #[test]
            fn migrate_is_idempotent() {
                let store = $make_store;
                store.migrate().expect("first migrate");
                store.migrate().expect("second migrate");
                let v = store.schema_version().expect("schema_version");
                assert_eq!(v.expected, ::runkon_flow::traits::schema::FLOW_SCHEMA_VERSION);
                assert_eq!(v.stored, Some(v.expected));
                assert!(v.is_current());
                assert!(!v.is_newer());

                // The store still works after a repeated migrate.
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let (id, _) = running_run(p, None, "tok", clock.now());
                assert_eq!(run(p, &id).status, WorkflowRunStatus::Running);
            }

            $($extra)*
        }
    };
    ($make_store:expr $(,)?) => {
        $crate::flow_store_conformance!(@module $make_store;);
    };
    ($make_store:expr, newer_schema: $open_newer:expr $(,)?) => {
        $crate::flow_store_conformance!(@module $make_store;
            /// A database migrated by a newer build is refused when opened the checked
            /// way, and `migrate` won't touch it.
            #[test]
            fn newer_schema_is_refused() {
                let (opened, raw) = ($open_newer)();
                assert!(opened.is_err(), "opening a newer schema must be refused");
                let v = raw.schema_version().expect("schema_version");
                assert!(v.is_newer(), "the database must hold a newer version: {v:?}");
                assert!(raw.migrate().is_err(), "migrate must refuse a newer schema");
                assert_eq!(raw.schema_version().expect("schema_version"), v, "unchanged");
            }
        );
    };
}
