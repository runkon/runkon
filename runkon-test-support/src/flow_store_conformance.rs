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
///         newer_schema: sqlite_newer_schema,
///         dismiss: |s: &SqliteWorkflowPersistence, id: &str| s.set_run_dismissed(id, true)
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
/// - `dismiss` (optional) is a function or closure taking `(&store, run_id: &str)` that
///   marks the run dismissed, as a host does. The traits have no method for it, so a
///   backend supplies one to have `list_runs`'s handling of dismissed runs checked.
///
/// The optional arguments come in this order, each at most once.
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
/// guarded cancel of an unheld failed or stopped run (and its refusal of every other
/// status and of a held run), the
/// waiting/cleared contract with propagation to a parent, times taken from the caller,
/// crate-made ULID ids, idempotent fan-out inserts, a `NULL` `gate_timeout` for a gate
/// with no time limit, a step's script source written at insert, idempotent migration, and `list_runs`: each filter (statuses,
/// workflow name, roots only, the children of one run, a combination), ended runs
/// included, paging with the cursor while runs are added between pages, a fixed order
/// for runs made in the same millisecond, the refused limits and cursors, and the
/// definition snapshot left out with its flag set, and step usage: rows written and read
/// back, a write for a missing run refused, `run_usage` sums with and without child runs,
/// and each listed run's own totals, `get_runs` for several ids, and run waits: rows opened, read back and closed
/// once, a pool wait opened by `set_run_waiting` and closed by a status write (never on an
/// ancestor), and the gap before a resume written by `reopen_ended_run_at` only when it
/// reopens the run, and pause requests: stored once on the root and read from any run of
/// its tree, refused on an ended or cancelling run, cleared by a terminal write, and a
/// `Paused` wait shown first on the ancestors. With `newer_schema`, it checks that a
/// newer schema is refused; with `dismiss`, that dismissed runs are left out by default
/// and listed on request.
#[macro_export]
macro_rules! flow_store_conformance {
    (
        $make_store:expr
        $(, newer_schema: $open_newer:expr)?
        $(, dismiss: $dismiss:expr)?
        $(,)?
    ) => {
        mod conformance {
            #[allow(unused_imports)]
            use super::*;

            use ::runkon_flow::traits::persistence::prelude::*;
            use ::runkon_flow::traits::persistence::{
                FanOutItemStatus, FanOutItemUpdate, GateStepInfo, NewRun, NewStep, PauseWrite,
                RunFilter, RunStatusWrite, ScriptSource, StepUpdate, LIST_RUNS_LIMIT,
            };
            use ::runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
            use ::runkon_flow::engine_error::EngineError;
            use ::runkon_flow::types::{
                GateWait, NewRunWait, PauseRequest, RunWaitKind, RunWaitRow, StepUsage,
                UsageTotals, WaitingOn, WorkflowRun, WorkflowRunStep,
            };
            use ::runkon_flow::CancellationReason;
            use $crate::FakeClock;

            type Time = ::chrono::DateTime<::chrono::Utc>;

            const TTL: i64 = 60;

            fn new_run(p: &dyn WorkflowPersistence, parent: Option<&str>, now: Time) -> String {
                listed_run(p, "wf", parent, None, now)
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
                    script: None,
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
                    failure_cause: None,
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

            /// `cancel_ended_run` cancels a `failed` or `stopped` run no engine holds, with
            /// the reason and the caller's `now`, settling its waiting steps. It refuses
            /// every other status and a run whose lease is live, changing nothing, and a
            /// run it cancelled can't be reopened.
            #[test]
            fn cancel_ended_run_cancels_an_unheld_failed_or_stopped_run_only() {
                use WorkflowRunStatus::*;
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();

                // A run that ended with `status`, a gate left waiting, and its engine gone.
                let ended_run = |status: WorkflowRunStatus| -> (String, String) {
                    let (id, gen) = running_run(p, None, "tok", clock.now());
                    let gate = waiting_gate(p, &id, gen, clock.now());
                    assert_eq!(
                        p.update_run_status_fenced(
                            &id,
                            "tok",
                            gen,
                            status,
                            Some("sum"),
                            Some("boom"),
                            clock.now()
                        )
                        .unwrap(),
                        RunStatusWrite::Applied
                    );
                    assert!(p.release_lease(&id, "tok", gen).unwrap());
                    (id, gate)
                };

                for ended in [Failed, Stopped] {
                    let (id, gate) = ended_run(ended.clone());
                    let at = clock.advance(5);
                    assert!(p.cancel_ended_run(&id, "no resume", at).unwrap(), "{ended}");
                    let got = run(p, &id);
                    assert_eq!(got.status, Cancelled, "{ended}");
                    assert_eq!(got.error.as_deref(), Some("no resume"));
                    assert_eq!(got.result_summary.as_deref(), Some("sum"), "kept");
                    assert!(got.waiting_on.is_none());
                    assert_time(got.ended_at.as_deref(), at, "ended_at of the cancel");
                    assert!(p.is_run_cancelled(&id).unwrap());
                    let gate_row = p
                        .get_steps(&id)
                        .unwrap()
                        .into_iter()
                        .find(|s| s.id == gate)
                        .expect("gate row");
                    assert_eq!(gate_row.status, WorkflowStepStatus::Failed, "{ended}");
                    assert_eq!(gate_row.step_error.as_deref(), Some("cancelled"));
                    assert_time(gate_row.ended_at.as_deref(), at, "settled gate's ended_at");

                    // Final: a second cancel and a later resume change nothing.
                    let cancelled = snapshot(p, &id);
                    assert!(!p.cancel_ended_run(&id, "again", clock.now()).unwrap());
                    let gen = p
                        .acquire_lease(&id, "resume", TTL, clock.now())
                        .unwrap()
                        .expect("the cancelled run's lease is free");
                    assert!(!p.reopen_ended_run(&id, "resume", gen).unwrap(), "{ended}");
                    assert!(!p.reopen_ended_run_at(&id, "resume", gen, clock.now()).unwrap());
                    let got = run(p, &id);
                    assert_eq!(got.status, Cancelled, "the resume is refused");
                    assert_eq!(got.error.as_deref(), Some("no resume"));
                    assert_eq!(cancelled.5, snapshot(p, &id).5, "steps unchanged");
                }

                // Every other status, with no engine holding the run, is refused.
                let mut refused = Vec::new();
                for terminal in [Completed, Cancelled] {
                    refused.push((terminal.to_string(), ended_run(terminal).0));
                }
                refused.push(("pending".to_string(), new_run(p, None, clock.now())));
                let (running, gen) = running_run(p, None, "tok", clock.now());
                assert!(p.release_lease(&running, "tok", gen).unwrap());
                refused.push(("running".to_string(), running));
                let (cancelling, gen) = running_run(p, None, "tok", clock.now());
                assert_eq!(
                    p.update_run_status(&cancelling, Cancelling, None, None, clock.now())
                        .unwrap(),
                    RunStatusWrite::Applied
                );
                assert!(p.release_lease(&cancelling, "tok", gen).unwrap());
                refused.push(("cancelling".to_string(), cancelling));
                for (what, id) in refused {
                    let before = snapshot(p, &id);
                    let error = run(p, &id).error;
                    assert!(!p.cancel_ended_run(&id, "no resume", clock.now()).unwrap(), "{what}");
                    assert_eq!(snapshot(p, &id), before, "{what} is unchanged");
                    assert_eq!(run(p, &id).error, error, "{what} keeps its error");
                }

                // A failed run whose lease is live (a resume holds it) is refused until
                // the lease runs out.
                let (held, gen) = running_run(p, None, "tok", clock.now());
                assert_eq!(
                    p.update_run_status_fenced(&held, "tok", gen, Failed, None, Some("boom"), clock.now())
                        .unwrap(),
                    RunStatusWrite::Applied
                );
                let before = snapshot(p, &held);
                assert!(!p.cancel_ended_run(&held, "no resume", clock.now()).unwrap(), "held");
                assert_eq!(snapshot(p, &held), before, "a held run is unchanged");
                assert_eq!(run(p, &held).error.as_deref(), Some("boom"));
                let expired = clock.advance(TTL + 1);
                assert!(p.cancel_ended_run(&held, "no resume", expired).unwrap(), "expired");
                let got = run(p, &held);
                assert_eq!(got.status, Cancelled);
                assert_eq!(got.owner_token.as_deref(), Some("tok"), "the owner is left");
                assert_eq!(got.generation, gen, "the generation is left");

                assert!(matches!(
                    p.cancel_ended_run("missing", "no resume", clock.now()),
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
                    p.approve_gate(&id, &approve, "alice", None, None, approved).unwrap(),
                    ::runkon_flow::traits::persistence::GateAnswer::Recorded
                );
                let rejected = clock.advance(3);
                assert_eq!(
                    p.reject_gate(&id, &reject, "bob", Some("no"), rejected).unwrap(),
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

            /// A step inserted with a script source reads back its `script_file` and
            /// `script_layer`; a step inserted without one reads back `None` for both.
            #[test]
            fn script_source_round_trips() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let (id, gen) = running_run(p, None, "tok", clock.now());
                let mut step = new_step(&id, gen, true);
                step.role = "script".to_string();
                step.script = Some(ScriptSource {
                    file: "/base/.conductor/scripts/verify.py".to_string(),
                    layer: "fallback:0".to_string(),
                });
                let with = p.insert_step(step, clock.now()).expect("insert script step");
                let without = p
                    .insert_step(new_step(&id, gen, true), clock.now())
                    .expect("insert plain step");
                let steps = p.get_steps(&id).expect("get_steps");
                let row = |step_id: &str| {
                    steps
                        .iter()
                        .find(|s| s.id == step_id)
                        .expect("step row")
                        .clone()
                };
                let with = row(&with);
                assert_eq!(
                    with.script_file.as_deref(),
                    Some("/base/.conductor/scripts/verify.py")
                );
                assert_eq!(with.script_layer.as_deref(), Some("fallback:0"));
                let without = row(&without);
                assert_eq!(without.script_file, None);
                assert_eq!(without.script_layer, None);
            }

            /// A failed update with a cause reads back with it; reopening the row to
            /// `running` clears it, and a failure without a cause stores none.
            #[test]
            fn failure_cause_is_stored_with_a_failure_and_cleared_on_reopen() {
                use ::runkon_flow::types::StepFailureCause;
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let (id, gen) = running_run(p, None, "tok", clock.now());
                let step = p
                    .insert_step(new_step(&id, gen, true), clock.now())
                    .expect("insert step");
                let cause = StepFailureCause::TurnLimit {
                    turns: 40,
                    limit: 40,
                };
                let cause_of = |p: &dyn WorkflowPersistence| {
                    p.get_steps(&id)
                        .expect("get_steps")
                        .into_iter()
                        .find(|s| s.id == step)
                        .expect("step row")
                        .failure_cause
                };

                p.update_step(
                    &step,
                    StepUpdate::failed(gen, "turn_cap_reached: 40 turns", 0)
                        .with_failure_cause(Some(cause.clone())),
                    clock.now(),
                )
                .expect("failed update");
                assert_eq!(cause_of(p), Some(cause));

                p.update_step(
                    &step,
                    status_only(gen, WorkflowStepStatus::Running),
                    clock.now(),
                )
                .expect("reopen to running");
                assert_eq!(cause_of(p), None, "a reopened row starts without a cause");

                p.update_step(&step, StepUpdate::failed(gen, "boom", 1), clock.now())
                    .expect("failed update without a cause");
                assert_eq!(cause_of(p), None);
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

            /// A pending run of `workflow` under `parent`, with or without a definition
            /// snapshot; returns its id.
            fn listed_run(
                p: &dyn WorkflowPersistence,
                workflow: &str,
                parent: Option<&str>,
                snapshot: Option<&str>,
                now: Time,
            ) -> String {
                p.create_run(
                    NewRun {
                        workflow_name: workflow.to_string(),
                        parent_run_id: String::new(),
                        dry_run: false,
                        trigger: "conformance".to_string(),
                        definition_snapshot: snapshot.map(String::from),
                        parent_workflow_run_id: parent.map(String::from),
                    },
                    now,
                )
                .expect("create_run")
                .id
            }

            /// A run that ran and ended with `status`; returns its id.
            fn ended_run(p: &dyn WorkflowPersistence, status: WorkflowRunStatus, now: Time) -> String {
                let (id, _) = running_run(p, None, "tok", now);
                assert_eq!(
                    p.update_run_status(&id, status, None, None, now)
                        .expect("update_run_status"),
                    RunStatusWrite::Applied
                );
                id
            }

            /// The ids of one page of `list_runs`.
            fn page(
                p: &dyn WorkflowPersistence,
                filter: &RunFilter,
                after: Option<&str>,
                limit: usize,
            ) -> Vec<String> {
                p.list_runs(filter, after, limit)
                    .expect("list_runs")
                    .into_iter()
                    .map(|r| r.id)
                    .collect()
            }

            /// Every id `filter` lists, one page at a time of `limit`.
            fn every_page(p: &dyn WorkflowPersistence, filter: &RunFilter, limit: usize) -> Vec<String> {
                remaining_pages(p, filter, Vec::new(), limit)
            }

            /// `seen`, followed by every page after its last id.
            fn remaining_pages(
                p: &dyn WorkflowPersistence,
                filter: &RunFilter,
                mut all: Vec<String>,
                limit: usize,
            ) -> Vec<String> {
                loop {
                    let ids = page(p, filter, all.last().map(String::as_str), limit);
                    let last = ids.len() < limit;
                    all.extend(ids);
                    if last {
                        return all;
                    }
                }
            }

            /// `ids`, newest first: the order `list_runs` returns.
            fn newest_first(ids: &[&String]) -> Vec<String> {
                let mut ids: Vec<String> = ids.iter().map(|id| (*id).clone()).collect();
                ids.sort_by(|a, b| b.cmp(a));
                ids
            }

            /// Ended runs are listed with the rest, and a status filter keeps only runs
            /// with one of its statuses.
            #[test]
            fn list_runs_filters_by_status() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let pending = new_run(p, None, clock.now());
                let (running, _) = running_run(p, None, "tok", clock.now());
                let completed = ended_run(p, WorkflowRunStatus::Completed, clock.now());
                let failed = ended_run(p, WorkflowRunStatus::Failed, clock.now());

                assert_eq!(
                    page(p, &RunFilter::new(), None, 10),
                    newest_first(&[&pending, &running, &completed, &failed]),
                    "the default lists every run, ended ones included"
                );
                assert_eq!(
                    page(p, &RunFilter::new().statuses([WorkflowRunStatus::Completed]), None, 10),
                    std::slice::from_ref(&completed)
                );
                assert_eq!(
                    page(
                        p,
                        &RunFilter::new()
                            .statuses([WorkflowRunStatus::Completed, WorkflowRunStatus::Failed]),
                        None,
                        10
                    ),
                    newest_first(&[&completed, &failed])
                );
                let repeated = RunFilter::new().statuses([
                    WorkflowRunStatus::Completed,
                    WorkflowRunStatus::Failed,
                    WorkflowRunStatus::Pending,
                    WorkflowRunStatus::Failed,
                ]);
                let expected = newest_first(&[&pending, &completed, &failed]);
                assert_eq!(
                    page(p, &repeated, None, 10),
                    expected,
                    "a status named twice lists its runs once"
                );
                assert_eq!(page(p, &repeated, None, 2), expected[..2]);
                assert_eq!(every_page(p, &repeated, 1), expected);
                let listed = p
                    .list_runs(&RunFilter::new().statuses([WorkflowRunStatus::Running]), None, 10)
                    .expect("list_runs");
                assert_eq!(listed.len(), 1);
                assert_eq!(listed[0].id, running);
                assert_eq!(listed[0].status, WorkflowRunStatus::Running);
                assert!(page(
                    p,
                    &RunFilter::new().statuses([WorkflowRunStatus::Cancelled]),
                    None,
                    10
                )
                .is_empty());
            }

            /// A workflow name filter matches the name exactly.
            #[test]
            fn list_runs_filters_by_workflow_name() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let deploy_a = listed_run(p, "deploy", None, None, clock.now());
                let _build = listed_run(p, "build", None, None, clock.now());
                let _longer = listed_run(p, "deploy-all", None, None, clock.now());
                let deploy_b = listed_run(p, "deploy", None, None, clock.now());
                assert_eq!(
                    page(p, &RunFilter::new().workflow_name("deploy"), None, 10),
                    newest_first(&[&deploy_a, &deploy_b])
                );
                assert!(page(p, &RunFilter::new().workflow_name("missing"), None, 10).is_empty());
            }

            /// Roots only lists runs with no parent run; the children of a run are its
            /// direct children, without grandchildren or another run's children.
            #[test]
            fn list_runs_filters_by_parent() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let root_a = listed_run(p, "wf", None, None, clock.now());
                let root_b = listed_run(p, "wf", None, None, clock.now());
                let child_a1 = listed_run(p, "wf", Some(&root_a), None, clock.now());
                let child_b = listed_run(p, "wf", Some(&root_b), None, clock.now());
                let child_a2 = listed_run(p, "wf", Some(&root_a), None, clock.now());
                let grandchild = listed_run(p, "wf", Some(&child_a1), None, clock.now());

                assert_eq!(
                    page(p, &RunFilter::new().roots_only(), None, 10),
                    newest_first(&[&root_a, &root_b])
                );
                assert_eq!(
                    page(p, &RunFilter::new().children_of(root_a.clone()), None, 10),
                    newest_first(&[&child_a1, &child_a2])
                );
                assert_eq!(
                    page(p, &RunFilter::new().children_of(child_a1.clone()), None, 10),
                    std::slice::from_ref(&grandchild)
                );
                assert_eq!(
                    page(p, &RunFilter::new(), None, 10),
                    newest_first(&[&root_a, &root_b, &child_a1, &child_b, &child_a2, &grandchild])
                );
            }

            /// An input filter keeps the runs whose input has exactly that value, alone and
            /// with a status filter; a run without the input is a non-match.
            #[test]
            fn list_runs_filters_by_input() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let a = new_run(p, None, clock.now());
                let b = new_run(p, None, clock.now());
                let c = new_run(p, None, clock.now());
                let _no_inputs = new_run(p, None, clock.now());
                let inputs = |v: &str| {
                    ::std::collections::HashMap::from([("repo".to_string(), v.to_string())])
                };
                store.set_run_inputs(&a, &inputs("x"));
                store.set_run_inputs(&b, &inputs("y"));
                store.set_run_inputs(&c, &inputs("x"));

                assert_eq!(
                    page(p, &RunFilter::new().input_equals("repo", "x"), None, 10),
                    newest_first(&[&a, &c])
                );
                assert!(page(p, &RunFilter::new().input_equals("repo", "z"), None, 10).is_empty());
                assert!(page(p, &RunFilter::new().input_equals("other", "x"), None, 10).is_empty());
                let both = RunFilter::new()
                    .input_equals("repo", "x")
                    .statuses([WorkflowRunStatus::Pending, WorkflowRunStatus::Running]);
                assert_eq!(page(p, &both, None, 10), newest_first(&[&a, &c]));
                let none = RunFilter::new()
                    .input_equals("repo", "x")
                    .statuses([WorkflowRunStatus::Completed]);
                assert!(page(p, &none, None, 10).is_empty());
            }

            /// `created_since` keeps the runs created at or after the time, and combines
            /// with the other filters.
            #[test]
            fn list_runs_filters_by_created_since() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let wait = || std::thread::sleep(std::time::Duration::from_millis(5));
                let old_a = new_run(p, None, clock.now());
                let old_b = listed_run(p, "other", None, None, clock.now());
                wait();
                let since = ::chrono::Utc::now();
                wait();
                let new_a = new_run(p, None, clock.now());
                let new_b = listed_run(p, "other", None, None, clock.now());

                assert_eq!(
                    page(p, &RunFilter::new().created_since(since), None, 10),
                    newest_first(&[&new_a, &new_b])
                );
                assert_eq!(
                    page(p, &RunFilter::new(), None, 10),
                    newest_first(&[&old_a, &old_b, &new_a, &new_b])
                );
                assert_eq!(
                    page(p, &RunFilter::new().created_since(since).workflow_name("wf"), None, 10),
                    std::slice::from_ref(&new_a)
                );
                let later = ::chrono::Utc::now() + ::chrono::Duration::hours(1);
                assert!(page(p, &RunFilter::new().created_since(later), None, 10).is_empty());
            }

            /// `get_runs` reads several runs in one call, newest first, each once, leaving
            /// out an id with no run.
            #[test]
            fn get_runs_reads_several_runs() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let a = listed_run(p, "wf", None, None, clock.now());
                let b = listed_run(p, "wf", Some(&a), None, clock.now());
                let _c = listed_run(p, "wf", None, None, clock.now());

                let ids = |wanted: &[&str]| -> Vec<String> {
                    let wanted: Vec<String> = wanted.iter().map(|id| id.to_string()).collect();
                    p.get_runs(&wanted)
                        .expect("get_runs")
                        .into_iter()
                        .map(|r| r.id)
                        .collect()
                };
                assert_eq!(
                    ids(&[&a, "01ARZ3NDEKTSV4RRFFQ69G5FAV", &b, &a]),
                    newest_first(&[&a, &b])
                );
                assert!(ids(&[]).is_empty());
            }

            /// `child_runs` lists the direct children of every run asked for in one call,
            /// newest first, each once, and none of an unlisted run's.
            #[test]
            fn child_runs_lists_the_children_of_several_runs() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let root_a = listed_run(p, "wf", None, None, clock.now());
                let root_b = listed_run(p, "wf", None, None, clock.now());
                let root_c = listed_run(p, "wf", None, None, clock.now());
                let child_a = listed_run(p, "wf", Some(&root_a), None, clock.now());
                let child_b = listed_run(p, "wf", Some(&root_b), None, clock.now());
                let _child_c = listed_run(p, "wf", Some(&root_c), None, clock.now());
                let grandchild = listed_run(p, "wf", Some(&child_a), None, clock.now());

                let ids = |parents: &[&String]| -> Vec<String> {
                    let parents: Vec<String> = parents.iter().map(|id| (*id).clone()).collect();
                    p.child_runs(&parents)
                        .expect("child_runs")
                        .into_iter()
                        .map(|r| r.id)
                        .collect()
                };
                assert_eq!(
                    ids(&[&root_a, &root_b, &root_a]),
                    newest_first(&[&child_a, &child_b]),
                    "the children of both, each once, without the grandchild"
                );
                assert_eq!(ids(&[&child_a]), vec![grandchild]);
                assert!(ids(&[]).is_empty());
                assert!(ids(&[&child_b]).is_empty());
            }

            /// Filters combine: a run is listed only when every condition holds.
            #[test]
            fn list_runs_combines_filters() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let (root, _) = running_run(p, None, "tok", clock.now());
                let (child, _) = running_run(p, Some(&root), "tok", clock.now());
                let other = listed_run(p, "other", None, None, clock.now());
                let _pending_root = new_run(p, None, clock.now());

                let filter = RunFilter::new()
                    .workflow_name("wf")
                    .statuses([WorkflowRunStatus::Running])
                    .roots_only();
                assert_eq!(page(p, &filter, None, 10), std::slice::from_ref(&root));
                let filter = RunFilter::new()
                    .workflow_name("wf")
                    .statuses([WorkflowRunStatus::Running])
                    .children_of(root.clone());
                assert_eq!(page(p, &filter, None, 10), std::slice::from_ref(&child));
                let filter = RunFilter::new()
                    .workflow_name("other")
                    .statuses([WorkflowRunStatus::Running]);
                assert!(page(p, &filter, None, 10).is_empty(), "{other} is pending");
            }

            /// Pages read with the cursor list every run once, newest first, the last page
            /// short. Runs added between two pages show no earlier run twice and skip none.
            #[test]
            fn list_runs_pages_with_the_cursor() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let mut earlier: Vec<String> = Vec::new();
                for _ in 0..7 {
                    earlier.push(new_run(p, None, clock.advance(1)));
                }
                let all = newest_first(&earlier.iter().collect::<Vec<_>>());
                let filter = RunFilter::new();
                assert_eq!(page(p, &filter, None, 3), all[..3]);
                assert_eq!(page(p, &filter, Some(&all[2]), 3), all[3..6]);
                assert_eq!(page(p, &filter, Some(&all[5]), 3), all[6..]);
                assert!(page(p, &filter, Some(&all[6]), 3).is_empty());
                assert_eq!(every_page(p, &filter, 3), all);

                // Read page 1, add runs, then read the rest with the cursor.
                let seen = page(p, &filter, None, 3);
                assert_eq!(seen, all[..3]);
                let mut added: Vec<String> = Vec::new();
                for _ in 0..3 {
                    added.push(new_run(p, None, clock.advance(1)));
                }
                let seen = remaining_pages(p, &filter, seen, 3);
                for id in &earlier {
                    assert_eq!(
                        seen.iter().filter(|s| *s == id).count(),
                        1,
                        "run {id} must show exactly once across the pages: {seen:?}"
                    );
                }
                let mut unique = seen.clone();
                unique.sort();
                unique.dedup();
                assert_eq!(unique.len(), seen.len(), "no run shows twice: {seen:?}");
                assert!(
                    seen.iter().all(|id| earlier.contains(id) || added.contains(id)),
                    "only stored runs are listed"
                );
            }

            /// Runs made in a tight loop, most in the same millisecond, keep one fixed
            /// order: their ids, descending, the same on every call and page by page.
            #[test]
            fn list_runs_keeps_a_fixed_order_within_a_millisecond() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let ids: Vec<String> = (0..50).map(|_| new_run(p, None, clock.now())).collect();
                let expected = newest_first(&ids.iter().collect::<Vec<_>>());
                let filter = RunFilter::new();
                assert_eq!(page(p, &filter, None, LIST_RUNS_LIMIT), expected);
                assert_eq!(page(p, &filter, None, LIST_RUNS_LIMIT), expected, "the same again");
                assert_eq!(every_page(p, &filter, 1), expected, "one run per page");
                assert_eq!(every_page(p, &filter, 7), expected, "seven runs per page");
            }

            /// A limit of 0 or above `LIST_RUNS_LIMIT` is refused, not clamped, and so is a
            /// cursor that isn't a run id. A lowercase cursor reads like its uppercase form.
            #[test]
            fn list_runs_refuses_a_bad_limit_or_cursor() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let first = new_run(p, None, clock.now());
                let second = new_run(p, None, clock.now());
                let filter = RunFilter::new();
                assert!(p.list_runs(&filter, None, 0).is_err(), "a limit of 0 is refused");
                assert!(
                    p.list_runs(&filter, None, LIST_RUNS_LIMIT + 1).is_err(),
                    "a limit above LIST_RUNS_LIMIT is refused"
                );
                assert_eq!(page(p, &filter, None, LIST_RUNS_LIMIT).len(), 2);
                assert_eq!(page(p, &filter, None, 1).len(), 1);
                assert!(
                    p.list_runs(&filter, Some("not-a-run-id"), 10).is_err(),
                    "a cursor that isn't a ULID is refused"
                );
                let newest = newest_first(&[&first, &second]);
                assert_eq!(
                    page(p, &filter, Some(&newest[0].to_lowercase()), 10),
                    page(p, &filter, Some(&newest[0]), 10)
                );
                assert_eq!(page(p, &filter, Some(&newest[0]), 10), std::slice::from_ref(&newest[1]));
            }

            /// A list leaves the definition snapshot out and says whether the run has one;
            /// `get_run` still reads it.
            #[test]
            fn list_runs_flags_the_definition_snapshot() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let snapshot = r#"{"name":"wf","title":"A workflow"}"#;
                let with = listed_run(p, "wf", None, Some(snapshot), clock.now());
                let without = listed_run(p, "wf", None, None, clock.now());
                let listed = p.list_runs(&RunFilter::new(), None, 10).expect("list_runs");
                let flag = |id: &str| {
                    listed
                        .iter()
                        .find(|r| r.id == id)
                        .expect("listed run")
                        .has_definition_snapshot
                };
                assert!(flag(&with), "a run with a snapshot says so");
                assert!(!flag(&without), "a run without one says so");
                assert_eq!(run(p, &with).definition_snapshot.as_deref(), Some(snapshot));
                assert_eq!(run(p, &without).definition_snapshot, None);
            }

            /// A usage row with the given input tokens and cost; the other values fixed.
            fn usage(input: i64, cost: Option<f64>) -> StepUsage {
                StepUsage {
                    model: Some("model-a".to_string()),
                    input_tokens: Some(input),
                    output_tokens: Some(2),
                    cache_read_tokens: None,
                    cache_write_tokens: Some(4),
                    cost_usd: cost,
                }
            }

            /// Usage rows are written with the caller's time and a crate-made id, and read
            /// back whole, nulls included, in the order they were recorded; another run's
            /// rows are not read.
            #[test]
            fn step_usage_round_trips() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let run_id = new_run(p, None, clock.now());
                let other = new_run(p, None, clock.now());
                assert!(p.step_usage(&run_id).expect("step_usage").is_empty());

                let first_at = clock.advance(1);
                let full = StepUsage {
                    model: Some("model-a".to_string()),
                    input_tokens: Some(100),
                    output_tokens: Some(20),
                    cache_read_tokens: Some(30),
                    cache_write_tokens: Some(40),
                    cost_usd: Some(0.5),
                };
                p.record_step_usage(&run_id, "step-1", 0, &full, first_at)
                    .expect("record_step_usage");
                let second_at = clock.advance(1);
                let bare = StepUsage {
                    model: None,
                    input_tokens: Some(7),
                    output_tokens: None,
                    cache_read_tokens: None,
                    cache_write_tokens: None,
                    cost_usd: None,
                };
                p.record_step_usage(&run_id, "step-2", 3, &bare, second_at)
                    .expect("record_step_usage");
                p.record_step_usage(&other, "step-x", 0, &full, second_at)
                    .expect("record_step_usage");

                let rows = p.step_usage(&run_id).expect("step_usage");
                assert_eq!(rows.len(), 2, "{rows:?}");
                assert_eq!(rows[0].run_id, run_id);
                assert_eq!(rows[0].step_id, "step-1");
                assert_eq!(rows[0].attempt, 0);
                assert_eq!(rows[0].usage, full);
                assert_time(Some(&rows[0].recorded_at), first_at, "recorded_at");
                assert_eq!(rows[1].step_id, "step-2");
                assert_eq!(rows[1].attempt, 3);
                assert_eq!(rows[1].usage, bare, "null model and cost read back as None");
                assert_time(Some(&rows[1].recorded_at), second_at, "recorded_at");
                for row in &rows {
                    assert!(row.id.parse::<::ulid::Ulid>().is_ok(), "{} is a ULID", row.id);
                }
                assert_ne!(rows[0].id, rows[1].id);
                assert!(p.step_usage("no-such-run").expect("step_usage").is_empty());
            }

            /// A usage row for a run that doesn't exist is refused.
            #[test]
            fn step_usage_for_a_missing_run_is_an_error() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let missing = ::ulid::Ulid::new().to_string();
                let err = p
                    .record_step_usage(&missing, "step", 0, &usage(1, None), clock.now())
                    .expect_err("a missing run is an error");
                assert!(matches!(err, EngineError::Persistence(_)), "{err:?}");
                assert!(p.step_usage(&missing).expect("step_usage").is_empty());
            }

            /// `run_usage` sums a run's rows; a total whose every value is null is `None`,
            /// and a run with no rows has no usage at all.
            #[test]
            fn run_usage_sums_a_runs_rows() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let run_id = new_run(p, None, clock.now());
                assert_eq!(p.run_usage(&run_id, false).expect("run_usage"), None);
                assert_eq!(p.run_usage(&run_id, true).expect("run_usage"), None);
                assert_eq!(p.run_usage("no-such-run", true).expect("run_usage"), None);

                p.record_step_usage(&run_id, "a", 0, &usage(10, None), clock.now())
                    .expect("record_step_usage");
                p.record_step_usage(&run_id, "b", 0, &usage(5, None), clock.now())
                    .expect("record_step_usage");
                assert_eq!(
                    p.run_usage(&run_id, false).expect("run_usage"),
                    Some(UsageTotals {
                        cost_usd: None,
                        input_tokens: Some(15),
                        output_tokens: Some(4),
                        cache_read_tokens: None,
                        cache_write_tokens: Some(8),
                    }),
                    "tokens are summed while every cost is null"
                );

                p.record_step_usage(&run_id, "a", 1, &usage(1, Some(0.5)), clock.now())
                    .expect("record_step_usage");
                p.record_step_usage(&run_id, "c", 0, &usage(1, Some(0.25)), clock.now())
                    .expect("record_step_usage");
                let totals = p
                    .run_usage(&run_id, false)
                    .expect("run_usage")
                    .expect("the run has rows");
                assert_eq!(totals.cost_usd, Some(0.75), "a null cost adds nothing");
                assert_eq!(totals.input_tokens, Some(17));
                assert_eq!(totals.output_tokens, Some(8));
            }

            /// `run_usage_many` gives each run's `run_usage` in one call: a run with no
            /// rows has no entry, and the trees of two runs don't mix.
            #[test]
            fn run_usage_many_matches_run_usage_for_each_run() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let root = new_run(p, None, clock.now());
                let child = new_run(p, Some(&root), clock.now());
                let other = new_run(p, None, clock.now());
                let quiet = new_run(p, None, clock.now());
                p.record_step_usage(&root, "s", 0, &usage(1, Some(0.5)), clock.now())
                    .expect("record_step_usage");
                p.record_step_usage(&child, "s", 0, &usage(10, Some(0.25)), clock.now())
                    .expect("record_step_usage");
                p.record_step_usage(&other, "s", 0, &usage(100, None), clock.now())
                    .expect("record_step_usage");

                let ids = vec![root.clone(), child.clone(), other.clone(), quiet.clone()];
                for include_children in [false, true] {
                    let many = p.run_usage_many(&ids, include_children).expect("run_usage_many");
                    assert!(!many.contains_key(&quiet), "a run with no rows has no entry");
                    for id in &ids {
                        assert_eq!(
                            many.get(id),
                            p.run_usage(id, include_children).expect("run_usage").as_ref(),
                            "run {id}, include_children = {include_children}"
                        );
                    }
                }
                let tree = p.run_usage_many(&ids, true).expect("run_usage_many");
                assert_eq!(tree[&root].input_tokens, Some(11), "the root and its child");
                assert_eq!(tree[&other].input_tokens, Some(100));
                assert!(p.run_usage_many(&[], true).expect("run_usage_many").is_empty());
            }

            /// `get_steps_many` gives each run's rows in position order, an empty list for
            /// a run with none, and never another run's rows.
            #[test]
            fn get_steps_many_matches_get_steps_for_each_run() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let (first, gen_first) = running_run(p, None, "tok-a", clock.now());
                let (second, gen_second) = running_run(p, None, "tok-b", clock.now());
                let (empty, _) = running_run(p, None, "tok-c", clock.now());
                for (run_id, generation, rows) in [(&first, gen_first, 3), (&second, gen_second, 2)] {
                    for position in (0..rows).rev() {
                        let mut step = new_step(run_id, generation, true);
                        step.position = position;
                        p.insert_step(step, clock.now()).expect("insert_step");
                    }
                }

                let ids = vec![first.clone(), second.clone(), empty.clone()];
                let many = p.get_steps_many(&ids).expect("get_steps_many");
                assert_eq!(many.len(), 3);
                let keys = |rows: &[WorkflowRunStep]| -> Vec<(String, i64)> {
                    rows.iter().map(|s| (s.id.clone(), s.position)).collect()
                };
                for id in &ids {
                    assert_eq!(
                        keys(&many[id]),
                        keys(&p.get_steps(id).expect("get_steps")),
                        "run {id}"
                    );
                }
                let positions: Vec<i64> = many[&first].iter().map(|s| s.position).collect();
                assert_eq!(positions, vec![0, 1, 2]);
                assert!(many[&empty].is_empty());
            }

            /// `get_steps_many` with no run ids returns an empty map; an unknown run id
            /// and a run with no steps each get an empty entry; a known run's rows sit only
            /// under its own id.
            #[test]
            fn get_steps_many_handles_no_ids_unknown_ids_and_runs_without_steps() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                assert!(p.get_steps_many(&[]).expect("get_steps_many").is_empty());

                let (known, generation) = running_run(p, None, "tok-a", clock.now());
                let (no_steps, _) = running_run(p, None, "tok-b", clock.now());
                for position in 0..2 {
                    let mut step = new_step(&known, generation, true);
                    step.position = position;
                    p.insert_step(step, clock.now()).expect("insert_step");
                }
                let unknown = "no-such-run".to_string();

                let only_unknown = p
                    .get_steps_many(std::slice::from_ref(&unknown))
                    .expect("get_steps_many");
                assert_eq!(only_unknown.len(), 1);
                assert!(only_unknown[&unknown].is_empty());

                let ids = vec![unknown.clone(), known.clone(), no_steps.clone()];
                let many = p.get_steps_many(&ids).expect("get_steps_many");
                assert_eq!(many.len(), 3);
                assert!(many[&unknown].is_empty(), "an unknown run has no rows");
                assert!(many[&no_steps].is_empty(), "a run with no steps has no rows");
                assert_eq!(many[&known].len(), 2);
                assert!(many[&known].iter().all(|s| s.workflow_run_id == known));
            }

            /// `get_steps_many` over more run ids than one bounded query holds (the SQLite
            /// store reads 500 at a time) gives every id an entry, and the real runs, spread
            /// across the list, the same rows as `get_steps`.
            #[test]
            fn get_steps_many_reads_more_ids_than_one_chunk() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let mut ids: Vec<String> = (0..1_200).map(|i| format!("unknown-{i}")).collect();
                let mut real = Vec::new();
                for (n, slot) in [0usize, 499, 500, 999, 1_001, 1_199].into_iter().enumerate() {
                    let (run_id, generation) =
                        running_run(p, None, &format!("tok-{n}"), clock.now());
                    for position in 0..=(n as i64 % 3) {
                        let mut step = new_step(&run_id, generation, true);
                        step.position = position;
                        p.insert_step(step, clock.now()).expect("insert_step");
                    }
                    ids[slot] = run_id.clone();
                    real.push(run_id);
                }

                let many = p.get_steps_many(&ids).expect("get_steps_many");
                assert_eq!(many.len(), ids.len());
                let keys = |rows: &[WorkflowRunStep]| -> Vec<(String, i64)> {
                    rows.iter().map(|s| (s.id.clone(), s.position)).collect()
                };
                for id in &real {
                    assert!(!many[id].is_empty(), "run {id}");
                    assert_eq!(
                        keys(&many[id]),
                        keys(&p.get_steps(id).expect("get_steps")),
                        "run {id}"
                    );
                }
                for id in ids.iter().filter(|id| id.starts_with("unknown-")) {
                    assert!(many[id].is_empty(), "{id}");
                }
            }

            /// With `include_children`, `run_usage` adds the run's children and their
            /// children, never another root's; without it, only the run's own rows.
            #[test]
            fn run_usage_adds_descendants_on_request() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let root = new_run(p, None, clock.now());
                let child = new_run(p, Some(&root), clock.now());
                let grandchild = new_run(p, Some(&child), clock.now());
                let quiet_child = new_run(p, Some(&root), clock.now());
                let sibling_root = new_run(p, None, clock.now());
                let _sibling_child = new_run(p, Some(&sibling_root), clock.now());

                assert_eq!(p.run_usage(&root, true).expect("run_usage"), None, "no rows in the tree");

                p.record_step_usage(&child, "s", 0, &usage(10, Some(0.5)), clock.now())
                    .expect("record_step_usage");
                assert_eq!(
                    p.run_usage(&root, false).expect("run_usage"),
                    None,
                    "the root has no rows of its own"
                );
                p.record_step_usage(&root, "s", 0, &usage(1, None), clock.now())
                    .expect("record_step_usage");
                p.record_step_usage(&grandchild, "s", 0, &usage(100, Some(0.25)), clock.now())
                    .expect("record_step_usage");
                p.record_step_usage(&sibling_root, "s", 0, &usage(1000, Some(8.0)), clock.now())
                    .expect("record_step_usage");

                let own = p.run_usage(&root, false).expect("run_usage").expect("own rows");
                assert_eq!(own.input_tokens, Some(1));
                assert_eq!(own.cost_usd, None);

                let tree = p.run_usage(&root, true).expect("run_usage").expect("tree rows");
                assert_eq!(tree.input_tokens, Some(111), "root, child and grandchild");
                assert_eq!(tree.output_tokens, Some(6));
                assert_eq!(tree.cost_usd, Some(0.75));

                let middle = p.run_usage(&child, true).expect("run_usage").expect("rows");
                assert_eq!(middle.input_tokens, Some(110), "a child's tree leaves its parent out");
                assert_eq!(p.run_usage(&quiet_child, true).expect("run_usage"), None);
            }

            /// Each listed run carries its own usage totals, its children's not included;
            /// a run with no rows has `None`, not 0.
            #[test]
            fn list_runs_carries_each_runs_own_usage() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let parent = new_run(p, None, clock.now());
                let child = new_run(p, Some(&parent), clock.now());
                let quiet = new_run(p, None, clock.now());
                p.record_step_usage(&parent, "s", 0, &usage(10, Some(0.5)), clock.now())
                    .expect("record_step_usage");
                p.record_step_usage(&parent, "s", 1, &usage(5, None), clock.now())
                    .expect("record_step_usage");
                p.record_step_usage(&child, "s", 0, &usage(100, Some(0.25)), clock.now())
                    .expect("record_step_usage");

                let listed = p.list_runs(&RunFilter::new(), None, 10).expect("list_runs");
                let find = |id: &str| listed.iter().find(|r| r.id == id).expect("listed run");
                let parent_row = find(&parent);
                assert_eq!(parent_row.cost_usd, Some(0.5));
                assert_eq!(parent_row.input_tokens, Some(15), "the child's rows are not added");
                assert_eq!(parent_row.output_tokens, Some(4));
                assert_eq!(parent_row.cache_read_tokens, None);
                assert_eq!(parent_row.cache_write_tokens, Some(8));
                let child_row = find(&child);
                assert_eq!(child_row.cost_usd, Some(0.25));
                assert_eq!(child_row.input_tokens, Some(100));
                let quiet_row = find(&quiet);
                assert_eq!(quiet_row.cost_usd, None);
                assert_eq!(quiet_row.input_tokens, None);
                assert_eq!(quiet_row.output_tokens, None);
                assert_eq!(quiet_row.cache_read_tokens, None);
                assert_eq!(quiet_row.cache_write_tokens, None);

                let statuses = p
                    .list_runs(
                        &RunFilter::new()
                            .statuses([WorkflowRunStatus::Pending, WorkflowRunStatus::Running]),
                        None,
                        10,
                    )
                    .expect("list_runs");
                let parent_row = statuses.iter().find(|r| r.id == parent).expect("listed");
                assert_eq!(
                    parent_row.input_tokens,
                    Some(15),
                    "a filter on several statuses carries the totals too"
                );
            }

            fn pause_by(by: &str, at: Time) -> PauseRequest {
                PauseRequest {
                    by: by.to_string(),
                    reason: Some(format!("{by} needs the machine")),
                    requested_at: at.to_rfc3339(),
                }
            }

            fn paused_wait(run_id: &str, since: Time) -> WaitingOn {
                WaitingOn::Paused {
                    run_id: run_id.to_string(),
                    by: "ana".to_string(),
                    reason: None,
                    step: "next".to_string(),
                    since: since.to_rfc3339(),
                }
            }

            /// A pause request is stored on the run once: a second request keeps the first,
            /// every run of the tree reads the root's, and clearing it returns it once.
            #[test]
            fn a_pause_request_is_stored_once_and_cleared() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let (root, _) = running_run(p, None, "root", clock.now());
                let (child, _) = running_run(p, Some(&root), "child", clock.now());
                let (grandchild, _) = running_run(p, Some(&child), "grandchild", clock.now());
                assert_eq!(p.pause_request(&grandchild).expect("pause_request"), None);

                let first = pause_by("ana", clock.advance(1));
                assert_eq!(p.request_pause(&root, &first).expect("request"), PauseWrite::Requested);
                assert_eq!(run(p, &root).pause.as_ref(), Some(&first));
                assert_eq!(run(p, &root).status, WorkflowRunStatus::Running, "the status is kept");
                assert_eq!(
                    p.request_pause(&root, &pause_by("ben", clock.advance(1))).expect("again"),
                    PauseWrite::AlreadyRequested(first.clone()),
                    "a second request keeps the first"
                );
                for id in [&root, &child, &grandchild] {
                    assert_eq!(
                        p.pause_request(id).expect("pause_request").as_ref(),
                        Some(&first),
                        "every run of the tree reads the root's request"
                    );
                }
                assert_eq!(run(p, &child).pause, None, "the request is on the root only");
                let listed = p.get_runs(std::slice::from_ref(&root)).expect("get_runs");
                assert_eq!(listed[0].pause.as_ref(), Some(&first), "a summary carries it");

                assert_eq!(p.clear_pause_request(&root).expect("clear"), Some(first));
                assert_eq!(p.clear_pause_request(&root).expect("clear twice"), None);
                assert_eq!(p.pause_request(&grandchild).expect("pause_request"), None);
                assert_eq!(run(p, &root).status, WorkflowRunStatus::Running);

                assert!(p.request_pause("missing", &pause_by("ana", clock.now())).is_err());
                assert!(p.clear_pause_request("missing").is_err());
                assert_eq!(p.pause_request("missing").expect("a missing run"), None);
            }

            /// An ended or cancelling run takes no request, and a terminal status write
            /// clears one.
            #[test]
            fn a_pause_request_is_refused_on_an_ended_run_and_cleared_by_its_end() {
                use WorkflowRunStatus::*;
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let done = ended_run(p, Completed, clock.now());
                assert_eq!(
                    p.request_pause(&done, &pause_by("ana", clock.now())).expect("request"),
                    PauseWrite::Kept { status: Completed }
                );
                assert_eq!(run(p, &done).pause, None);

                let (cancelling, _) = running_run(p, None, "tok", clock.now());
                assert_eq!(
                    p.update_run_status(&cancelling, Cancelling, None, None, clock.now())
                        .expect("cancelling"),
                    RunStatusWrite::Applied
                );
                assert_eq!(
                    p.request_pause(&cancelling, &pause_by("ana", clock.now()))
                        .expect("request"),
                    PauseWrite::Kept { status: Cancelling }
                );

                let (ending, _) = running_run(p, None, "tok", clock.now());
                let pending = new_run(p, None, clock.now());
                assert_eq!(
                    p.request_pause(&pending, &pause_by("ana", clock.now())).expect("pending"),
                    PauseWrite::Requested,
                    "a run not started yet takes a request"
                );
                assert_eq!(
                    p.request_pause(&ending, &pause_by("ana", clock.now())).expect("request"),
                    PauseWrite::Requested
                );
                assert_eq!(
                    p.update_run_status(&ending, Cancelled, None, None, clock.advance(1))
                        .expect("end"),
                    RunStatusWrite::Applied
                );
                assert_eq!(run(p, &ending).pause, None, "a terminal write clears the request");
            }

            /// A `needs_resume` run takes no new pause request: both stores refuse it, with
            /// the status, whether or not it already has a request.
            #[test]
            fn a_needs_resume_run_with_a_request_refuses_another_alike() {
                use WorkflowRunStatus::NeedsResume;
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let (root, _) = running_run(p, None, "tok", clock.now());
                assert_eq!(
                    p.request_pause(&root, &pause_by("ana", clock.now())).expect("request"),
                    PauseWrite::Requested
                );
                assert_eq!(
                    p.update_run_status(&root, NeedsResume, None, None, clock.advance(1))
                        .expect("needs resume"),
                    RunStatusWrite::Applied
                );
                assert_eq!(
                    p.request_pause(&root, &pause_by("ben", clock.advance(1))).expect("again"),
                    PauseWrite::Kept { status: NeedsResume }
                );
            }

            /// A `Paused` wait opens no wait row, and it shows on every ancestor ahead of an
            /// older wait for a person.
            #[test]
            fn a_paused_wait_shows_on_ancestors_first() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let (root, _) = running_run(p, None, "root", clock.now());
                let (gated, gated_gen) = running_run(p, Some(&root), "gated", clock.now());
                let (paused, paused_gen) = running_run(p, Some(&root), "paused", clock.now());

                let person = person_wait(&gated, clock.advance(1));
                assert!(p.set_run_waiting(&gated, "gated", gated_gen, &person).unwrap());
                assert_eq!(run(p, &root).waiting_on.as_ref(), Some(&person));

                let pause = paused_wait(&paused, clock.advance(5));
                assert!(p.set_run_waiting(&paused, "paused", paused_gen, &pause).unwrap());
                let got = run(p, &paused);
                assert_eq!(got.status, WorkflowRunStatus::Waiting);
                assert_eq!(got.waiting_on.as_ref(), Some(&pause));
                assert!(waits_of(p, &paused).is_empty(), "a pause opens no wait row");
                let up = run(p, &root);
                assert_eq!(up.status, WorkflowRunStatus::Waiting);
                assert_eq!(
                    up.waiting_on.as_ref(),
                    Some(&pause),
                    "a pause shows ahead of an older wait for a person"
                );
                assert_eq!(run(p, &gated).waiting_on.as_ref(), Some(&person));

                assert!(p.clear_run_waiting(&paused, "paused", paused_gen).unwrap());
                assert_eq!(
                    run(p, &root).waiting_on.as_ref(),
                    Some(&person),
                    "once the pause ends the gate shows again"
                );
            }

            fn pool_wait_of(run_id: &str, since: Time) -> WaitingOn {
                WaitingOn::Resource {
                    run_id: run_id.to_string(),
                    pool: ::runkon_flow::types::PoolKey::new("agents"),
                    step: "step".to_string(),
                    since: since.to_rfc3339(),
                }
            }

            fn waits_of(p: &dyn WorkflowPersistence, run_id: &str) -> Vec<RunWaitRow> {
                p.run_waits(&[run_id.to_string()]).expect("run_waits")
            }

            /// A wait opened, read back, and closed once: a second close and an unknown id
            /// change nothing. Both built-in stores record waits.
            #[test]
            fn run_waits_round_trip() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                assert!(p.records_waits());
                let id = new_run(p, None, clock.now());
                let other = new_run(p, None, clock.now());
                let opened = clock.advance(5);
                let wait_id = p
                    .open_run_wait(NewRunWait {
                        run_id: id.clone(),
                        step_id: Some("step-1".to_string()),
                        kind: RunWaitKind::External,
                        detail: "checks".to_string(),
                        started_at: opened,
                    })
                    .expect("open_run_wait")
                    .expect("a store that records waits returns the row's id");
                assert!(::ulid::Ulid::from_string(&wait_id).is_ok(), "{wait_id}");

                let rows = waits_of(p, &id);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].id, wait_id);
                assert_eq!(rows[0].run_id, id);
                assert_eq!(rows[0].step_id.as_deref(), Some("step-1"));
                assert_eq!(rows[0].kind, RunWaitKind::External);
                assert_eq!(rows[0].detail, "checks");
                assert_time(Some(rows[0].started_at.as_str()), opened, "started_at");
                assert!(rows[0].ended_at.is_none());
                assert!(waits_of(p, &other).is_empty());
                assert!(p.run_waits(&[]).expect("run_waits").is_empty());

                let closed = clock.advance(7);
                assert!(p.close_run_wait(&wait_id, closed).expect("close_run_wait"));
                assert!(!p.close_run_wait(&wait_id, clock.advance(1)).expect("close twice"));
                assert!(!p.close_run_wait("no-such-wait", clock.now()).expect("unknown id"));
                let rows = waits_of(p, &id);
                assert_time(rows[0].ended_at.as_deref(), closed, "ended_at, from the first close");

                assert!(matches!(
                    p.open_run_wait(NewRunWait {
                        run_id: "missing".to_string(),
                        step_id: None,
                        kind: RunWaitKind::Pool,
                        detail: "agents".to_string(),
                        started_at: clock.now(),
                    }),
                    Err(EngineError::Persistence(_))
                ));
            }

            /// `run_waits` reads the rows of several runs at once, by `started_at`.
            #[test]
            fn run_waits_reads_several_runs_in_order() {
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let a = new_run(p, None, clock.now());
                let b = new_run(p, None, clock.now());
                let c = new_run(p, None, clock.now());
                let open = |run_id: &str, at: Time| {
                    p.open_run_wait(NewRunWait {
                        run_id: run_id.to_string(),
                        step_id: None,
                        kind: RunWaitKind::Pool,
                        detail: "agents".to_string(),
                        started_at: at,
                    })
                    .expect("open_run_wait")
                    .expect("an id")
                };
                let late = open(&a, clock.advance(30));
                let early = open(&b, clock.advance(-20));
                let _elsewhere = open(&c, clock.now());
                let rows = p
                    .run_waits(&[a.clone(), b.clone()])
                    .expect("run_waits");
                assert_eq!(
                    rows.iter().map(|r| r.id.clone()).collect::<Vec<_>>(),
                    vec![early, late]
                );
            }

            /// `set_run_waiting` on the run's own pool wait opens one `pool` row from the
            /// wait's `since`; setting it again opens no second one; an ancestor showing
            /// the wait gets none; an applied status write closes it at its `now`.
            #[test]
            fn a_pool_wait_is_recorded_by_the_wait_and_status_writes() {
                use WorkflowRunStatus::*;
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();
                let (parent, _) = running_run(p, None, "parent", clock.now());
                let (child, gen) = running_run(p, Some(&parent), "child", clock.now());

                let since = clock.advance(10);
                let wait = pool_wait_of(&child, since);
                assert!(p.set_run_waiting(&child, "child", gen, &wait).unwrap());
                clock.advance(3);
                assert!(p.set_run_waiting(&child, "child", gen, &wait).unwrap());
                let rows = waits_of(p, &child);
                assert_eq!(rows.len(), 1, "setting the same wait again opens no second row");
                assert_eq!(rows[0].kind, RunWaitKind::Pool);
                assert_eq!(rows[0].detail, "agents");
                assert!(rows[0].step_id.is_none());
                assert_time(Some(rows[0].started_at.as_str()), since, "started_at, the wait's since");
                assert!(rows[0].ended_at.is_none());
                assert_eq!(run(p, &parent).status, Waiting, "the parent shows the wait");
                assert!(waits_of(p, &parent).is_empty(), "the parent gets no row");

                // A person wait opens no row.
                let (gated, gated_gen) = running_run(p, None, "gated", clock.now());
                assert!(p
                    .set_run_waiting(&gated, "gated", gated_gen, &person_wait(&gated, clock.now()))
                    .unwrap());
                assert!(waits_of(p, &gated).is_empty());

                // The resume's `running` write closes it.
                let resumed = clock.advance(20);
                assert_eq!(
                    p.update_run_status_fenced(&child, "child", gen, Running, None, None, resumed)
                        .unwrap(),
                    RunStatusWrite::Applied
                );
                let rows = waits_of(p, &child);
                assert_time(rows[0].ended_at.as_deref(), resumed, "ended_at, the resume's now");

                // A cancel of a waiting run closes its open row too.
                let since = clock.advance(5);
                assert!(p
                    .set_run_waiting(&child, "child", gen, &pool_wait_of(&child, since))
                    .unwrap());
                assert_eq!(waits_of(p, &child).len(), 2, "a new wait opens a new row");
                let cancelled = clock.advance(5);
                assert_eq!(
                    p.update_run_status(&child, Cancelled, None, None, cancelled).unwrap(),
                    RunStatusWrite::Applied
                );
                let rows = waits_of(p, &child);
                assert!(rows.iter().all(|r| r.ended_at.is_some()), "{rows:?}");
                assert_time(rows[1].ended_at.as_deref(), cancelled, "ended_at, the cancel's now");
            }

            /// `reopen_ended_run_at` writes the closed `stopped` gap from the old `ended_at`
            /// to its `now`, with the old status, and only when it reopens the run.
            #[test]
            fn reopen_ended_run_at_records_the_gap() {
                use WorkflowRunStatus::*;
                let store = $make_store;
                let p: &dyn WorkflowPersistence = &store;
                let clock = FakeClock::new();

                for ended in [Failed, Stopped] {
                    let (id, gen) = running_run(p, None, "tok", clock.now());
                    let at = clock.advance(5);
                    assert_eq!(
                        p.update_run_status_fenced(&id, "tok", gen, ended.clone(), None, None, at)
                            .unwrap(),
                        RunStatusWrite::Applied
                    );
                    assert!(is_lease_lost(&p.reopen_ended_run_at(&id, "other", gen, clock.now())));
                    assert!(waits_of(p, &id).is_empty(), "{ended}: a refused reopen writes none");
                    let resumed = clock.advance(60);
                    assert!(p.reopen_ended_run_at(&id, "tok", gen, resumed).unwrap(), "{ended}");
                    assert_eq!(run(p, &id).status, Running);
                    let rows = waits_of(p, &id);
                    assert_eq!(rows.len(), 1, "{ended}");
                    assert_eq!(rows[0].kind, RunWaitKind::Stopped);
                    assert_eq!(rows[0].detail, ended.to_string());
                    assert_time(Some(rows[0].started_at.as_str()), at, "started_at, the old ended_at");
                    assert_time(rows[0].ended_at.as_deref(), resumed, "ended_at, the reopen's now");
                }

                for terminal in [Completed, Cancelled] {
                    let (id, gen) = running_run(p, None, "tok", clock.now());
                    let at = clock.advance(5);
                    assert_eq!(
                        p.update_run_status_fenced(&id, "tok", gen, terminal.clone(), None, None, at)
                            .unwrap(),
                        RunStatusWrite::Applied
                    );
                    assert!(!p.reopen_ended_run_at(&id, "tok", gen, clock.advance(5)).unwrap());
                    assert!(waits_of(p, &id).is_empty(), "{terminal}: not reopened, no gap");
                }

                let (id, gen) = running_run(p, None, "tok", clock.now());
                assert!(!p.reopen_ended_run_at(&id, "tok", gen, clock.now()).unwrap());
                assert!(waits_of(p, &id).is_empty(), "a running run has no gap");
            }

            $(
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
            )?

            $(
                /// Dismissed runs are left out by default and listed on request, flagged.
                #[test]
                fn list_runs_leaves_dismissed_runs_out_by_default() {
                    let store = $make_store;
                    let clock = FakeClock::new();
                    let (dismissed, kept) = {
                        let p: &dyn WorkflowPersistence = &store;
                        (new_run(p, None, clock.now()), new_run(p, None, clock.now()))
                    };
                    ($dismiss)(&store, dismissed.as_str());
                    let p: &dyn WorkflowPersistence = &store;
                    assert!(run(p, &dismissed).dismissed, "the dismiss helper sets the flag");
                    assert_eq!(page(p, &RunFilter::new(), None, 10), std::slice::from_ref(&kept));
                    let listed = p
                        .list_runs(&RunFilter::new().include_dismissed(true), None, 10)
                        .expect("list_runs");
                    assert_eq!(
                        listed.iter().map(|r| r.id.clone()).collect::<Vec<_>>(),
                        newest_first(&[&dismissed, &kept])
                    );
                    assert!(listed.iter().any(|r| r.id == dismissed && r.dismissed));
                    assert_eq!(
                        page(
                            p,
                            &RunFilter::new().include_dismissed(true).roots_only(),
                            None,
                            10
                        ),
                        newest_first(&[&dismissed, &kept]),
                        "include_dismissed combines with other filters"
                    );
                }
            )?
        }
    };
}
