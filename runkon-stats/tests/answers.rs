//! Every answer, on both built-in stores: no history, too few samples, waits of each kind,
//! waits inside and across steps, a resumed run, a retried step, parallel steps, child
//! runs, and the runs that aren't samples.

mod common;

/// The same cases for each store. `$fx` makes a fresh [`common::Fx`].
macro_rules! stats_cases {
    ($name:ident, $fx:expr) => {
        mod $name {
            use std::collections::HashMap;
            use std::sync::Arc;

            use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
            use runkon_flow::types::RunWaitKind;
            use runkon_pool::PoolKey;
            use runkon_stats::*;

            use crate::common::*;

            fn fx() -> Fx {
                $fx
            }

            fn opts() -> StatsOptions {
                StatsOptions::default()
            }

            fn usual(u: UsualTime) -> Figure {
                match u {
                    UsualTime::Usual(figure) => figure,
                    other => panic!("expected a figure, got {other:?}"),
                }
            }

            // ---- usual times -------------------------------------------------------

            #[test]
            fn no_history_is_not_enough_history() {
                let fx = fx();
                let src = fx.src();
                assert_eq!(
                    usual_run_time(&src, WORKFLOW, None, &opts(), fx.now()).unwrap(),
                    UsualTime::NotEnoughHistory { samples: 0 }
                );
                assert_eq!(
                    usual_step_time(&src, WORKFLOW, None, "work", &opts(), fx.now()).unwrap(),
                    UsualTime::NotEnoughHistory { samples: 0 }
                );
                assert!(usual_step_times(&src, WORKFLOW, None, &opts(), fx.now())
                    .unwrap()
                    .is_empty());
            }

            #[test]
            fn too_few_samples_give_no_figure_and_five_give_a_low_one() {
                let fx = fx();
                fx.simple_runs(4, 0, &[10]);
                let src = fx.src();
                assert_eq!(
                    usual_run_time(&src, WORKFLOW, None, &opts(), fx.now()).unwrap(),
                    UsualTime::NotEnoughHistory { samples: 4 }
                );
                fx.simple_runs(1, 100, &[10]);
                let f = usual(usual_run_time(&src, WORKFLOW, None, &opts(), fx.now()).unwrap());
                assert_eq!(f.samples, 5);
                assert_eq!(f.trust, Trust::Low, "5 samples, waits recorded");
                assert_eq!(f.median_ms, min(10));
            }

            #[test]
            fn the_usual_run_time_is_the_median_of_working_time() {
                let fx = fx();
                fx.simple_runs(5, 0, &[10, 20, 30, 40, 50]);
                let src = fx.src();
                let f = usual(usual_run_time(&src, WORKFLOW, None, &opts(), fx.now()).unwrap());
                assert_eq!(
                    (f.p25_ms, f.median_ms, f.p75_ms, f.p95_ms),
                    (min(20), min(30), min(40), min(50))
                );
                let f = usual(
                    usual_step_time(&src, WORKFLOW, None, "work", &opts(), fx.now()).unwrap(),
                );
                assert_eq!(f.median_ms, min(30));
            }

            #[test]
            fn failed_cancelled_stopped_and_dry_runs_are_not_samples() {
                let fx = fx();
                fx.simple_runs(5, 0, &[10]);
                for (i, status) in [
                    WorkflowRunStatus::Failed,
                    WorkflowRunStatus::Cancelled,
                    WorkflowRunStatus::Stopped,
                ]
                .into_iter()
                .enumerate()
                {
                    let s = 200 + 200 * i as i64;
                    fx.write(
                        run(s, s + 100)
                            .status(status)
                            .step(agent("work", s, s + 100)),
                    );
                }
                fx.write(run(900, 1000).dry_run().step(agent("work", 900, 1000)));
                fx.write(
                    run(1100, 1200)
                        .workflow("other")
                        .step(agent("work", 1100, 1200)),
                );
                fx.write(run(1300, 1400).running().step(agent("work", 1300, 1400)));
                let src = fx.src();
                let f = usual(usual_run_time(&src, WORKFLOW, None, &opts(), fx.now()).unwrap());
                assert_eq!((f.samples, f.median_ms, f.p95_ms), (5, min(10), min(10)));
            }

            #[test]
            fn only_runs_in_the_scope_and_the_window_count() {
                let fx = fx();
                for i in 0..5 {
                    let s = i * 100;
                    fx.write(
                        run(s, s + 10)
                            .input("project", "a")
                            .step(agent("work", s, s + 10)),
                    );
                    let s = s + 50;
                    fx.write(
                        run(s, s + 40)
                            .input("project", "b")
                            .step(agent("work", s, s + 40)),
                    );
                }
                // Started before the window (30 days before `now`): left out.
                let old = -40 * 24 * 60;
                for _ in 0..5 {
                    fx.write(run(old, old + 99).input("project", "a").step(agent(
                        "work",
                        old,
                        old + 99,
                    )));
                }
                let src = fx.src();
                let a = Scope::new("project", "a");
                let f = usual(usual_run_time(&src, WORKFLOW, Some(&a), &opts(), fx.now()).unwrap());
                assert_eq!((f.samples, f.median_ms), (5, min(10)));
                let b = Scope::new("project", "b");
                let f = usual(usual_run_time(&src, WORKFLOW, Some(&b), &opts(), fx.now()).unwrap());
                assert_eq!((f.samples, f.median_ms), (5, min(40)));
                let f = usual(usual_run_time(&src, WORKFLOW, None, &opts(), fx.now()).unwrap());
                assert_eq!(f.samples, 10);
            }

            /// Run 0..75: agent 0..10, a person gate 10..40, an automatic gate 40..50,
            /// agent 50..60, a script 60..75 that waits on an outside source 60..70.
            fn gated_run(fx: &Fx, s: i64) -> String {
                fx.write(
                    run(s, s + 75)
                        .step(agent("code", s, s + 10))
                        .step(gate("approve", "human_approval", s + 10, s + 40))
                        .step(gate("checks", "pr_checks", s + 40, s + 50))
                        .step(agent("fix", s + 50, s + 60))
                        .step(script("publish", s + 60, s + 75))
                        .wait(wait(RunWaitKind::External, s + 60, s + 70).in_step(4)),
                )
            }

            #[test]
            fn gates_and_outside_waits_are_not_working_time() {
                let fx = fx();
                for i in 0..5 {
                    gated_run(&fx, i * 100);
                }
                let src = fx.src();
                let f = usual(usual_run_time(&src, WORKFLOW, None, &opts(), fx.now()).unwrap());
                assert_eq!(f.median_ms, min(25), "10 + 10 + 5");
                let steps = usual_step_times(&src, WORKFLOW, None, &opts(), fx.now()).unwrap();
                let by_name: HashMap<_, _> = steps
                    .iter()
                    .map(|s| (s.step_name.as_str(), s.usual.figure().map(|f| f.median_ms)))
                    .collect();
                assert_eq!(by_name["code"], Some(min(10)));
                assert_eq!(by_name["approve"], Some(0), "a gate only waits");
                assert_eq!(by_name["checks"], Some(0));
                assert_eq!(by_name["publish"], Some(min(5)), "its outside wait cut out");
                assert_eq!(
                    steps
                        .iter()
                        .map(|s| s.step_name.as_str())
                        .collect::<Vec<_>>(),
                    ["code", "approve", "checks", "fix", "publish"]
                );
            }

            #[test]
            fn waits_inside_a_step_and_between_steps() {
                let fx = fx();
                for i in 0..5 {
                    let s = i * 100;
                    // Step a 0..30 waits on a pool 10..20; the run waits on a pool 30..40
                    // before step b 40..50.
                    fx.write(
                        run(s, s + 50)
                            .step(agent("a", s, s + 30))
                            .step(agent("b", s + 40, s + 50))
                            .wait(wait(RunWaitKind::Pool, s + 10, s + 20).in_step(0))
                            .wait(wait(RunWaitKind::Pool, s + 30, s + 40)),
                    );
                }
                let src = fx.src();
                let f = usual(usual_run_time(&src, WORKFLOW, None, &opts(), fx.now()).unwrap());
                assert_eq!(f.median_ms, min(30));
                let f =
                    usual(usual_step_time(&src, WORKFLOW, None, "a", &opts(), fx.now()).unwrap());
                assert_eq!(f.median_ms, min(20));
            }

            #[test]
            fn a_wait_in_one_branch_while_another_works_is_not_a_wait() {
                let fx = fx();
                for i in 0..5 {
                    let s = i * 100;
                    fx.write(
                        run(s, s + 60)
                            .step(agent("a", s, s + 40))
                            .step(gate("approve", "human_review", s, s + 60))
                            .wait(wait(RunWaitKind::Pool, s, s + 20)),
                    );
                }
                let src = fx.src();
                let f = usual(usual_run_time(&src, WORKFLOW, None, &opts(), fx.now()).unwrap());
                assert_eq!(f.median_ms, min(40), "only the gate's 40..60 is a wait");
            }

            #[test]
            fn a_resumed_run_counts_without_its_gap() {
                let fx = fx();
                for i in 0..5 {
                    let s = i * 200;
                    fx.write(
                        run(s, s + 80)
                            .step(agent("a", s, s + 10).status(WorkflowStepStatus::Failed))
                            .step(agent("a", s + 70, s + 80).attempt(1))
                            .gap(s + 10, s + 70),
                    );
                }
                let src = fx.src();
                let f = usual(usual_run_time(&src, WORKFLOW, None, &opts(), fx.now()).unwrap());
                assert_eq!(f.median_ms, min(20), "the stopped 10..70 is left out");
                let f =
                    usual(usual_step_time(&src, WORKFLOW, None, "a", &opts(), fx.now()).unwrap());
                assert_eq!(f.median_ms, min(20));
            }

            #[test]
            fn a_retried_step_counts_its_attempts_once() {
                let fx = fx();
                for i in 0..5 {
                    let s = i * 100;
                    fx.write(
                        run(s, s + 25)
                            .step(agent("a", s, s + 10).status(WorkflowStepStatus::Failed))
                            .step(agent("a", s + 5, s + 25).attempt(1)),
                    );
                }
                let src = fx.src();
                let f =
                    usual(usual_step_time(&src, WORKFLOW, None, "a", &opts(), fx.now()).unwrap());
                assert_eq!(f.median_ms, min(25), "0..10 and 5..25 overlap");
            }

            #[test]
            fn iterations_are_summed_and_skipped_rows_left_out() {
                let fx = fx();
                for i in 0..5 {
                    let s = i * 100;
                    fx.write(
                        run(s, s + 40)
                            .step(agent("a", s, s + 10))
                            .step(agent("a", s + 20, s + 35).iteration(1))
                            .step(
                                agent("skipped", s + 35, s + 40)
                                    .status(WorkflowStepStatus::Skipped),
                            ),
                    );
                }
                let src = fx.src();
                let f =
                    usual(usual_step_time(&src, WORKFLOW, None, "a", &opts(), fx.now()).unwrap());
                assert_eq!(f.median_ms, min(25));
                assert_eq!(
                    usual_step_time(&src, WORKFLOW, None, "skipped", &opts(), fx.now()).unwrap(),
                    UsualTime::NotEnoughHistory { samples: 0 }
                );
            }

            #[test]
            fn parallel_steps_count_their_overlap_once() {
                let fx = fx();
                for i in 0..5 {
                    let s = i * 100;
                    fx.write(run(s, s + 40).step(agent("a", s, s + 30)).step(agent(
                        "b",
                        s + 10,
                        s + 40,
                    )));
                }
                let src = fx.src();
                let f = usual(usual_run_time(&src, WORKFLOW, None, &opts(), fx.now()).unwrap());
                assert_eq!(f.median_ms, min(40));
                let f =
                    usual(usual_step_time(&src, WORKFLOW, None, "b", &opts(), fx.now()).unwrap());
                assert_eq!(f.median_ms, min(30));
            }

            /// Parent 0..60: agent 0..10, a `workflow` step 10..50 running a child run
            /// (agent 10..20, person gate 20..40, agent 40..50), agent 50..60.
            fn parent_with_child(fx: &Fx, s: i64) -> (String, String) {
                let child_spec = run(s + 10, s + 50)
                    .workflow("sub")
                    .step(agent("c1", s + 10, s + 20))
                    .step(gate("ok", "human_approval", s + 20, s + 40))
                    .step(agent("c2", s + 40, s + 50));
                let parent_spec = run(s, s + 60);
                let parent = fx.create(&parent_spec);
                let child = fx.create(&child_spec.clone().parent(&parent));
                fx.fill(
                    &parent,
                    parent_spec
                        .step(agent("p1", s, s + 10))
                        .step(step("sub", "workflow", s + 10, s + 50).child(&child))
                        .step(agent("p2", s + 50, s + 60)),
                );
                fx.fill(&child, child_spec.parent(&parent));
                (parent, child)
            }

            #[test]
            fn child_runs_count_toward_their_parent() {
                let fx = fx();
                for i in 0..5 {
                    parent_with_child(&fx, i * 100);
                }
                let src = fx.src();
                let f = usual(usual_run_time(&src, WORKFLOW, None, &opts(), fx.now()).unwrap());
                assert_eq!(f.median_ms, min(40), "the child's gate 20..40 is a wait");
                let f =
                    usual(usual_step_time(&src, WORKFLOW, None, "sub", &opts(), fx.now()).unwrap());
                assert_eq!(f.median_ms, min(20));
                let f = usual(usual_run_time(&src, "sub", None, &opts(), fx.now()).unwrap());
                assert_eq!(f.median_ms, min(20), "the child workflow on its own");
            }

            // ---- time left ---------------------------------------------------------

            /// A completed run: a 0..10, b 10..30, c 30..40.
            fn three_steps(fx: &Fx, s: i64) -> String {
                fx.write(
                    run(s, s + 40)
                        .step(agent("a", s, s + 10))
                        .step(agent("b", s + 10, s + 30))
                        .step(agent("c", s + 30, s + 40)),
                )
            }

            #[test]
            fn time_left_is_the_usual_rest_minus_the_time_spent() {
                let fx = fx();
                for i in 0..5 {
                    three_steps(&fx, i * 100);
                }
                let s = 1000;
                let current = fx.write(
                    run(s, 0)
                        .running()
                        .step(agent("a", s, s + 10))
                        .step(agent("b", s + 10, 0).running()),
                );
                let now = fx.at(s + 15);
                let src = fx.src();
                let left = time_left(&src, &current, None, "b", None, &opts(), now).unwrap();
                assert_eq!(left.spent_ms, min(5));
                assert_eq!(left.source, TimeLeftSource::History);
                assert_eq!(left.left_ms, Some(min(25)), "30 from b's start, 5 spent");

                let late = fx.at(s + 60);
                let left = time_left(&src, &current, None, "b", None, &opts(), late).unwrap();
                assert_eq!(left.left_ms, Some(0), "floored at 0");
            }

            #[test]
            fn time_left_without_history_uses_the_host_estimate() {
                let fx = fx();
                three_steps(&fx, 0);
                let current = fx.write(run(100, 0).running().step(agent("a", 100, 0).running()));
                let src = fx.src();
                let now = fx.at(105);
                let left = time_left(&src, &current, None, "a", None, &opts(), now).unwrap();
                assert_eq!(left.history, UsualTime::NotEnoughHistory { samples: 1 });
                assert_eq!((left.left_ms, left.source), (None, TimeLeftSource::Unknown));
                let estimate = Some(chrono::Duration::minutes(12));
                let left = time_left(&src, &current, None, "a", estimate, &opts(), now).unwrap();
                assert_eq!(left.left_ms, Some(min(12)));
                assert_eq!(left.source, TimeLeftSource::HostEstimate);
                assert!(matches!(
                    time_left(
                        &src,
                        "01JUNKNOWNRUN0000000000000",
                        None,
                        "a",
                        None,
                        &opts(),
                        now
                    ),
                    Err(StatsError::RunNotFound(_))
                ));
            }

            #[test]
            fn time_left_leaves_waits_out_of_history() {
                let fx = fx();
                for i in 0..5 {
                    let s = i * 100;
                    fx.write(
                        run(s, s + 60)
                            .step(agent("a", s, s + 10))
                            .step(gate("approve", "human_approval", s + 10, s + 30))
                            .step(agent("b", s + 30, s + 60))
                            .wait(wait(RunWaitKind::Pool, s + 30, s + 40).in_step(2)),
                    );
                }
                let current = fx.write(run(1000, 0).running().step(agent("a", 1000, 0).running()));
                let src = fx.src();
                let left =
                    time_left(&src, &current, None, "a", None, &opts(), fx.at(1000)).unwrap();
                assert_eq!(
                    left.left_ms,
                    Some(min(30)),
                    "10 + 20, gate and pool left out"
                );
            }

            // ---- slow --------------------------------------------------------------

            #[test]
            fn a_step_past_its_limit_and_steps_without_progress_are_slow() {
                let fx = fx();
                for i in 0..5 {
                    three_steps(&fx, i * 100);
                }
                // b's p95 is 20 min: its limit is max(20 × 1.5, 5) = 30 min.
                let s = 1000;
                let current = fx.write(
                    run(s, 0)
                        .running()
                        .step(agent("a", s, s + 10))
                        .step(agent("b", s + 10, 0).running())
                        .step(script("s", s + 20, 0).running().last_output(s + 30))
                        .step(script("quiet", s + 40, 0).running())
                        .step(gate("approve", "human_approval", s + 10, 0).running()),
                );
                let rows =
                    runkon_flow::traits::persistence::StepStore::get_steps(&*fx.p(), &current)
                        .unwrap();
                let id_of = |name: &str| {
                    rows.iter()
                        .find(|r| r.step_name == name)
                        .unwrap()
                        .id
                        .clone()
                };
                let now = fx.at(s + 45);
                let src = fx.src();

                let slow = slow_steps(&src, &current, None, &HashMap::new(), &opts(), now).unwrap();
                assert_eq!(
                    slow,
                    vec![
                        SlowStep {
                            step_name: "b".into(),
                            step_id: id_of("b"),
                            reason: SlowReason::PastLimit {
                                worked_ms: min(35),
                                limit_ms: min(30),
                                from_history: true,
                            },
                        },
                        SlowStep {
                            step_name: "s".into(),
                            step_id: id_of("s"),
                            reason: SlowReason::NoProgress {
                                since: fx.at(s + 30)
                            },
                        },
                    ],
                    "s printed 15 min ago; the quiet script started 5 min ago; the gate waits"
                );

                let activity = HashMap::from([(id_of("b"), fx.at(s + 20))]);
                let slow = slow_steps(&src, &current, None, &activity, &opts(), now).unwrap();
                assert!(slow.contains(&SlowStep {
                    step_name: "b".into(),
                    step_id: id_of("b"),
                    reason: SlowReason::NoProgress {
                        since: fx.at(s + 20)
                    },
                }));
            }

            #[test]
            fn without_history_the_default_limits_apply() {
                let fx = fx();
                let current = fx.write(run(0, 0).running().step(agent("a", 0, 0).running()));
                let src = fx.src();
                let slow =
                    slow_steps(&src, &current, None, &HashMap::new(), &opts(), fx.at(29)).unwrap();
                assert!(slow.is_empty(), "under 30 min");
                let slow =
                    slow_steps(&src, &current, None, &HashMap::new(), &opts(), fx.at(31)).unwrap();
                assert_eq!(
                    slow[0].reason,
                    SlowReason::PastLimit {
                        worked_ms: min(31),
                        limit_ms: min(30),
                        from_history: false
                    }
                );
                let pace = run_pace(&src, &current, None, &opts(), fx.at(31)).unwrap();
                assert_eq!(
                    pace,
                    RunPace {
                        worked_ms: min(31),
                        limit_ms: min(120),
                        from_history: false,
                        past_limit: false
                    }
                );
            }

            #[test]
            fn a_waiting_step_is_never_slow_for_lack_of_progress() {
                let fx = fx();
                let current = fx.write(
                    run(0, 0)
                        .running()
                        .step(script("s", 0, 0).running())
                        .wait(wait(RunWaitKind::External, 1, 0).in_step(0).open()),
                );
                let src = fx.src();
                let slow =
                    slow_steps(&src, &current, None, &HashMap::new(), &opts(), fx.at(20)).unwrap();
                assert!(slow.is_empty(), "{slow:?}");
            }

            #[test]
            fn the_run_pace_compares_working_time_with_history() {
                let fx = fx();
                for i in 0..5 {
                    three_steps(&fx, i * 100);
                }
                let current = fx.write(run(1000, 0).running().step(agent("a", 1000, 0).running()));
                let src = fx.src();
                // Limit max(40 × 1.5, 5) = 60 min.
                let pace = run_pace(&src, &current, None, &opts(), fx.at(1061)).unwrap();
                assert_eq!(
                    pace,
                    RunPace {
                        worked_ms: min(61),
                        limit_ms: min(60),
                        from_history: true,
                        past_limit: true
                    }
                );
            }

            // ---- rank --------------------------------------------------------------

            #[test]
            fn rank_by_working_time_and_by_cost() {
                let fx = fx();
                let mut s = 0;
                for (m, cost) in [(10, 1.0), (20, 2.0), (30, 3.0), (40, 4.0), (50, 5.0)] {
                    fx.write(run(s, s + m).step(agent("work", s, s + m).cost(cost)));
                    s += 100;
                }
                fx.write(
                    run(600, 699)
                        .dry_run()
                        .step(agent("work", 600, 699).cost(9.0)),
                );
                let me = fx.write(run(1000, 1035).step(agent("work", 1000, 1035).cost(2.5)));
                let src = fx.src();
                let rank = rank_run(&src, &me, None, &opts(), fx.now()).unwrap();
                assert_eq!(rank.compared, 5, "the dry run and the run itself left out");
                assert_eq!(rank.worked_ms, min(35));
                assert_eq!(rank.time_percent, Some(60), "3 of 5 below");
                assert_eq!(rank.cost_usd, Some(2.5));
                assert_eq!(rank.cost_percent, Some(40), "2 of 5 below");

                let tie = fx.write(run(1100, 1130).step(agent("work", 1100, 1130)));
                let rank = rank_run(&src, &tie, None, &opts(), fx.now()).unwrap();
                // Among 10, 20, 30, 35, 40, 50: two below, one equal → (2 + 0.5) / 6 = 42%.
                assert_eq!(rank.time_percent, Some(42));
                assert_eq!(rank.cost_percent, None, "the run has no cost");
            }

            #[test]
            fn rank_needs_enough_others() {
                let fx = fx();
                fx.simple_runs(4, 0, &[10]);
                let me = fx.write(run(500, 510).step(agent("work", 500, 510)));
                let src = fx.src();
                let rank = rank_run(&src, &me, None, &opts(), fx.now()).unwrap();
                assert_eq!(
                    (rank.compared, rank.time_percent, rank.cost_percent),
                    (4, None, None)
                );
            }

            // ---- run sets ----------------------------------------------------------

            #[test]
            fn run_set_times_unions_overlapping_runs() {
                let fx = fx();
                let r1 = fx.write(run(0, 30).step(agent("a", 0, 10)).step(gate(
                    "approve",
                    "human_approval",
                    10,
                    30,
                )));
                let r2 = fx.write(run(20, 50).step(agent("a", 20, 50)));
                let r3 = fx.write(run(70, 80).step(agent("a", 70, 80)));
                let src = fx.src();
                let ids = vec![r2.clone(), r1.clone(), r3.clone(), r1.clone()];
                let t = run_set_times(&src, &ids, &opts(), fx.now()).unwrap();
                assert_eq!(t.runs, 3);
                assert_eq!(t.running, vec![iv(&fx, 0, 50), iv(&fx, 70, 80)]);
                assert_eq!(t.running_ms, min(60));
                assert_eq!(t.waits[&WaitKind::PersonGate], vec![iv(&fx, 10, 20)]);
                assert_eq!(t.wait_ms[&WaitKind::PersonGate], min(10));
                assert_eq!(
                    t.working,
                    vec![iv(&fx, 0, 10), iv(&fx, 20, 50), iv(&fx, 70, 80)]
                );
                assert_eq!(t.working_ms, min(50));
                assert_eq!(t.idle, vec![iv(&fx, 50, 70)]);
                assert_eq!(t.idle_ms, min(20));
                assert_eq!(t.unrecorded, vec![WaitKind::UsageHold]);
            }

            #[test]
            fn run_set_times_reads_children_waits_and_gaps() {
                let fx = fx();
                let (parent, _child) = parent_with_child(&fx, 0);
                let resumed = fx.write(
                    run(100, 180)
                        .step(agent("a", 100, 110).status(WorkflowStepStatus::Failed))
                        .step(agent("a", 170, 180).attempt(1))
                        .gap(110, 170),
                );
                let src = fx.src();
                let t = run_set_times(&src, &[parent, resumed], &opts(), fx.now()).unwrap();
                assert_eq!(t.runs, 3);
                assert_eq!(t.waits[&WaitKind::PersonGate], vec![iv(&fx, 20, 40)]);
                assert_eq!(t.waits[&WaitKind::Stopped], vec![iv(&fx, 110, 170)]);
                assert_eq!(t.working_ms, min(40 + 20));
            }

            #[test]
            fn usage_holds_come_from_the_host_hook() {
                let fx = fx();
                let r = fx.write(run(0, 40).step(agent("a", 30, 40)).wait(wait(
                    RunWaitKind::Pool,
                    0,
                    30,
                )));
                let hold = iv(&fx, 10, 20);
                let holds =
                    move |pool: &PoolKey, span: Interval| -> Result<Vec<Interval>, StatsError> {
                        assert_eq!(pool.as_str(), "agents");
                        Ok(span.intersection(&hold).into_iter().collect())
                    };
                let src = fx.src().with_usage_holds(Arc::new(holds));
                let t = run_set_times(&src, &[r], &opts(), fx.now()).unwrap();
                assert_eq!(t.waits[&WaitKind::Pool], vec![iv(&fx, 0, 30)]);
                assert_eq!(t.waits[&WaitKind::UsageHold], vec![iv(&fx, 10, 20)]);
                assert_eq!(t.working_ms, min(10));
                assert!(t.unrecorded.is_empty());
            }

            #[test]
            fn run_set_times_refuses_too_many_runs() {
                let fx = fx();
                let (parent, _) = parent_with_child(&fx, 0);
                let other = fx.write(run(100, 110));
                let src = fx.src();
                let ids = vec![parent.clone(), other];
                let few_roots = opts().with_max_set_roots(1);
                assert!(matches!(
                    run_set_times(&src, &ids, &few_roots, fx.now()),
                    Err(StatsError::TooManyRuns {
                        roots: 2,
                        limit: 1,
                        ..
                    })
                ));
                let few_runs = opts().with_max_set_runs(2);
                assert!(matches!(
                    run_set_times(&src, &ids, &few_runs, fx.now()),
                    Err(StatsError::TooManyRuns {
                        roots: 2,
                        runs: 3,
                        limit: 2
                    })
                ));
                assert!(matches!(
                    run_set_times(
                        &src,
                        &["01JUNKNOWNRUN0000000000000".to_string()],
                        &opts(),
                        fx.now()
                    ),
                    Err(StatsError::RunNotFound(_))
                ));
                assert_eq!(run_set_times(&src, &[], &opts(), fx.now()).unwrap().runs, 0);
            }
        }
    };
}

stats_cases!(memory_store, crate::common::memory());
stats_cases!(sqlite_store, crate::common::sqlite());
