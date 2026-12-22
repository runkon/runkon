//! Every answer reads a bounded window: no more ended runs than the window, and step rows
//! for those runs only.

mod common;

use std::collections::HashMap;

use common::*;
use runkon_stats::{
    rank_run, run_set_times, slow_steps, time_left, usual_run_time, usual_step_times, HistoryQuery,
    HistorySource, Scope, StatsError, StatsOptions,
};

fn count(c: &std::sync::atomic::AtomicUsize) -> usize {
    Counting::<()>::get(c)
}

/// 60 completed runs in scope `a`, one step each.
fn sixty_runs(fx: &Fx) -> Vec<String> {
    (0..60)
        .map(|i| {
            let s = i * 20;
            fx.write(
                run(s, s + 10)
                    .input("project", "a")
                    .step(agent("work", s, s + 10)),
            )
        })
        .collect()
}

#[test]
fn a_usual_time_reads_the_window_once() {
    let fx = memory();
    sixty_runs(&fx);
    let src = Counting::new(fx.src());
    usual_run_time(&src, WORKFLOW, None, &StatsOptions::default(), fx.now()).unwrap();
    assert_eq!(count(&src.ended_runs), 1);
    assert_eq!(
        count(&src.runs_returned),
        50,
        "the default window is 50 runs"
    );
    assert_eq!(count(&src.steps), 50);
    assert_eq!(count(&src.waits), 50, "one waits read per run tree");
    assert_eq!(count(&src.costs), 0);

    let src = Counting::new(fx.src());
    let opts = StatsOptions::default().with_max_runs(10);
    usual_step_times(&src, WORKFLOW, None, &opts, fx.now()).unwrap();
    assert_eq!(count(&src.ended_runs), 1, "every step from one read");
    assert_eq!(count(&src.steps), 10);
}

#[test]
fn answers_about_a_run_read_its_tree_and_the_window() {
    let fx = memory();
    let ids = sixty_runs(&fx);
    let current = fx.write(
        run(2000, 0)
            .running()
            .step(agent("work", 2000, 0).running()),
    );
    let now = fx.at(2005);
    let opts = StatsOptions::default().with_max_runs(20).with_rank_runs(20);

    let src = Counting::new(fx.src());
    time_left(&src, &current, None, "work", None, &opts, now).unwrap();
    assert_eq!(count(&src.ended_runs), 1);
    assert_eq!(count(&src.steps), 1 + 20, "the run and 20 samples");

    let src = Counting::new(fx.src());
    slow_steps(&src, &current, None, &HashMap::new(), &opts, now).unwrap();
    assert_eq!(count(&src.steps), 1 + 20);

    let src = Counting::new(fx.src());
    rank_run(&src, &ids[59], None, &opts, now).unwrap();
    assert_eq!(count(&src.ended_runs), 1);
    assert!(
        count(&src.runs_returned) <= 21,
        "rank_runs and the run itself"
    );
    assert_eq!(count(&src.steps), 1 + 20);
    assert_eq!(count(&src.costs), 1, "every cost in one read");
}

#[test]
fn the_history_read_stops_at_max_runs_and_at_the_scan_cap() {
    let fx = memory();
    sixty_runs(&fx);
    let src = fx.src();
    let opts = StatsOptions::default();
    let mut q = HistoryQuery::new(WORKFLOW, Some(Scope::new("project", "a")), &opts, fx.now());
    q.max_runs = 5;
    let ended = src.ended_runs(&q).unwrap();
    assert_eq!((ended.runs.len(), ended.truncated), (5, false));

    // No run is in scope `b`: the read gives up after `scan_cap` runs.
    let mut q = HistoryQuery::new(WORKFLOW, Some(Scope::new("project", "b")), &opts, fx.now());
    q.scan_cap = 25;
    let ended = src.ended_runs(&q).unwrap();
    assert!(ended.runs.is_empty());
    assert!(ended.truncated, "stopped at the scan cap");

    // With a cap above the history, the read reaches the end and isn't truncated.
    q.scan_cap = 1_000;
    let ended = src.ended_runs(&q).unwrap();
    assert!(ended.runs.is_empty());
    assert!(!ended.truncated);

    // Newest first.
    let mut q = HistoryQuery::new(WORKFLOW, None, &opts, fx.now());
    q.max_runs = 60;
    let ended = src.ended_runs(&q).unwrap();
    let ids: Vec<&str> = ended.runs.iter().map(|r| r.id.as_str()).collect();
    let mut sorted = ids.clone();
    sorted.sort_unstable_by(|a, b| b.cmp(a));
    assert_eq!(ids, sorted);
}

#[test]
fn a_run_set_over_the_limits_is_refused_before_reading_runs() {
    let fx = memory();
    let ids = sixty_runs(&fx);
    let src = Counting::new(fx.src());
    let opts = StatsOptions::default().with_max_set_roots(10);
    assert!(matches!(
        run_set_times(&src, &ids, &opts, fx.now()),
        Err(StatsError::TooManyRuns {
            roots: 60,
            limit: 10,
            ..
        })
    ));
    assert_eq!(count(&src.run), 0);
    assert_eq!(count(&src.steps), 0);

    let src = Counting::new(fx.src());
    let t = run_set_times(&src, &ids[..10], &opts, fx.now()).unwrap();
    assert_eq!(t.runs, 10);
    assert_eq!(count(&src.steps), 10);
    assert_eq!(count(&src.waits), 1, "one waits read for the whole set");
}
