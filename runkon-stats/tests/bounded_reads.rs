//! Every answer reads a bounded window: no more ended runs than the window, and step rows
//! for those runs only.

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use common::*;
use runkon_flow::types::RunWaitKind;
use runkon_pool::PoolKey;
use runkon_stats::{
    rank_run, run_set_times, slow_steps, time_left, usual_run_time, usual_step_times, HistoryQuery,
    HistorySource, Interval, Scope, StatsError, StatsOptions,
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
    assert_eq!(count(&src.steps), 1, "every sample's rows in one read");
    assert_eq!(count(&src.steps_runs), 50);
    assert_eq!(count(&src.waits), 1, "one waits read for every sample tree");
    assert_eq!(count(&src.costs), 0);

    let src = Counting::new(fx.src());
    let opts = StatsOptions::default().with_max_runs(10);
    usual_step_times(&src, WORKFLOW, None, &opts, fx.now()).unwrap();
    assert_eq!(count(&src.ended_runs), 1, "every step from one read");
    assert_eq!(count(&src.steps), 1);
    assert_eq!(count(&src.steps_runs), 10);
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
    assert_eq!(
        count(&src.steps),
        2,
        "one read for the run, one for the samples"
    );
    assert_eq!(count(&src.steps_runs), 1 + 20, "the run and 20 samples");

    let src = Counting::new(fx.src());
    slow_steps(&src, &current, None, &HashMap::new(), &opts, now).unwrap();
    assert_eq!(count(&src.steps), 2);
    assert_eq!(count(&src.steps_runs), 1 + 20);

    let src = Counting::new(fx.src());
    // Run ids order the history, and ids made in one millisecond come in no set order, so
    // take the newest id: it is always among the runs the read gives first.
    let newest = ids.iter().max().unwrap();
    rank_run(&src, newest, None, &opts, now).unwrap();
    assert_eq!(count(&src.ended_runs), 1);
    assert!(
        count(&src.runs_returned) <= 21,
        "rank_runs and the run itself"
    );
    assert_eq!(count(&src.steps), 2);
    assert_eq!(count(&src.steps_runs), 1 + 20);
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

    // The store matches the scope, so the scan cap counts the runs in scope: with 60 in
    // scope `a`, a cap of 25 stops the read there, short of `max_runs`.
    let mut q = HistoryQuery::new(WORKFLOW, Some(Scope::new("project", "a")), &opts, fx.now());
    q.scan_cap = 25;
    let ended = src.ended_runs(&q).unwrap();
    assert_eq!(ended.runs.len(), 25);
    assert!(ended.truncated, "stopped at the scan cap");

    // No run is in scope `b`: the store gives none, so the read ends untruncated.
    let mut q = HistoryQuery::new(WORKFLOW, Some(Scope::new("project", "b")), &opts, fx.now());
    q.scan_cap = 25;
    let ended = src.ended_runs(&q).unwrap();
    assert!(ended.runs.is_empty());
    assert!(!ended.truncated);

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

/// The window reaches the store: runs created before `since` are never read, even for a
/// scope with no match in the window.
#[test]
fn the_store_reads_no_run_from_before_the_window() {
    let fx = memory();
    sixty_runs(&fx);
    let src = fx.src();
    let opts = StatsOptions::default();
    let mut q = HistoryQuery::new(WORKFLOW, Some(Scope::new("project", "a")), &opts, fx.now());
    // The runs' ids carry the real clock; a window that opens after it holds none of them.
    q.since = chrono::Utc::now() + chrono::Duration::hours(1);
    q.scan_cap = 1;
    let ended = src.ended_runs(&q).unwrap();
    assert!(ended.runs.is_empty());
    assert!(
        !ended.truncated,
        "no in-window run was read, so the cap isn't reached"
    );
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
    assert_eq!(count(&src.steps), 1);
    assert_eq!(count(&src.steps_runs), 10);
    assert_eq!(count(&src.waits), 1, "one waits read for the whole set");
}

#[test]
fn sample_trees_are_read_a_level_at_a_time() {
    let fx = memory();
    for i in 0..5 {
        let s = i * 20;
        let root = fx.write(run(s, s + 10).step(agent("work", s, s + 10)));
        for k in 0..2 {
            fx.write(
                run(s + k, s + 5)
                    .workflow("child")
                    .parent(&root)
                    .step(agent("inner", s + k, s + 5)),
            );
        }
    }
    let src = Counting::new(fx.src());
    usual_run_time(&src, WORKFLOW, None, &StatsOptions::default(), fx.now()).unwrap();
    assert_eq!(count(&src.ended_runs), 1);
    assert_eq!(
        count(&src.children),
        2,
        "one read for each level of all the trees, not one for each run"
    );
    assert_eq!(count(&src.steps), 1);
    assert_eq!(
        count(&src.steps_runs),
        5 + 10,
        "the roots and their children"
    );
    assert_eq!(count(&src.waits), 1);
}

#[test]
fn the_usage_hold_hook_is_asked_once_for_each_pool() {
    let fx = memory();
    for i in 0..5 {
        let s = i * 20;
        fx.write(
            run(s, s + 10)
                .step(agent("work", s, s + 10))
                .wait(wait(RunWaitKind::Pool, s + 1, s + 5).in_step(0)),
        );
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let everything = iv(&fx, -1_000, 1_000);
    let holds = move |pool: &PoolKey, span: Interval| -> Result<Vec<Interval>, StatsError> {
        assert_eq!(pool.as_str(), "agents");
        seen.fetch_add(1, Ordering::SeqCst);
        Ok(span.intersection(&everything).into_iter().collect())
    };
    let src = fx.src().with_usage_holds(Arc::new(holds));
    let usual = usual_run_time(&src, WORKFLOW, None, &StatsOptions::default(), fx.now()).unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "one call for the pool, not one for each of the 5 waits"
    );
    let figure = usual.figure().expect("5 samples");
    assert_eq!(
        figure.median_ms,
        min(6),
        "10 minutes less a 4-minute pool wait"
    );
}
