//! The timing test: every answer over a SQLite store of 10,000 ended runs takes under
//! 100 ms in a release build. Ignored by default, as seeding takes a while:
//!
//! ```text
//! cargo test --release -p runkon-stats --features sqlite -- --ignored ten_thousand_runs --nocapture
//! ```
//!
//! The times are printed in every build and asserted only in a release build.

mod common;

use std::collections::HashMap;
use std::time::{Duration, Instant};

use common::*;
use runkon_flow::types::RunWaitKind;
use runkon_stats::{
    rank_run, run_pace, run_set_times, slow_steps, time_left, usual_run_time, usual_step_time,
    Scope, StatsOptions,
};

const RUNS: i64 = 10_000;
const STEPS: i64 = 10;
const LIMIT: Duration = Duration::from_millis(100);

fn timed<T>(name: &str, answer: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let out = answer();
    let took = start.elapsed();
    println!("{name}: {took:?}");
    if !cfg!(debug_assertions) {
        assert!(took < LIMIT, "{name} took {took:?}, over {LIMIT:?}");
    }
    out
}

#[test]
#[ignore = "seeds 10,000 runs; run in release with --ignored (see the file's docs)"]
fn ten_thousand_runs() {
    let fx = sqlite_unsynced();
    let scopes = ["alpha", "beta", "gamma"];
    let seeding = Instant::now();
    let mut ids = Vec::new();
    for i in 0..RUNS {
        // Every 3 minutes over the last three weeks, each run 30 minutes long.
        let s = -30_000 + i * 3;
        let mut spec = run(s, s + STEPS * 3).input("project", scopes[(i % 3) as usize]);
        for k in 0..STEPS {
            let a = s + k * 3;
            let mut st = agent(&format!("step{k}"), a, a + 3);
            if k < 3 {
                st = st.cost(0.01 * (k + 1) as f64);
            }
            spec = spec.step(st);
        }
        spec = spec
            .wait(wait(RunWaitKind::Pool, s, s + 1).in_step(0))
            .wait(wait(RunWaitKind::External, s + 10, s + 11).in_step(3))
            .wait(wait(RunWaitKind::Pool, s + 20, s + 21).in_step(6));
        let id = fx.write(spec);
        if i % 4 == 0 {
            // Every fourth run has two child runs, so the answers walk trees too.
            for k in 0..2 {
                fx.write(
                    run(s + k, s + 5)
                        .workflow("child")
                        .parent(&id)
                        .step(agent("inner", s + k, s + 5)),
                );
            }
        }
        ids.push(id);
    }
    let s = 1_000;
    let mut current = run(s, 0).running().input("project", "alpha");
    for k in 0..5 {
        current = current.step(agent(&format!("step{k}"), s + k * 3, s + k * 3 + 3));
    }
    let current = fx.write(current.step(agent("step5", s + 15, 0).running()));
    println!("seeded {RUNS} runs in {:?}", seeding.elapsed());

    let src = fx.src();
    let opts = StatsOptions::default();
    let scope = Scope::new("project", "alpha");
    let now = fx.now();

    let usual = timed("usual_run_time", || {
        usual_run_time(&src, WORKFLOW, Some(&scope), &opts, now).unwrap()
    });
    assert_eq!(usual.figure().map(|f| f.samples), Some(50));
    timed("usual_step_time", || {
        usual_step_time(&src, WORKFLOW, Some(&scope), "step5", &opts, now).unwrap()
    });
    timed("time_left", || {
        time_left(&src, &current, Some(&scope), "step5", None, &opts, now).unwrap()
    });
    timed("slow_steps", || {
        slow_steps(&src, &current, Some(&scope), &HashMap::new(), &opts, now).unwrap()
    });
    timed("run_pace", || {
        run_pace(&src, &current, Some(&scope), &opts, now).unwrap()
    });
    let rank = timed("rank_run", || {
        rank_run(&src, &ids[ids.len() - 1], None, &opts, now).unwrap()
    });
    assert_eq!(rank.compared, 50);
    let roots = &ids[ids.len() - 200..];
    let set = timed("run_set_times (200 roots)", || {
        run_set_times(&src, roots, &opts, now).unwrap()
    });
    assert_eq!(set.runs, 200 + 50 * 2, "200 roots, 50 of them with two child runs");
}
