# runkon-stats

Figures from runkon's run history: how long a run or a step usually takes, how much time a run has left, which steps are slow, how a run ranks among recent ones, and the working time of a set of runs that overlap.

[![crates.io](https://img.shields.io/crates/v/runkon-stats.svg)](https://crates.io/crates/runkon-stats)
[![docs.rs](https://docs.rs/runkon-stats/badge.svg)](https://docs.rs/runkon-stats)
[![CI](https://github.com/runkon/runkon/actions/workflows/ci.yml/badge.svg)](https://github.com/runkon/runkon/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)

## What it is

Every figure is computed when asked for, over a bounded window of history, and nothing derived is stored. The answers read through the `HistorySource` trait. `FlowHistory` implements it over any [`runkon-flow`](../runkon-flow/) store, the SQLite and in-memory ones included, reading only through the store traits. A host whose run history lives in tables of its own implements the trait itself.

| Answer | What it returns |
|---|---|
| `usual_run_time`, `usual_step_time`, `usual_step_times` | the median working time of a run or a step, the p25–p75 range, the sample count and how far to trust it; or "not enough history" |
| `time_left` | over the runs that reached the current step, the working time from that step to the end, minus the time spent since; or the host's own estimate with too little history |
| `slow_steps`, `run_pace` | a step or run past `max(p95 × 1.5, 5 min)` of its usual working time, and a running step with no sign of progress for 10 minutes |
| `rank_run` | where a run's working time and cost lie among the last 50 runs, as a percent |
| `run_set_times` | for a set of runs the host chooses, and their child runs: when any was running, the waits by kind and the pool waits by pool, the working time and the idle stretches, as intervals and totals |

- **Working time** is the time a run was running minus the time it waited: on a gate a person answers, on an outside source (an automatic gate, an external pool), for a place in a pool, on a usage hold, or failed or stopped until it was resumed. A wait in one parallel branch doesn't count while a sibling works, and each moment counts once. The interval helpers it is built from (`union`, `subtract`, `intersect`, `clip`, `total`) are public.
- **Samples** are completed runs that aren't dry runs, at most the last 50 ended runs of the workflow and no older than 30 days, optionally of one scope: the runs whose input, such as `project`, has a value. Below 5 samples there is no figure.
- **Rounding.** Times are whole milliseconds. Percentiles are nearest rank, so a figure is always an observed value; the median of an even count is the lower middle value. A rank takes ties at the mid-rank and rounds half up.
- **Bounded.** An answer reads one page of history and the step rows of the runs in its window. `run_set_times` takes at most 200 runs and 2,000 once their descendants are added, and refuses more rather than cutting the answer short.
- Every default is an option of `StatsOptions`. The crate docs list them.

The crate has no async code and no HTTP: calls block on the store.

## Install

```toml
[dependencies]
runkon-stats = "0.30.0-alpha"
```

Optional features:

- `sqlite` — runkon-flow's SQLite store, for a host that reads it through `FlowHistory`.

## Usage

```rust
use std::sync::Arc;

use chrono::Utc;
use runkon_flow::traits::persistence::WorkflowPersistence;
use runkon_stats::{usual_run_time, FlowHistory, Scope, StatsError, StatsOptions, UsualTime};

fn usual_build(store: Arc<dyn WorkflowPersistence>) -> Result<(), StatsError> {
    let history = FlowHistory::new(store);
    let scope = Scope::new("project", "web");
    let opts = StatsOptions::default();
    match usual_run_time(&history, "build", Some(&scope), &opts, Utc::now())? {
        UsualTime::Usual(f) => println!(
            "usually {} min ({}–{}), from {} runs, trust {:?}",
            f.median_ms / 60_000,
            f.p25_ms / 60_000,
            f.p75_ms / 60_000,
            f.samples,
            f.trust
        ),
        UsualTime::NotEnoughHistory { samples } => println!("only {samples} runs so far"),
    }
    Ok(())
}
```

### Usage holds from runkon-queue

runkon-stats doesn't depend on runkon-queue. A host that runs the queue's runner tells `FlowHistory` when a pool was held for a usage limit from the runner's hold log:

```rust
use std::sync::Arc;

use runkon_queue::RunnerStore;
use runkon_stats::{FlowHistory, Interval, StatsError};

fn with_holds(history: FlowHistory, runner: Arc<dyn RunnerStore>) -> FlowHistory {
    history.with_usage_holds(Arc::new(move |pool, span: Interval| {
        let entries = runner
            .hold_log(pool, span.start, span.end)
            .map_err(|e| StatsError::Source(e.to_string()))?;
        Ok(entries
            .iter()
            .map(|e| Interval::new(e.since, e.ended_at.unwrap_or(span.end)))
            .collect())
    }))
}
```

A pool wait's time inside those intervals is reported as a usage hold. Without the hook, `run_set_times` lists usage holds as unrecorded.

## Speed

Every answer reads a bounded window of history. Over a SQLite store of 10,000 ended runs, in a release build, each answer takes under 100 ms. Measured once (`cargo test --release -p runkon-stats --features sqlite -- --ignored ten_thousand_runs --nocapture`):

| Answer | Time |
| --- | --- |
| `usual_run_time` | 6.4 ms |
| `usual_step_time` | 5.9 ms |
| `time_left` | 6.0 ms |
| `slow_steps` | 5.9 ms |
| `run_pace` | 5.9 ms |
| `rank_run` | 6.0 ms |
| `run_set_times` (200 roots) | 13.9 ms |

## License

Dual-licensed under either:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.
