//! Figures from runkon's run history: how long a run or a step usually takes, how much
//! time a run has left, which steps are slow, how a run ranks, and the working time of a
//! set of runs that overlap.
//!
//! Every figure is computed when asked for, over a bounded window of history; nothing
//! derived is stored. The answers read through the [`HistorySource`] trait:
//! [`FlowHistory`] implements it over any runkon-flow store, and a host with tables of its
//! own implements it itself. Nothing here is async.
//!
//! # Working time
//!
//! Every figure is **working time**: the time a run was running, minus the time it waited.
//! A wait is a gate a person answers, an outside source (an automatic gate, an external
//! pool), a pool place, a usage hold, or the time a failed or stopped run sat until it was
//! resumed. A wait in one parallel branch doesn't count while a sibling works, and each
//! moment counts once even when waits overlap. See [`interval`] for the helpers it is
//! built from; [`run_set_times`] returns the intervals themselves.
//!
//! # The answers
//!
//! | Answer | What it is |
//! |---|---|
//! | [`usual_run_time`], [`usual_step_time`], [`usual_step_times`] | The median working time of a run or step, with a p25–p75 range, the sample count and a [`Trust`] level. |
//! | [`time_left`] | Over the runs that reached the current step, the working time from that step to the end, minus the time spent since; or the host's estimate with too little history. |
//! | [`slow_steps`], [`run_pace`] | A step or run past `max(p95 × margin, floor)` of its usual working time, and a running step with no sign of progress. |
//! | [`rank_run`] | Where a run's working time and cost lie among recent runs, as a percent. |
//! | [`run_set_times`], [`run_set_times_of`] | When a set of runs was running, waiting by kind (and for each pool), working and idle; the second takes runs already read. |
//!
//! **Samples** are completed runs that aren't dry runs. Failed, cancelled and stopped runs
//! are not. A resumed run counts, with the time it sat failed or stopped left out. A
//! step's time in a run is its working time over every attempt and iteration; skipped rows
//! are left out.
//!
//! # Rounding
//!
//! Times are whole milliseconds. Percentiles are nearest rank, `sorted[ceil(p/100 · n) −
//! 1]`, so a figure is always an observed value; the median is the 50th percentile, the
//! lower middle value for an even count. A rank is `round_half_up(100 · (below + 0.5 ·
//! equal) / n)`, with ties at the mid-rank. See [`numeric`].
//!
//! # Defaults
//!
//! Each is a field of [`StatsOptions`].
//!
//! | Option | Default |
//! |---|---|
//! | History window | the last 50 ended runs (`max_runs`), no older than 30 days (`window`) |
//! | Scan cap | 5,000 runs read to find the window in a scope (`scan_cap`) |
//! | Minimum samples | 5 (`min_samples`); fewer is "not enough history" |
//! | Trust | low for 5–9 samples, medium for 10–29, high for 30 or more (`trust_bands`); one level lower when waits aren't recorded |
//! | Slow limit | `max(p95 × 1.5, 5 min)` (`slow_margin`, `slow_floor`); with too little history 30 min a step, 2 h a run |
//! | No sign of progress | 10 min (`stall_after`) |
//! | Rank | among the last 50 ended runs (`rank_runs`) |
//! | Run sets | at most 200 roots (`max_set_roots`), 2,000 runs (`max_set_runs`), 64 levels (`max_depth`) |
//! | Roles that don't work on their own | `gate`, `workflow`, `foreach`, `loop` (`non_working_roles`) |

pub mod error;
pub mod flow;
pub mod history;
pub mod interval;
pub mod numeric;
pub mod options;
pub mod rank;
pub mod run_set;
pub mod slow;
pub mod time_left;
pub mod usual;
mod working;

pub use error::StatsError;
pub use flow::{FlowHistory, UsageHolds};
pub use history::{EndedRuns, HistoryQuery, HistorySource, Scope, WaitKind, WaitRecord};
pub use interval::Interval;
pub use numeric::{median, percentile, rank_percent, Trust};
pub use options::StatsOptions;
pub use rank::{rank_run, RunRank};
pub use run_set::{run_set_times, run_set_times_of, PoolWait, RunSetTimes};
pub use slow::{run_pace, slow_steps, RunPace, SlowReason, SlowStep};
pub use time_left::{time_left, TimeLeft, TimeLeftSource};
pub use usual::{
    usual_run_time, usual_step_time, usual_step_times, Figure, StepUsualTime, UsualTime,
};
