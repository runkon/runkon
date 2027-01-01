# Changelog — runkon-stats

## 0.30.0 — Breaking

- **Added:** `RunSetTimes::pool_waits`, how long a set of runs waited for each pool, by pool key. Each `PoolWait` gives the intervals and total, counted once and not while a step of the set worked, and the longest single wait, all without the time a pool was held for a usage limit. The other fields keep their values, and JSON written before reads back with an empty map.
- **Changed (breaking):** `RunSetTimes` has a new public field, so code that builds it with a struct literal must add `pool_waits` (for example `pool_waits: BTreeMap::new()`).

## 0.28.0 — Breaking

- **Added:** `run_set_times_of(src, roots, opts, now)`, which gives what `run_set_times` gives for runs the host has already read (`Vec<RunSummary>`), so they aren't read again. It deduplicates them by id and is bounded by `max_set_roots` and `max_set_runs` as `run_set_times` is.

## 0.24.0 — Breaking

- **Added:** The crate. It answers, from a workflow's run history: how long a run or a step usually takes (`usual_run_time`, `usual_step_time`, `usual_step_times`: the median working time, the p25–p75 range, the sample count and a `Trust` level), how much working time a run has left (`time_left`), which steps of a running run are slow or show no sign of progress (`slow_steps`, `run_pace`), how a run ranks by working time and cost among recent runs (`rank_run`), and when a set of runs and their children was running, waiting by kind, working and idle (`run_set_times`, bounded to 200 roots and 2,000 runs). Working time leaves out gates, outside sources, pool waits, usage holds and the gaps before a resume. Figures are computed when asked for over a bounded window (by default the last 50 ended runs, no older than 30 days); every default is an option of `StatsOptions`. History is read through the `HistorySource` trait; `FlowHistory` implements it over any runkon-flow store, and takes usage holds from a host hook (`with_usage_holds`). The interval helpers (`union`, `subtract`, `intersect`, `clip`, `total`) and the numeric ones (`percentile`, `median`, `rank_percent`) are public.
- **Added:** `HistorySource::children_of(run_ids)` and `steps_of(run_ids)`, which read a whole level of run trees and the rows of many runs at once. Each has a default that calls `children` or `steps` for every id, so a host's own source compiles unchanged; `FlowHistory` reads them in one store call. The answers read all their sample trees together (one call for each level of the trees, then one for the rows, one for the waits and, in `rank_run`, one for the costs), and ask the usage-hold hook once for each pool.

