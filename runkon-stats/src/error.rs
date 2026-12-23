//! The crate's error.

use runkon_flow::engine_error::EngineError;

/// Why an answer couldn't be computed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StatsError {
    /// A runkon-flow store failed to read.
    #[error("store: {0}")]
    Store(#[from] EngineError),
    /// A host's own [`HistorySource`](crate::HistorySource) failed to read, in its words.
    #[error("history source: {0}")]
    Source(String),
    /// The run asked about isn't in the history.
    #[error("run {0} not found")]
    RunNotFound(String),
    /// A set of runs is larger than [`run_set_times`](crate::run_set_times) takes: more
    /// than [`StatsOptions::max_set_roots`](crate::StatsOptions::max_set_roots) roots, or
    /// more than [`StatsOptions::max_set_runs`](crate::StatsOptions::max_set_runs) runs
    /// once their descendants are added. Refused, never cut short.
    #[error("too many runs: {roots} roots, {runs} runs found so far; the limit is {limit}")]
    TooManyRuns {
        /// The roots asked for.
        roots: usize,
        /// The runs found when the limit was passed, roots and descendants.
        runs: usize,
        /// The limit passed.
        limit: usize,
    },
    /// An option is out of range.
    #[error("invalid option: {0}")]
    InvalidOption(String),
}
