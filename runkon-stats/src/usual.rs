//! How long a run or a step usually takes.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::StatsError;
use crate::history::{HistorySource, Scope};
use crate::numeric::{percentile, Trust};
use crate::options::StatsOptions;
use crate::working::{millis, samples, Sample};

/// A figure drawn from history, in whole milliseconds of working time. Every value is an
/// observed sample (nearest-rank percentiles).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Figure {
    /// The usual time: the 50th percentile, the lower middle value for an even count.
    pub median_ms: i64,
    /// The 25th percentile: the low end of the usual range.
    pub p25_ms: i64,
    /// The 75th percentile: the high end of the usual range.
    pub p75_ms: i64,
    /// The 95th percentile, which the slow limit is made from.
    pub p95_ms: i64,
    /// How many samples the figure comes from.
    pub samples: usize,
    pub trust: Trust,
}

impl Figure {
    /// The figure of `samples_ms` (in any order), or `None` when there are fewer than
    /// `opts.min_samples`.
    pub fn from_samples(
        mut samples_ms: Vec<i64>,
        opts: &StatsOptions,
        records_waits: bool,
    ) -> Option<Self> {
        if samples_ms.is_empty() || samples_ms.len() < opts.min_samples {
            return None;
        }
        samples_ms.sort_unstable();
        Some(Self {
            median_ms: percentile(&samples_ms, 50)?,
            p25_ms: percentile(&samples_ms, 25)?,
            p75_ms: percentile(&samples_ms, 75)?,
            p95_ms: percentile(&samples_ms, 95)?,
            samples: samples_ms.len(),
            trust: Trust::from_samples(samples_ms.len(), opts.trust_bands, records_waits),
        })
    }
}

/// How long something usually takes, or that history is too short to say.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UsualTime {
    /// Fewer samples than [`StatsOptions::min_samples`]; no figure is given.
    NotEnoughHistory { samples: usize },
    /// The figure.
    Usual(Figure),
}

impl UsualTime {
    pub(crate) fn from_samples(
        samples_ms: Vec<i64>,
        opts: &StatsOptions,
        records_waits: bool,
    ) -> Self {
        let samples = samples_ms.len();
        match Figure::from_samples(samples_ms, opts, records_waits) {
            Some(figure) => Self::Usual(figure),
            None => Self::NotEnoughHistory { samples },
        }
    }

    /// The figure, when there is one.
    pub fn figure(&self) -> Option<&Figure> {
        match self {
            Self::Usual(figure) => Some(figure),
            Self::NotEnoughHistory { .. } => None,
        }
    }
}

/// One step's usual time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepUsualTime {
    pub step_name: String,
    pub usual: UsualTime,
}

/// The step-time samples of `step_name`: one per sample run that has the step, its
/// working time summed over every iteration (each iteration the union of its attempts).
pub(crate) fn step_samples(samples: &[Sample], step_name: &str, now: DateTime<Utc>) -> Vec<i64> {
    samples
        .iter()
        .filter_map(|s| {
            let rows = s.rows(step_name)?;
            Some(millis(s.timeline.step_working(&rows, s.end(now))))
        })
        .collect()
}

/// How long a run of `workflow` (in `scope`, when given) usually takes, in working time:
/// over the completed, non-dry runs among its last ended runs in the window
/// ([`StatsOptions::max_runs`], [`StatsOptions::window`]). A resumed run counts, with the
/// time it sat failed or stopped left out.
pub fn usual_run_time(
    src: &dyn HistorySource,
    workflow: &str,
    scope: Option<&Scope>,
    opts: &StatsOptions,
    now: DateTime<Utc>,
) -> Result<UsualTime, StatsError> {
    opts.validate()?;
    let samples = samples(src, workflow, scope, opts.max_runs, None, opts, now)?;
    let ms = samples.iter().map(|s| millis(s.working())).collect();
    Ok(UsualTime::from_samples(ms, opts, src.records_waits()))
}

/// How long the step `step_name` of `workflow` usually takes, in working time. A sample
/// is one run that has the step: the step's working time over all its attempts and
/// iterations. A gate's working time is 0: it only waits.
pub fn usual_step_time(
    src: &dyn HistorySource,
    workflow: &str,
    scope: Option<&Scope>,
    step_name: &str,
    opts: &StatsOptions,
    now: DateTime<Utc>,
) -> Result<UsualTime, StatsError> {
    opts.validate()?;
    let samples = samples(src, workflow, scope, opts.max_runs, None, opts, now)?;
    Ok(UsualTime::from_samples(
        step_samples(&samples, step_name, now),
        opts,
        src.records_waits(),
    ))
}

/// The usual time of every step of `workflow` that its sample runs have, in the order the
/// steps first appear (newest run first), from one read of the history.
pub fn usual_step_times(
    src: &dyn HistorySource,
    workflow: &str,
    scope: Option<&Scope>,
    opts: &StatsOptions,
    now: DateTime<Utc>,
) -> Result<Vec<StepUsualTime>, StatsError> {
    opts.validate()?;
    let samples = samples(src, workflow, scope, opts.max_runs, None, opts, now)?;
    let mut names: Vec<String> = Vec::new();
    let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for sample in &samples {
        for name in sample.step_names() {
            if seen.insert(name) {
                names.push(name.to_string());
            }
        }
    }
    let records_waits = src.records_waits();
    Ok(names
        .into_iter()
        .map(|step_name| {
            let usual = UsualTime::from_samples(
                step_samples(&samples, &step_name, now),
                opts,
                records_waits,
            );
            StepUsualTime { step_name, usual }
        })
        .collect())
}
