//! The options every answer takes, with the defaults the crate docs list.

use chrono::Duration;

use crate::error::StatsError;

/// The options of every answer. Each default can be changed with its `with_*` method;
/// new options may be added without a breaking change, so build one from
/// [`StatsOptions::default`].
///
/// ```
/// use chrono::Duration;
/// use runkon_stats::StatsOptions;
///
/// let opts = StatsOptions::default()
///     .with_max_runs(100)
///     .with_window(Duration::days(7));
/// assert_eq!(opts.max_runs, 100);
/// assert!(opts.validate().is_ok());
/// ```
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StatsOptions {
    /// The most ended runs of a workflow read as history. Default 50.
    pub max_runs: usize,
    /// How far back history goes. Default 30 days.
    pub window: Duration,
    /// The most runs scanned to find `max_runs` that match a scope; reaching it marks the
    /// history as truncated. Default 5,000.
    pub scan_cap: usize,
    /// The fewest samples a figure is given from; fewer is "not enough history". Also the
    /// fewest other runs a rank is given among, and the fewest of them with a cost for a
    /// cost rank. Default 5.
    pub min_samples: usize,
    /// The sample counts from which trust is medium and high. Default `(10, 30)`: low for
    /// 5–9 samples, medium for 10–29, high for 30 or more.
    pub trust_bands: (usize, usize),
    /// A step or run is past its limit at `max(p95 × slow_margin, slow_floor)` of working
    /// time. Default 1.5.
    pub slow_margin: f64,
    /// The lowest limit history can give. Default 5 minutes.
    pub slow_floor: Duration,
    /// A step's limit when there is too little history. Default 30 minutes.
    pub step_default_limit: Duration,
    /// A run's limit when there is too little history. Default 2 hours.
    pub run_default_limit: Duration,
    /// A running step with no sign of progress for this long has none. Default 10 minutes.
    pub stall_after: Duration,
    /// The most other runs a run is ranked among. Default 50.
    pub rank_runs: usize,
    /// The most root runs [`run_set_times`](crate::run_set_times) takes. Default 200.
    pub max_set_roots: usize,
    /// The most runs [`run_set_times`](crate::run_set_times) takes once descendants are
    /// added. Default 2,000.
    pub max_set_runs: usize,
    /// How many levels of child runs are read below a run. Default 64.
    pub max_depth: usize,
    /// The step roles that aren't working time on their own: a gate waits, and a
    /// `workflow`, `foreach` or `loop` row only holds the time of the rows under it. Every
    /// other role (an agent or script step, a host's own roles) works. Default
    /// `["gate", "workflow", "foreach", "loop"]`.
    pub non_working_roles: Vec<String>,
}

impl Default for StatsOptions {
    fn default() -> Self {
        Self {
            max_runs: 50,
            window: Duration::days(30),
            scan_cap: 5_000,
            min_samples: 5,
            trust_bands: (10, 30),
            slow_margin: 1.5,
            slow_floor: Duration::minutes(5),
            step_default_limit: Duration::minutes(30),
            run_default_limit: Duration::hours(2),
            stall_after: Duration::minutes(10),
            rank_runs: 50,
            max_set_roots: 200,
            max_set_runs: 2_000,
            max_depth: 64,
            non_working_roles: ["gate", "workflow", "foreach", "loop"]
                .into_iter()
                .map(String::from)
                .collect(),
        }
    }
}

impl StatsOptions {
    pub fn with_max_runs(mut self, max_runs: usize) -> Self {
        self.max_runs = max_runs;
        self
    }

    pub fn with_window(mut self, window: Duration) -> Self {
        self.window = window;
        self
    }

    pub fn with_scan_cap(mut self, scan_cap: usize) -> Self {
        self.scan_cap = scan_cap;
        self
    }

    pub fn with_min_samples(mut self, min_samples: usize) -> Self {
        self.min_samples = min_samples;
        self
    }

    pub fn with_trust_bands(mut self, medium_from: usize, high_from: usize) -> Self {
        self.trust_bands = (medium_from, high_from);
        self
    }

    pub fn with_slow_margin(mut self, slow_margin: f64) -> Self {
        self.slow_margin = slow_margin;
        self
    }

    pub fn with_slow_floor(mut self, slow_floor: Duration) -> Self {
        self.slow_floor = slow_floor;
        self
    }

    pub fn with_step_default_limit(mut self, limit: Duration) -> Self {
        self.step_default_limit = limit;
        self
    }

    pub fn with_run_default_limit(mut self, limit: Duration) -> Self {
        self.run_default_limit = limit;
        self
    }

    pub fn with_stall_after(mut self, stall_after: Duration) -> Self {
        self.stall_after = stall_after;
        self
    }

    pub fn with_rank_runs(mut self, rank_runs: usize) -> Self {
        self.rank_runs = rank_runs;
        self
    }

    pub fn with_max_set_roots(mut self, max_set_roots: usize) -> Self {
        self.max_set_roots = max_set_roots;
        self
    }

    pub fn with_max_set_runs(mut self, max_set_runs: usize) -> Self {
        self.max_set_runs = max_set_runs;
        self
    }

    pub fn with_max_depth(mut self, max_depth: usize) -> Self {
        self.max_depth = max_depth;
        self
    }

    pub fn with_non_working_roles<I, S>(mut self, roles: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.non_working_roles = roles.into_iter().map(Into::into).collect();
        self
    }

    /// Whether a step row of `role` is working time on its own.
    pub fn is_working_role(&self, role: &str) -> bool {
        !self.non_working_roles.iter().any(|r| r == role)
    }

    /// Refuse options no answer can use: a zero count or limit, a negative duration, a
    /// margin below 1 or not finite, or trust bands out of order. Every answer checks.
    pub fn validate(&self) -> Result<(), StatsError> {
        let invalid = |what: &str| Err(StatsError::InvalidOption(what.to_string()));
        if self.max_runs == 0 {
            return invalid("max_runs must be at least 1");
        }
        if self.scan_cap == 0 {
            return invalid("scan_cap must be at least 1");
        }
        if self.min_samples == 0 {
            return invalid("min_samples must be at least 1");
        }
        if self.trust_bands.0 > self.trust_bands.1 {
            return invalid("trust_bands: medium must start at or below high");
        }
        if !self.slow_margin.is_finite() || self.slow_margin < 1.0 {
            return invalid("slow_margin must be a finite number of at least 1");
        }
        if self.rank_runs == 0 {
            return invalid("rank_runs must be at least 1");
        }
        if self.max_set_roots == 0 || self.max_set_runs == 0 {
            return invalid("max_set_roots and max_set_runs must be at least 1");
        }
        for (name, d) in [
            ("window", self.window),
            ("slow_floor", self.slow_floor),
            ("step_default_limit", self.step_default_limit),
            ("run_default_limit", self.run_default_limit),
            ("stall_after", self.stall_after),
        ] {
            if d < Duration::zero() {
                return invalid(&format!("{name} must not be negative"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_are_the_documented_ones() {
        let o = StatsOptions::default();
        assert_eq!(o.max_runs, 50);
        assert_eq!(o.window, Duration::days(30));
        assert_eq!(o.scan_cap, 5_000);
        assert_eq!(o.min_samples, 5);
        assert_eq!(o.trust_bands, (10, 30));
        assert_eq!(o.slow_margin, 1.5);
        assert_eq!(o.slow_floor, Duration::minutes(5));
        assert_eq!(o.step_default_limit, Duration::minutes(30));
        assert_eq!(o.run_default_limit, Duration::hours(2));
        assert_eq!(o.stall_after, Duration::minutes(10));
        assert_eq!(o.rank_runs, 50);
        assert_eq!(o.max_set_roots, 200);
        assert_eq!(o.max_set_runs, 2_000);
        assert_eq!(o.max_depth, 64);
        assert!(o.is_working_role("agent"));
        assert!(o.is_working_role("script"));
        assert!(o.is_working_role("a_host_role"));
        for role in ["gate", "workflow", "foreach", "loop"] {
            assert!(!o.is_working_role(role), "{role}");
        }
        assert!(o.validate().is_ok());
    }

    #[test]
    fn options_no_answer_can_use_are_refused() {
        let bad = [
            StatsOptions::default().with_max_runs(0),
            StatsOptions::default().with_min_samples(0),
            StatsOptions::default().with_trust_bands(30, 10),
            StatsOptions::default().with_slow_margin(0.5),
            StatsOptions::default().with_slow_margin(f64::NAN),
            StatsOptions::default().with_window(Duration::days(-1)),
            StatsOptions::default().with_max_set_runs(0),
        ];
        for opts in bad {
            assert!(
                matches!(opts.validate(), Err(StatsError::InvalidOption(_))),
                "{opts:?}"
            );
        }
    }
}
