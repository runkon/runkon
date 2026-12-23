//! The one set of numeric helpers: percentile, median and rank, with their rounding.
//!
//! - **Percentile** is nearest rank on whole milliseconds: `sorted[ceil(p/100 · n) − 1]`,
//!   computed in integers, so the result is always an observed value and no float rounding
//!   enters. `p = 0` gives the first value.
//! - **Median** is the 50th percentile: with an even number of values, the lower of the two
//!   middle ones.
//! - **Rank** is the mid-rank percent of a value among others,
//!   `round_half_up(100 · (below + 0.5 · equal) / n)`, computed in integers as
//!   `(200 · below + 100 · equal + n) / (2n)`.

use serde::{Deserialize, Serialize};

/// The nearest-rank `p`th percentile of `sorted_ms`, which must be sorted ascending:
/// `sorted[ceil(p/100 · n) − 1]`, or the first value for `p = 0`. `p` above 100 counts as
/// 100. `None` when there are no values.
///
/// ```
/// use runkon_stats::percentile;
/// let ms = [10, 20, 30, 40];
/// assert_eq!(percentile(&ms, 50), Some(20));
/// assert_eq!(percentile(&ms, 95), Some(40));
/// assert_eq!(percentile(&ms, 0), Some(10));
/// ```
pub fn percentile(sorted_ms: &[i64], p: u8) -> Option<i64> {
    let n = sorted_ms.len();
    if n == 0 {
        return None;
    }
    let p = usize::from(p.min(100));
    // ceil(p · n / 100), at least 1.
    let rank = (p * n).div_ceil(100).max(1);
    sorted_ms.get(rank - 1).copied()
}

/// The median of `sorted_ms` (sorted ascending): the 50th [`percentile`], so the lower of
/// the two middle values when there is an even number. `None` when there are none.
pub fn median(sorted_ms: &[i64]) -> Option<i64> {
    percentile(sorted_ms, 50)
}

/// Where `value` lies among `others`, as a percent from 0 to 100: the share of the others
/// below it, with ties at the middle (mid-rank), rounded half up.
/// `round_half_up(100 · (below + 0.5 · equal) / n)`, in integers. `None` when there are no
/// others. A value that can't be compared (a float NaN) counts as neither below nor equal.
///
/// ```
/// use runkon_stats::rank_percent;
/// assert_eq!(rank_percent(&5, &[1, 2, 3, 4]), Some(100));
/// assert_eq!(rank_percent(&0, &[1, 2, 3, 4]), Some(0));
/// assert_eq!(rank_percent(&2, &[1, 2, 3, 4]), Some(38)); // (1 + 0.5) / 4 = 37.5%
/// ```
pub fn rank_percent<T: PartialOrd>(value: &T, others: &[T]) -> Option<u8> {
    let n = others.len();
    if n == 0 {
        return None;
    }
    let below = others.iter().filter(|o| *o < value).count();
    let equal = others.iter().filter(|o| *o == value).count();
    let percent = (200 * below + 100 * equal + n) / (2 * n);
    u8::try_from(percent.min(100)).ok()
}

/// How far to trust a figure, by how many samples it comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Trust {
    Low,
    Medium,
    High,
}

impl Trust {
    /// `Low` below `bands.0` samples, `Medium` below `bands.1`, `High` from there; one level
    /// lower when the history doesn't record waits (`records_waits` is `false`), whose
    /// working times may then hold waits. With the defaults, `(10, 30)`: low for 5–9
    /// samples, medium for 10–29, high for 30 or more.
    pub fn from_samples(samples: usize, bands: (usize, usize), records_waits: bool) -> Self {
        let trust = if samples < bands.0 {
            Self::Low
        } else if samples < bands.1 {
            Self::Medium
        } else {
            Self::High
        };
        if records_waits {
            trust
        } else {
            trust.lower()
        }
    }

    /// One level lower; `Low` stays `Low`.
    pub fn lower(self) -> Self {
        match self {
            Self::High => Self::Medium,
            Self::Medium | Self::Low => Self::Low,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_by_nearest_rank() {
        assert_eq!(percentile(&[], 50), None);
        assert_eq!(percentile(&[7], 0), Some(7));
        assert_eq!(percentile(&[7], 50), Some(7));
        assert_eq!(percentile(&[7], 100), Some(7));
        // n = 2: p50 is the lower middle, p51 and up the upper.
        assert_eq!(percentile(&[1, 2], 50), Some(1));
        assert_eq!(percentile(&[1, 2], 51), Some(2));
        // n = 5: ranks ceil(0.25·5) = 2, ceil(0.75·5) = 4, ceil(0.95·5) = 5.
        let five = [10, 20, 30, 40, 50];
        assert_eq!(percentile(&five, 25), Some(20));
        assert_eq!(percentile(&five, 50), Some(30));
        assert_eq!(percentile(&five, 75), Some(40));
        assert_eq!(percentile(&five, 95), Some(50));
        // n = 20: p95 is rank 19, not the maximum.
        let twenty: Vec<i64> = (1..=20).collect();
        assert_eq!(percentile(&twenty, 95), Some(19));
        assert_eq!(
            percentile(&twenty, 200),
            Some(20),
            "above 100 counts as 100"
        );
    }

    #[test]
    fn the_median_of_an_even_count_is_the_lower_middle() {
        assert_eq!(median(&[1, 2, 3, 4]), Some(2));
        assert_eq!(median(&[1, 2, 3]), Some(2));
        assert_eq!(median(&[]), None);
    }

    #[test]
    fn rank_takes_the_mid_rank_for_ties_and_rounds_half_up() {
        assert_eq!(rank_percent(&3, &[] as &[i64]), None);
        assert_eq!(rank_percent(&3, &[3]), Some(50));
        assert_eq!(rank_percent(&3, &[3, 3, 3, 3]), Some(50));
        assert_eq!(rank_percent(&4, &[1, 4]), Some(75));
        // (1 + 0.5·1) / 8 = 18.75% → 19.
        assert_eq!(rank_percent(&2, &[1, 2, 3, 4, 5, 6, 7, 8]), Some(19));
        // 1 below of 8: 12.5% → 13 (half up).
        assert_eq!(
            rank_percent(&1.5, &[1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0]),
            Some(13)
        );
        assert_eq!(rank_percent(&f64::NAN, &[1.0, 2.0]), Some(0));
    }

    #[test]
    fn trust_by_samples_one_level_lower_without_recorded_waits() {
        let bands = (10, 30);
        assert_eq!(Trust::from_samples(5, bands, true), Trust::Low);
        assert_eq!(Trust::from_samples(9, bands, true), Trust::Low);
        assert_eq!(Trust::from_samples(10, bands, true), Trust::Medium);
        assert_eq!(Trust::from_samples(29, bands, true), Trust::Medium);
        assert_eq!(Trust::from_samples(30, bands, true), Trust::High);
        assert_eq!(Trust::from_samples(30, bands, false), Trust::Medium);
        assert_eq!(Trust::from_samples(10, bands, false), Trust::Low);
        assert_eq!(Trust::from_samples(5, bands, false), Trust::Low);
    }
}
