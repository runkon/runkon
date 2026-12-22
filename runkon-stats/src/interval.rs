//! Half-open time intervals and the set operations working time is built from.
//!
//! Every function here is pure. A list of intervals may come in any order and may overlap;
//! each function that returns a list returns a **union**: sorted by start, with no two
//! intervals overlapping or touching, and no empty interval.

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

/// A half-open interval of time, `[start, end)`. `end` is never before `start`: an
/// interval made with an earlier end is empty, at `start`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Interval {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

impl Interval {
    /// `[start, end)`, or the empty interval at `start` when `end` is before `start`.
    pub fn new(start: DateTime<Utc>, end: DateTime<Utc>) -> Self {
        Self {
            start,
            end: end.max(start),
        }
    }

    /// Whether the interval holds no time.
    pub fn is_empty(&self) -> bool {
        self.end <= self.start
    }

    /// How long the interval is.
    pub fn duration(&self) -> Duration {
        if self.is_empty() {
            Duration::zero()
        } else {
            self.end - self.start
        }
    }

    /// Whether `t` is in the interval: `start <= t < end`.
    pub fn contains(&self, t: DateTime<Utc>) -> bool {
        self.start <= t && t < self.end
    }

    /// The time both intervals hold, or `None` when they share none.
    pub fn intersection(&self, other: &Interval) -> Option<Interval> {
        let start = self.start.max(other.start);
        let end = self.end.min(other.end);
        (start < end).then_some(Interval { start, end })
    }
}

/// The union of `intervals`: sorted by start, with overlapping **or touching** intervals
/// merged (`[1, 2)` and `[2, 3)` become `[1, 3)`), and empty intervals left out.
pub fn union(intervals: impl IntoIterator<Item = Interval>) -> Vec<Interval> {
    let mut sorted: Vec<Interval> = intervals.into_iter().filter(|i| !i.is_empty()).collect();
    sorted.sort();
    let mut merged: Vec<Interval> = Vec::with_capacity(sorted.len());
    for interval in sorted {
        match merged.last_mut() {
            Some(last) if interval.start <= last.end => {
                last.end = last.end.max(interval.end);
            }
            _ => merged.push(interval),
        }
    }
    merged
}

/// The time in `a` that isn't in `b`, as a union.
pub fn subtract(a: &[Interval], b: &[Interval]) -> Vec<Interval> {
    let a = union(a.iter().copied());
    let b = union(b.iter().copied());
    let mut out = Vec::new();
    let mut first = 0;
    for interval in a {
        // `b` is sorted and disjoint: the intervals that ended before this one starts
        // can't touch it, nor any later one.
        while first < b.len() && b[first].end <= interval.start {
            first += 1;
        }
        let mut start = interval.start;
        for cut in b[first..].iter().take_while(|cut| cut.start < interval.end) {
            if cut.start > start {
                out.push(Interval {
                    start,
                    end: cut.start,
                });
            }
            start = start.max(cut.end);
            if start >= interval.end {
                break;
            }
        }
        if start < interval.end {
            out.push(Interval {
                start,
                end: interval.end,
            });
        }
    }
    out
}

/// The time in both `a` and `b`, as a union.
pub fn intersect(a: &[Interval], b: &[Interval]) -> Vec<Interval> {
    let a = union(a.iter().copied());
    let b = union(b.iter().copied());
    let (mut i, mut j) = (0, 0);
    let mut out = Vec::new();
    while i < a.len() && j < b.len() {
        if let Some(both) = a[i].intersection(&b[j]) {
            out.push(both);
        }
        if a[i].end < b[j].end {
            i += 1;
        } else {
            j += 1;
        }
    }
    union(out)
}

/// The time in `a` that falls inside `span`, as a union.
pub fn clip(a: &[Interval], span: Interval) -> Vec<Interval> {
    intersect(a, &[span])
}

/// Like [`clip`], for `a` already a union (sorted and disjoint, as [`union`] returns): a
/// binary search finds the first interval that can overlap `span`, so a call costs
/// `O(log n + k)` for the `k` intervals it keeps, and `a` isn't sorted again.
pub fn clip_sorted(a: &[Interval], span: Interval) -> Vec<Interval> {
    let from = a.partition_point(|i| i.end <= span.start);
    a[from..]
        .iter()
        .take_while(|i| i.start < span.end)
        .filter_map(|i| i.intersection(&span))
        .collect()
}

/// How much time `a` holds, each moment counted once: the length of its union.
pub fn total(a: &[Interval]) -> Duration {
    union(a.iter().copied())
        .iter()
        .fold(Duration::zero(), |sum, i| sum + i.duration())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    /// A time `m` minutes after a fixed origin.
    fn at(m: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
            .single()
            .expect("a valid time")
            + Duration::minutes(m)
    }

    const NONE: Vec<Interval> = Vec::new();

    fn iv(a: i64, b: i64) -> Interval {
        Interval::new(at(a), at(b))
    }

    #[test]
    fn an_interval_with_an_earlier_end_is_empty() {
        let i = iv(5, 3);
        assert!(i.is_empty());
        assert_eq!(i.start, at(5));
        assert_eq!(i.duration(), Duration::zero());
        assert!(iv(1, 2).contains(at(1)));
        assert!(!iv(1, 2).contains(at(2)), "half-open");
    }

    #[test]
    fn union_merges_overlapping_touching_and_nested_intervals() {
        assert_eq!(
            union([iv(0, 10), iv(5, 15)]),
            vec![iv(0, 15)],
            "overlapping"
        );
        assert_eq!(union([iv(10, 20), iv(0, 10)]), vec![iv(0, 20)], "touching");
        assert_eq!(union([iv(0, 30), iv(5, 10)]), vec![iv(0, 30)], "nested");
        assert_eq!(
            union([iv(20, 30), iv(0, 10)]),
            vec![iv(0, 10), iv(20, 30)],
            "disjoint, sorted"
        );
        assert_eq!(
            union([iv(3, 3), iv(5, 1)]),
            NONE,
            "empty intervals are left out"
        );
        assert_eq!(union([]), NONE);
    }

    #[test]
    fn subtract_cuts_holes_and_ends() {
        assert_eq!(
            subtract(&[iv(0, 60)], &[iv(10, 20)]),
            vec![iv(0, 10), iv(20, 60)]
        );
        assert_eq!(subtract(&[iv(0, 60)], &[iv(0, 60)]), NONE);
        assert_eq!(
            subtract(&[iv(0, 60)], &[iv(-10, 5), iv(50, 70)]),
            vec![iv(5, 50)]
        );
        assert_eq!(
            subtract(&[iv(0, 10), iv(20, 30)], &[iv(5, 25)]),
            vec![iv(0, 5), iv(25, 30)],
            "one cut across two intervals"
        );
        assert_eq!(subtract(&[iv(0, 10)], &[]), vec![iv(0, 10)]);
        assert_eq!(subtract(&[], &[iv(0, 10)]), NONE);
        assert_eq!(
            subtract(&[iv(0, 60)], &[iv(10, 20), iv(15, 30), iv(40, 41)]),
            vec![iv(0, 10), iv(30, 40), iv(41, 60)],
            "overlapping cuts count once"
        );
    }

    #[test]
    fn clip_sorted_matches_clip_on_a_union() {
        let a = union([iv(0, 10), iv(20, 30), iv(40, 50), iv(60, 70)]);
        for (s, e) in [
            (5, 25),
            (10, 20),
            (0, 100),
            (25, 45),
            (71, 80),
            (3, 4),
            (-5, 1),
        ] {
            assert_eq!(clip_sorted(&a, iv(s, e)), clip(&a, iv(s, e)), "{s}..{e}");
        }
        assert!(clip_sorted(&[], iv(0, 5)).is_empty());
    }

    #[test]
    fn intersect_and_clip_keep_the_shared_time() {
        assert_eq!(
            intersect(&[iv(0, 10), iv(20, 30)], &[iv(5, 25)]),
            vec![iv(5, 10), iv(20, 25)]
        );
        assert_eq!(
            intersect(&[iv(0, 10)], &[iv(10, 20)]),
            NONE,
            "touching shares none"
        );
        assert_eq!(
            clip(&[iv(-5, 5), iv(8, 100)], iv(0, 10)),
            vec![iv(0, 5), iv(8, 10)]
        );
    }

    #[test]
    fn total_counts_each_moment_once() {
        assert_eq!(
            total(&[iv(0, 10), iv(5, 15), iv(30, 40)]),
            Duration::minutes(25)
        );
        assert_eq!(total(&[]), Duration::zero());
    }

    /// An open-ended run (its end is `now`) with a resume gap: working time is the span
    /// minus the gap and the waits, each counted once.
    #[test]
    fn a_run_with_a_resume_gap_and_waits() {
        let now = at(100);
        let span = Interval::new(at(0), now);
        let gap = iv(30, 50);
        let gate = iv(45, 60);
        let pool = iv(55, 58);
        let waits = union([gap, gate, pool]);
        assert_eq!(waits, vec![iv(30, 60)]);
        let working = subtract(&[span], &waits);
        assert_eq!(working, vec![iv(0, 30), iv(60, 100)]);
        assert_eq!(total(&working), Duration::minutes(70));
    }

    /// Two parallel branches: a wait in one doesn't count while the other works.
    #[test]
    fn a_wait_in_one_branch_while_the_other_works() {
        let active = union([iv(0, 20), iv(0, 40)]);
        let gate = [iv(20, 60)];
        assert_eq!(subtract(&gate, &active), vec![iv(40, 60)]);
    }
}
