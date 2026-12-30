//! Remembered phases: a phase's ending, kept by the host's subject and fingerprint so the
//! same input isn't run, or a person asked about it, twice.
//!
//! A phase marked [`PhaseDef::remembered`](crate::PhaseDef::remembered()) has its completed
//! run's ending stored as a [`RememberedResult`], keyed by the host's lasting name for what
//! the item works on ([`QueueHost::subject`](crate::QueueHost::subject)) and the phase.
//! While the host's [`fingerprint`](crate::QueueHost::fingerprint) of the input stays the
//! same, the [`Runner`](crate::Runner) reuses the ending instead of starting a run.
//!
//! The host can keep an ending out by answering [`RunVerdict::Advance`](crate::RunVerdict)
//! with `remember: false`, for a run that gave no answer worth keeping. The item moves on,
//! nothing is stored, and a result stored earlier stays as it was.

use chrono::{DateTime, Utc};
use runkon_pool::PoolKey;
use serde::{Deserialize, Serialize};

use crate::phase::PhaseName;

runkon_pool::__schema_twin! {
    /// How a remembered phase ended.
    ///
    /// A client must accept an `outcome` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "outcome", rename_all = "snake_case")]
    #[non_exhaustive]
    pub enum RememberedOutcome {
        /// The item moved on.
        Advance {
            /// Text for people about the ending, such as what a check looked at or assumed.
            /// The queue stores it and returns it, and never acts on it.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            note: Option<String>,
        },
        /// The item was parked for a person, as
        /// [`ParkReason::NeedsPerson`](crate::ParkReason::NeedsPerson).
        Park {
            /// The host's label for the request.
            kind: String,
            /// What the person is told (the park's `message`).
            reason: String,
        },
    }
}

/// The ending of a phase for one subject, against a fingerprint of its input. A store keeps
/// at most one per subject and phase ([`QueueStore::remember`](crate::QueueStore::remember)).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct RememberedResult {
    /// What the item worked on ([`QueueHost::subject`](crate::QueueHost::subject)).
    pub subject: String,
    /// The phase.
    pub phase: PhaseName,
    /// The input's fingerprint when the phase's run started
    /// ([`QueueHost::fingerprint`](crate::QueueHost::fingerprint)).
    pub fingerprint: String,
    /// How the phase ended.
    pub outcome: RememberedOutcome,
    /// The run that ended so; `None` for an answer brought from elsewhere.
    pub run_id: Option<String>,
    /// When it was recorded. A store truncates it to whole microseconds.
    pub recorded_at: DateTime<Utc>,
}

runkon_pool::__schema_twin! {
    omitted("starts", "gate_pool");
    /// What an item keeps about its current phase, in
    /// [`PhaseState::InPhase`](crate::PhaseState::InPhase): what is remembered about it, the
    /// failed starts of its run, and whether that run gives its place back at gates. The
    /// queue sets it; leaving the phase clears it.
    #[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[non_exhaustive]
    pub struct PhaseMemo {
        /// The fingerprint the phase's run saw when it started, or that of the stored result
        /// the phase reused. `None` when nothing is remembered for the run.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub fingerprint: Option<String>,
        /// A person's retry put the item in this phase: it runs whatever result is stored.
        #[serde(default)]
        pub forced: bool,
        /// The item's park is a remembered answer, so the runner checks at each poll whether
        /// the fingerprint changed.
        #[serde(default)]
        pub parked: bool,
        /// The starts of the phase's run, once one of them failed or had to be made again.
        /// `None` again once the run starts.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub starts: Option<StartTries>,
        /// The pool of a run that gives the item's place back while it waits at a gate for a
        /// person ([`PhaseDef::yields_at_gates`](crate::PhaseDef::yields_at_gates)). Set when
        /// the run starts, and kept for the whole run. `None` for a run that keeps its place.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub gate_pool: Option<PoolKey>,
    }
}

/// How starting a phase's run has gone while no engine has taken it. Stored with the item, so
/// another runner goes on from it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct StartTries {
    /// How many starts of the run failed. Apart from the item's attempts; at `max_attempts`
    /// the runner parks the item.
    pub failed: u32,
    /// Whether the last start is dealt with already, because it returned an error or was
    /// counted as timed out. The grace after it then counts nothing.
    pub settled: bool,
    /// When the run was last started. Truncated to whole microseconds.
    pub at: DateTime<Utc>,
}

impl PhaseMemo {
    /// Whether there is nothing to keep, so the stored phase leaves it out.
    pub(crate) fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// The memo of a phase a person's retry landed on, whose run (if it resumes one) keeps
    /// `fingerprint`.
    pub(crate) fn forced(fingerprint: Option<String>) -> Self {
        Self {
            fingerprint,
            forced: true,
            ..Self::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::t0;

    #[test]
    fn results_round_trip_through_json() {
        for (outcome, tag) in [
            (RememberedOutcome::Advance { note: None }, "advance"),
            (
                RememberedOutcome::Advance {
                    note: Some("read the body\nand 2 comments".into()),
                },
                "advance",
            ),
            (
                RememberedOutcome::Park {
                    kind: "questions".into(),
                    reason: "which page?".into(),
                },
                "park",
            ),
        ] {
            let json = serde_json::to_value(&outcome).unwrap();
            assert_eq!(json["outcome"], tag);
            let result = RememberedResult {
                subject: "ticket-1".into(),
                phase: "check".into(),
                fingerprint: "v1".into(),
                outcome,
                run_id: None,
                recorded_at: t0(),
            };
            let json = serde_json::to_string(&result).unwrap();
            assert_eq!(
                serde_json::from_str::<RememberedResult>(&json).unwrap(),
                result
            );
        }
    }

    #[test]
    fn an_advance_without_a_note_leaves_the_field_out() {
        let json = serde_json::json!({ "outcome": "advance" });
        let outcome: RememberedOutcome = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(outcome, RememberedOutcome::Advance { note: None });
        assert_eq!(serde_json::to_value(&outcome).unwrap(), json);
    }

    #[test]
    fn a_memo_reads_back_with_any_field_missing() {
        let empty: PhaseMemo = serde_json::from_str("{}").unwrap();
        assert!(empty.is_empty());
        let memo = PhaseMemo::forced(Some("v1".into()));
        assert!(!memo.is_empty());
        let json = serde_json::to_string(&memo).unwrap();
        assert!(!json.contains("starts"), "{json}");
        assert!(!json.contains("gate_pool"), "{json}");
        assert_eq!(serde_json::from_str::<PhaseMemo>(&json).unwrap(), memo);

        let memo = PhaseMemo {
            starts: Some(StartTries {
                failed: 2,
                settled: true,
                at: t0(),
            }),
            ..PhaseMemo::default()
        };
        assert!(!memo.is_empty());
        let json = serde_json::to_string(&memo).unwrap();
        assert_eq!(serde_json::from_str::<PhaseMemo>(&json).unwrap(), memo);
    }
}
