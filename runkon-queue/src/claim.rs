//! Claims: one claimant per item, with a lease and fencing, and attempts capped per item.
//!
//! A claim is taken with [`QueueStore::claim`](crate::QueueStore::claim). A second claimant
//! is refused while the claim's lease holds. A claim that fails, or whose lease runs out,
//! ends and counts as an [`Attempt`]; when an item has `max_attempts` attempts it is parked
//! for a person with [`ParkReason::AttemptsExhausted`], listing every attempt, its run and
//! why it ended. A person's retry clears the attempts.
//!
//! The functions [`claim_on`], [`end_claim_on`] and [`expire_claim_on`] hold this logic
//! once, on an item a backend has read inside its own atomic step, so every backend applies
//! the same rules. [`claim_with_admission`] is the entry point for a host: it asks the
//! host's admission check before an agent claims an item whose next phase runs agents.

use chrono::{DateTime, Datelike, Duration, Utc};
use runkon_pool::PoolKey;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::host::{Admission, QueueHost};
use crate::item::{truncate, ItemId, QueueItem, StoredItem};
use crate::park::{Park, ParkReason};
use crate::store::QueueStore;

/// Whether a claimant is a person or an agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ClaimantKind {
    /// A person.
    Person,
    /// An agent (a runner starting workflow runs).
    Agent,
}

/// Who holds or asks for a claim. Identity is the kind and id.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct Claimant {
    /// A person or an agent.
    pub kind: ClaimantKind,
    /// Its id, in the host's terms.
    pub id: String,
}

impl Claimant {
    /// A person claimant.
    pub fn person(id: impl Into<String>) -> Self {
        Self {
            kind: ClaimantKind::Person,
            id: id.into(),
        }
    }

    /// An agent claimant.
    pub fn agent(id: impl Into<String>) -> Self {
        Self {
            kind: ClaimantKind::Agent,
            id: id.into(),
        }
    }
}

/// A claim on an item.
///
/// `token` and `generation` fence it: [`renew_claim`](crate::QueueStore::renew_claim),
/// [`attach_run`](crate::QueueStore::attach_run) and
/// [`end_claim`](crate::QueueStore::end_claim) apply only while both still match the
/// item's current claim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct Claim {
    /// The item claimed.
    pub item: ItemId,
    /// Who holds it.
    pub claimant: Claimant,
    /// A ULID the crate makes on every grant.
    pub token: String,
    /// One more than the item's previous claim generation.
    pub generation: u64,
    /// The lease holds up to and including this time.
    #[cfg_attr(feature = "utoipa", schema(value_type = String, format = DateTime))]
    pub lease_until: DateTime<Utc>,
    /// When the claim was granted.
    #[cfg_attr(feature = "utoipa", schema(value_type = String, format = DateTime))]
    pub since: DateTime<Utc>,
    /// The run the claimant started under the claim, once attached.
    pub run_id: Option<String>,
}

impl Claim {
    /// Whether the lease still holds at `now`: it holds up to and including `lease_until`.
    pub(crate) fn is_live(&self, now: DateTime<Utc>) -> bool {
        self.lease_until >= now
    }
}

/// Why a claim was refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(tag = "refusal", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ClaimRefusal {
    /// Another claimant holds the item.
    Held {
        /// Who.
        by: Claimant,
        /// Until when its lease holds.
        #[cfg_attr(feature = "utoipa", schema(value_type = String, format = DateTime))]
        lease_until: DateTime<Utc>,
    },
    /// The item has used its attempts; a person must retry it.
    AttemptsExhausted,
    /// The item is parked for a person.
    Parked,
    /// The item is done.
    Done,
    /// The host's admission check held an agent back (see
    /// [`QueueHost::admit`](crate::QueueHost::admit)).
    NotAdmitted {
        /// When to ask again, if the host knows.
        #[cfg_attr(
            feature = "utoipa",
            schema(value_type = Option<String>, format = DateTime)
        )]
        until: Option<DateTime<Utc>>,
        /// Why, in the host's words.
        reason: String,
    },
}

/// A claim granted, or why not.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ClaimOutcome {
    /// The claim.
    Granted(Claim),
    /// Why it was refused.
    Refused(ClaimRefusal),
}

impl ClaimOutcome {
    /// The granted claim, if any.
    pub fn granted(&self) -> Option<&Claim> {
        match self {
            Self::Granted(claim) => Some(claim),
            Self::Refused(_) => None,
        }
    }

    /// The refusal, if any.
    pub fn refusal(&self) -> Option<&ClaimRefusal> {
        match self {
            Self::Granted(_) => None,
            Self::Refused(refusal) => Some(refusal),
        }
    }
}

/// What a claim call did: its outcome, and the expired claim it ended first, if any.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct Claimed {
    /// Granted or refused.
    pub outcome: ClaimOutcome,
    /// A previous claim whose lease had run out, which the call ended as an
    /// [`AttemptEnd::Expired`] attempt before deciding.
    pub expired: Option<ClaimEnded>,
}

impl Claimed {
    /// The granted claim, if any.
    pub fn granted(&self) -> Option<&Claim> {
        self.outcome.granted()
    }

    /// The granted claim, if any, by value.
    pub fn into_granted(self) -> Option<Claim> {
        match self.outcome {
            ClaimOutcome::Granted(claim) => Some(claim),
            ClaimOutcome::Refused(_) => None,
        }
    }

    /// The refusal, if any.
    pub fn refusal(&self) -> Option<&ClaimRefusal> {
        self.outcome.refusal()
    }
}

/// How the claimant says a claim ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(tag = "end", rename_all = "snake_case")]
pub enum ClaimEnd {
    /// The work under the claim went as it should. Not an attempt.
    Succeeded,
    /// It failed: an attempt.
    Failed {
        /// Why.
        why: String,
    },
}

/// One failed or expired claim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct Attempt {
    /// Who held the claim.
    pub claimant: Claimant,
    /// The run attached to the claim, if any.
    pub run_id: Option<String>,
    /// When the claim was granted.
    #[cfg_attr(feature = "utoipa", schema(value_type = String, format = DateTime))]
    pub started: DateTime<Utc>,
    /// When it ended.
    #[cfg_attr(feature = "utoipa", schema(value_type = String, format = DateTime))]
    pub ended: DateTime<Utc>,
    /// Why it ended.
    pub end: AttemptEnd,
}

/// Why an attempt ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(tag = "end", rename_all = "snake_case")]
pub enum AttemptEnd {
    /// The claimant ended it as failed.
    Failed {
        /// Why.
        why: String,
    },
    /// Its lease ran out.
    Expired,
}

/// A claim that ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct ClaimEnded {
    /// The item.
    pub item: ItemId,
    /// The claim, as it was when it ended.
    pub claim: Claim,
    /// The attempt it counts as, when it failed or expired.
    pub attempt: Option<Attempt>,
    /// The park, when this attempt reached the item's cap and parked it.
    pub parked: Option<Park>,
}

impl ClaimEnded {
    /// The events to deliver: [`QueueEvent::ClaimEnded`], then
    /// [`QueueEvent::ItemParked`] when the item was parked.
    pub fn events(&self) -> Vec<QueueEvent> {
        let mut events = vec![QueueEvent::ClaimEnded {
            item: self.item,
            claimant: self.claim.claimant.clone(),
            attempt: self.attempt.clone(),
        }];
        if let Some(park) = &self.parked {
            events.push(QueueEvent::ItemParked {
                item: self.item,
                reason: park.reason.clone(),
                options: park.options.clone(),
            });
        }
        events
    }
}

/// The latest year a lease may run to, so every backend can store it as fixed-width text.
const MAX_YEAR: i32 = 9999;

/// `now + lease`, truncated to whole microseconds.
///
/// Errors: [`QueueError::InvalidLease`] when `lease` is zero or negative, or the sum runs
/// past the year 9999.
pub fn lease_until(now: DateTime<Utc>, lease: Duration) -> Result<DateTime<Utc>, QueueError> {
    if lease <= Duration::zero() {
        return Err(QueueError::InvalidLease(format!(
            "a lease must be positive, got {lease}"
        )));
    }
    let until = now
        .checked_add_signed(lease)
        .ok_or_else(|| QueueError::InvalidLease(format!("now + {lease} overflows")))?;
    if until.year() > MAX_YEAR {
        return Err(QueueError::InvalidLease(format!(
            "now + {lease} runs past the year {MAX_YEAR}"
        )));
    }
    Ok(truncate(until))
}

/// Whether `claim` is `item`'s current claim: same item, token and generation.
pub fn holds_claim<P>(item: &QueueItem<P>, claim: &Claim) -> bool {
    item.id == claim.item && item.claim.as_ref().is_some_and(|c| same_grant(c, claim))
}

/// The fence of a claim: `current` and `claim` are one grant (token and generation).
pub(crate) fn same_grant(current: &Claim, claim: &Claim) -> bool {
    current.token == claim.token && current.generation == claim.generation
}

/// Claim `item` for `claimant`, as one atomic step of a backend.
///
/// First, a current claim whose lease ran out (`lease_until < now`) is ended as an
/// [`AttemptEnd::Expired`] attempt ([`expire_claim_on`]). Then:
///
/// - a live claim by the same claimant is returned unchanged (granted again, idempotent);
/// - a live claim by another claimant refuses with [`ClaimRefusal::Held`];
/// - a done, parked, or capped item refuses with [`ClaimRefusal::Done`],
///   [`ClaimRefusal::Parked`] or [`ClaimRefusal::AttemptsExhausted`];
/// - otherwise the claim is granted with a fresh ULID token, generation
///   `claim_generation + 1`, `since = now` and `lease_until = now + lease`.
///
/// Times are truncated to whole microseconds; `updated_at` is set to `now` when anything
/// changed. Errors: [`QueueError::InvalidLease`], changing nothing.
pub fn claim_on<P>(
    item: &mut QueueItem<P>,
    claimant: &Claimant,
    lease: Duration,
    now: DateTime<Utc>,
) -> Result<Claimed, QueueError> {
    let now = truncate(now);
    let until = lease_until(now, lease)?;
    let expired = expire_claim_on(item, now);
    let refuse =
        |refusal: ClaimRefusal, expired: Option<ClaimEnded>| -> Result<Claimed, QueueError> {
            Ok(Claimed {
                outcome: ClaimOutcome::Refused(refusal),
                expired,
            })
        };
    if let Some(current) = &item.claim {
        if &current.claimant == claimant {
            return Ok(Claimed {
                outcome: ClaimOutcome::Granted(current.clone()),
                expired,
            });
        }
        return refuse(
            ClaimRefusal::Held {
                by: current.claimant.clone(),
                lease_until: current.lease_until,
            },
            expired,
        );
    }
    if item.is_done() {
        return refuse(ClaimRefusal::Done, expired);
    }
    if item.is_parked() {
        return refuse(ClaimRefusal::Parked, expired);
    }
    if item.attempts.len() >= item.max_attempts as usize {
        return refuse(ClaimRefusal::AttemptsExhausted, expired);
    }
    let generation = item.claim_generation + 1;
    let claim = Claim {
        item: item.id,
        claimant: claimant.clone(),
        token: ulid::Ulid::new().to_string(),
        generation,
        lease_until: until,
        since: now,
        run_id: None,
    };
    item.claim_generation = generation;
    item.claim = Some(claim.clone());
    item.updated_at = now;
    Ok(Claimed {
        outcome: ClaimOutcome::Granted(claim),
        expired,
    })
}

/// End `item`'s current claim with `end`, as one atomic step of a backend. The caller has
/// checked the fence ([`holds_claim`]). Returns `None` when the item has no claim.
///
/// [`ClaimEnd::Failed`] records an [`Attempt`]; when the item then has `max_attempts`
/// attempts, and isn't parked or done, the same step parks it with
/// [`ParkReason::AttemptsExhausted`] listing them. Recording an attempt bumps the item's
/// `revision`, so a host's copy read before it is stale. Times are truncated to whole
/// microseconds.
pub fn end_claim_on<P>(
    item: &mut QueueItem<P>,
    end: ClaimEnd,
    now: DateTime<Utc>,
) -> Option<ClaimEnded> {
    let attempt = match end {
        ClaimEnd::Succeeded => None,
        ClaimEnd::Failed { why } => Some(AttemptEnd::Failed { why }),
    };
    finish_claim(item, attempt, truncate(now))
}

/// End `item`'s current claim as an [`AttemptEnd::Expired`] attempt when its lease ran out
/// before `now` (`lease_until < now`; a lease still holds at exactly `lease_until`), with
/// the same attempt and cap rules as [`end_claim_on`]. Returns `None`, changing nothing,
/// when there is no claim or its lease still holds.
pub fn expire_claim_on<P>(item: &mut QueueItem<P>, now: DateTime<Utc>) -> Option<ClaimEnded> {
    let now = truncate(now);
    if item.claim.as_ref()?.is_live(now) {
        return None;
    }
    finish_claim(item, Some(AttemptEnd::Expired), now)
}

fn finish_claim<P>(
    item: &mut QueueItem<P>,
    end: Option<AttemptEnd>,
    now: DateTime<Utc>,
) -> Option<ClaimEnded> {
    let claim = item.claim.take()?;
    item.updated_at = now;
    let attempt = end.map(|end| Attempt {
        claimant: claim.claimant.clone(),
        run_id: claim.run_id.clone(),
        started: claim.since,
        ended: now,
        end,
    });
    let mut parked = None;
    if let Some(attempt) = &attempt {
        item.attempts.push(attempt.clone());
        item.revision += 1;
        if item.attempts.len() >= item.max_attempts as usize && !item.is_parked() && !item.is_done()
        {
            let reason = ParkReason::AttemptsExhausted {
                attempts: item.attempts.clone(),
            };
            if item.park(reason, now).is_ok() {
                parked = item.park.clone();
            }
        }
    }
    Some(ClaimEnded {
        item: item.id,
        claim,
        attempt,
        parked,
    })
}

/// Claim an item through the host: the entry point for a runner or a person.
///
/// For an agent claimant whose item's next phase runs agents, it first asks
/// [`QueueHost::admit`] for the item's [`pool`](QueueHost::pool) in that phase, and returns
/// [`ClaimRefusal::NotAdmitted`] without touching the store when the host holds it back. A
/// person claimant, or a phase that runs no agents, skips admission. Then it calls
/// [`QueueStore::claim`].
///
/// Errors: [`QueueError::NotFound`] for an unknown item (agent claimant),
/// [`QueueError::UnknownPhase`] when the item's next phase isn't one of the host's,
/// [`QueueError::Payload`] when the payload isn't a `P`, and the host's and store's errors.
pub fn claim_with_admission<P, H, S>(
    store: &S,
    host: &H,
    id: &ItemId,
    claimant: &Claimant,
    lease: Duration,
    now: DateTime<Utc>,
) -> Result<Claimed, QueueError>
where
    P: DeserializeOwned,
    H: QueueHost<P> + ?Sized,
    S: QueueStore + ?Sized,
{
    if claimant.kind == ClaimantKind::Agent {
        let stored = store.get(id)?.ok_or(QueueError::NotFound(*id))?;
        if let Some(pool) = agent_pool::<P, _>(host, &stored)? {
            if let Some(refused) = check_admission::<P, _>(host, &stored, &pool, now)? {
                return Ok(refused);
            }
        }
    }
    store.claim(id, claimant, lease, now)
}

/// Ask the host whether an agent may claim `item` for a phase in `pool`, which runs agents:
/// the refused claim when it may not.
pub(crate) fn check_admission<P, H>(
    host: &H,
    item: &StoredItem,
    pool: &PoolKey,
    now: DateTime<Utc>,
) -> Result<Option<Claimed>, QueueError>
where
    P: DeserializeOwned,
    H: QueueHost<P> + ?Sized,
{
    Ok(match host.admit(&item.decode::<P>()?, pool, now)? {
        Admission::Admitted => None,
        Admission::Held { until, reason } => Some(Claimed {
            outcome: ClaimOutcome::Refused(ClaimRefusal::NotAdmitted { until, reason }),
            expired: None,
        }),
    })
}

/// The item's pool for its next phase, when that phase runs agents.
fn agent_pool<P, H>(host: &H, item: &StoredItem) -> Result<Option<PoolKey>, QueueError>
where
    P: DeserializeOwned,
    H: QueueHost<P> + ?Sized,
{
    let Some(phase) = item.next_phase() else {
        return Ok(None);
    };
    let def = host
        .phases()
        .get(phase)
        .ok_or_else(|| QueueError::UnknownPhase(phase.clone()))?;
    if !def.runs_agents {
        return Ok(None);
    }
    host.pool(&item.decode::<P>()?, def).map(Some)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::host::ItemLabel;
    use crate::item::NewItem;
    use crate::memory::InMemoryQueueStore;
    use crate::park::RetryOption;
    use crate::phase::{PhaseDef, Phases};
    use crate::test_util::{item, t0};

    fn lease() -> Duration {
        Duration::seconds(60)
    }

    fn granted(item: &mut QueueItem<()>, who: &Claimant, now: DateTime<Utc>) -> Claim {
        claim_on(item, who, lease(), now)
            .unwrap()
            .into_granted()
            .expect("granted")
    }

    #[test]
    fn a_claim_gets_a_ulid_token_the_next_generation_and_a_lease() {
        let mut it = item();
        let claim = granted(&mut it, &Claimant::agent("a"), t0());
        assert!(ulid::Ulid::from_string(&claim.token).is_ok());
        assert_eq!(claim.generation, 1);
        assert_eq!(claim.lease_until, t0() + lease());
        assert_eq!(claim.since, t0());
        assert_eq!(it.claim_generation, 1);
        assert!(holds_claim(&it, &claim));
    }

    #[test]
    fn a_second_claimant_is_refused_while_the_lease_holds() {
        let mut it = item();
        granted(&mut it, &Claimant::agent("a"), t0());
        let second = claim_on(&mut it, &Claimant::agent("b"), lease(), t0() + lease()).unwrap();
        assert_eq!(
            second.refusal(),
            Some(&ClaimRefusal::Held {
                by: Claimant::agent("a"),
                lease_until: t0() + lease()
            })
        );
        assert!(
            second.expired.is_none(),
            "the lease holds at exactly lease_until"
        );
    }

    #[test]
    fn the_same_claimant_gets_its_claim_back() {
        let mut it = item();
        let first = granted(&mut it, &Claimant::person("p"), t0());
        let again = granted(&mut it, &Claimant::person("p"), t0() + Duration::seconds(5));
        assert_eq!(again, first);
    }

    #[test]
    fn an_expired_claim_counts_as_an_attempt_and_the_cap_parks_the_item() {
        let mut it = item();
        let first = granted(&mut it, &Claimant::agent("a"), t0());
        let later = t0() + lease() + Duration::seconds(1);
        let claimed = claim_on(&mut it, &Claimant::agent("b"), lease(), later).unwrap();
        let ended = claimed.expired.expect("the old claim expired");
        let names: Vec<_> = ended.events().iter().map(QueueEvent::name).collect();
        assert_eq!(names, ["queue.claim_ended", "queue.item_parked"]);
        assert_eq!(ended.claim, first);
        assert_eq!(ended.attempt.as_ref().unwrap().end, AttemptEnd::Expired);
        // max_attempts is 1, so the item went to a person and the claim is refused.
        assert_eq!(claimed.outcome, ClaimOutcome::Refused(ClaimRefusal::Parked));
        let park = ended.parked.expect("parked");
        assert!(matches!(
            &park.reason,
            ParkReason::AttemptsExhausted { attempts } if attempts.len() == 1
        ));
        assert_eq!(it.claim, None);
    }

    #[test]
    fn a_failure_lists_the_run_and_why_and_parks_at_the_cap() {
        let mut it = item();
        it.advance(t0()).unwrap();
        let mut claim = granted(&mut it, &Claimant::agent("a"), t0());
        claim.run_id = Some("run-1".into());
        it.claim = Some(claim.clone());
        let rev = it.revision;
        let ended = end_claim_on(
            &mut it,
            ClaimEnd::Failed {
                why: "tests failed".into(),
            },
            t0() + Duration::seconds(30),
        )
        .unwrap();
        assert_eq!(it.revision, rev + 1);
        let attempt = ended.attempt.clone().unwrap();
        assert_eq!(attempt.run_id.as_deref(), Some("run-1"));
        assert_eq!(attempt.started, t0());
        assert_eq!(attempt.ended, t0() + Duration::seconds(30));
        assert_eq!(
            attempt.end,
            AttemptEnd::Failed {
                why: "tests failed".into()
            }
        );
        let park = ended.parked.clone().expect("parked at the cap");
        assert_eq!(
            park.reason,
            ParkReason::AttemptsExhausted {
                attempts: vec![attempt]
            }
        );
        assert!(matches!(park.options[0], RetryOption::ResumeFrom { .. }));
        let names: Vec<_> = ended.events().iter().map(QueueEvent::name).collect();
        assert_eq!(names, ["queue.claim_ended", "queue.item_parked"]);
    }

    #[test]
    fn a_higher_cap_allows_another_claim() {
        let mut it = NewItem::new((), vec!["check".into()])
            .with_max_attempts(2)
            .into_item(0, t0());
        granted(&mut it, &Claimant::agent("a"), t0());
        let ended = end_claim_on(&mut it, ClaimEnd::Failed { why: "x".into() }, t0()).unwrap();
        assert!(ended.parked.is_none());
        let second = granted(&mut it, &Claimant::agent("b"), t0());
        assert_eq!(second.generation, 2);
        let ended = expire_claim_on(&mut it, t0() + lease() + Duration::seconds(1)).unwrap();
        assert!(ended.parked.is_some());
        assert_eq!(it.attempts.len(), 2);
    }

    #[test]
    fn success_is_not_an_attempt() {
        let mut it = item();
        granted(&mut it, &Claimant::agent("a"), t0());
        let rev = it.revision;
        let ended = end_claim_on(&mut it, ClaimEnd::Succeeded, t0()).unwrap();
        assert!(ended.attempt.is_none() && ended.parked.is_none());
        assert!(it.attempts.is_empty());
        assert_eq!(it.revision, rev);
        assert!(end_claim_on(&mut it, ClaimEnd::Succeeded, t0()).is_none());
    }

    #[test]
    fn a_capped_parked_or_done_item_is_refused() {
        let mut it = item();
        it.attempts.push(Attempt {
            claimant: Claimant::agent("a"),
            run_id: None,
            started: t0(),
            ended: t0(),
            end: AttemptEnd::Expired,
        });
        assert_eq!(
            claim_on(&mut it, &Claimant::agent("b"), lease(), t0())
                .unwrap()
                .refusal(),
            Some(&ClaimRefusal::AttemptsExhausted)
        );
        it.park(ParkReason::Held { note: "n".into() }, t0())
            .unwrap();
        assert_eq!(
            claim_on(&mut it, &Claimant::agent("b"), lease(), t0())
                .unwrap()
                .refusal(),
            Some(&ClaimRefusal::Parked)
        );
        it.close_as_done(t0()).unwrap();
        assert_eq!(
            claim_on(&mut it, &Claimant::agent("b"), lease(), t0())
                .unwrap()
                .refusal(),
            Some(&ClaimRefusal::Done)
        );
    }

    #[test]
    fn invalid_leases_are_refused_and_change_nothing() {
        let mut it = item();
        let before = it.clone();
        assert!(matches!(
            claim_on(&mut it, &Claimant::agent("a"), Duration::zero(), t0()),
            Err(QueueError::InvalidLease(_))
        ));
        assert!(matches!(
            claim_on(
                &mut it,
                &Claimant::agent("a"),
                Duration::days(365 * 8000),
                t0()
            ),
            Err(QueueError::InvalidLease(_))
        ));
        assert_eq!(it, before);
    }

    #[test]
    fn times_are_truncated_to_microseconds() {
        let mut it = item();
        let now = t0() + Duration::nanoseconds(1_999);
        let claim = granted(&mut it, &Claimant::agent("a"), now);
        assert_eq!(claim.since, t0() + Duration::microseconds(1));
        assert_eq!(claim.lease_until, claim.since + lease());
    }

    struct FakeHost {
        phases: Phases,
        held: Option<String>,
        asked: Mutex<Vec<PoolKey>>,
        /// The answer to `pool`, or the error's text; `None` answers the phase's pool.
        pool: Option<Result<&'static str, &'static str>>,
    }

    impl FakeHost {
        fn new(held: Option<&str>) -> Self {
            Self {
                phases: Phases::new(vec![
                    PhaseDef::new("check", "check-wf", "check"),
                    PhaseDef::new("run", "run-wf", "agent").running_agents(),
                ])
                .unwrap(),
                held: held.map(str::to_string),
                asked: Mutex::new(Vec::new()),
                pool: None,
            }
        }
    }

    impl QueueHost<()> for FakeHost {
        fn describe(&self, item: &QueueItem<()>) -> ItemLabel {
            ItemLabel {
                title: item.id.to_string(),
                reference: None,
            }
        }

        fn phases(&self) -> &Phases {
            &self.phases
        }

        fn create_run(
            &self,
            _item: &QueueItem<()>,
            _phase: &PhaseDef,
            _launch: &crate::host::PhaseLaunch,
        ) -> Result<String, QueueError> {
            Ok("run".into())
        }

        fn start_run(
            &self,
            _item: &QueueItem<()>,
            _phase: &PhaseDef,
            _run_id: &str,
            _start: &crate::host::RunStart,
        ) -> Result<(), QueueError> {
            Ok(())
        }

        fn resume_run(
            &self,
            _run_id: &str,
            _resume: &crate::host::RunResume,
        ) -> Result<(), QueueError> {
            Ok(())
        }

        fn pool(&self, _item: &QueueItem<()>, phase: &PhaseDef) -> Result<PoolKey, QueueError> {
            match self.pool {
                None => Ok(phase.pool.clone()),
                Some(Ok(pool)) => Ok(PoolKey::new(pool)),
                Some(Err(why)) => Err(QueueError::host(why)),
            }
        }

        fn admit(
            &self,
            _item: &QueueItem<()>,
            pool: &PoolKey,
            _now: DateTime<Utc>,
        ) -> Result<Admission, QueueError> {
            self.asked.lock().unwrap().push(pool.clone());
            Ok(match &self.held {
                Some(reason) => Admission::Held {
                    until: None,
                    reason: reason.clone(),
                },
                None => Admission::Admitted,
            })
        }
    }

    fn store_with_item_in(phase: &str) -> (InMemoryQueueStore, ItemId) {
        let store = InMemoryQueueStore::new();
        let new = NewItem::new(serde_json::Value::Null, vec!["check".into(), "run".into()]);
        let id = new.id;
        let mut it = store.enqueue(new, t0()).unwrap();
        if phase == "run" {
            it.advance(t0()).unwrap();
            it.phase_started("r", t0()).unwrap();
            it.phase_done(t0()).unwrap();
            let _ = store.update(&it, t0()).unwrap();
        }
        (store, id)
    }

    #[test]
    fn an_agent_is_held_back_by_admission_without_touching_the_store() {
        let (store, id) = store_with_item_in("run");
        let host = FakeHost::new(Some("usage at 95%"));
        let before = store.get(&id).unwrap();
        let claimed = claim_with_admission::<(), _, _>(
            &store,
            &host,
            &id,
            &Claimant::agent("a"),
            lease(),
            t0(),
        )
        .unwrap();
        assert_eq!(
            claimed.refusal(),
            Some(&ClaimRefusal::NotAdmitted {
                until: None,
                reason: "usage at 95%".into()
            })
        );
        assert_eq!(store.get(&id).unwrap(), before);
        assert_eq!(*host.asked.lock().unwrap(), vec![PoolKey::new("agent")]);
    }

    #[test]
    fn admission_is_asked_about_the_pool_the_host_chose() {
        let (store, id) = store_with_item_in("run");
        let mut host = FakeHost::new(Some("held"));
        host.pool = Some(Ok("agent:a"));
        let before = store.get(&id).unwrap();
        let claim = |host: &FakeHost| {
            claim_with_admission::<(), _, _>(
                &store,
                host,
                &id,
                &Claimant::agent("a"),
                lease(),
                t0(),
            )
        };
        assert!(matches!(
            claim(&host).unwrap().refusal(),
            Some(ClaimRefusal::NotAdmitted { .. })
        ));
        assert_eq!(*host.asked.lock().unwrap(), vec![PoolKey::new("agent:a")]);

        host.pool = Some(Err("no base branch"));
        let error = claim(&host).unwrap_err();
        assert!(error.to_string().contains("no base branch"), "{error}");
        assert_eq!(host.asked.lock().unwrap().len(), 1, "admission isn't asked");
        assert_eq!(store.get(&id).unwrap(), before);
    }

    #[test]
    fn an_admitted_agent_claims() {
        let (store, id) = store_with_item_in("run");
        let host = FakeHost::new(None);
        let claimed = claim_with_admission::<(), _, _>(
            &store,
            &host,
            &id,
            &Claimant::agent("a"),
            lease(),
            t0(),
        )
        .unwrap();
        assert!(claimed.granted().is_some());
    }

    #[test]
    fn a_person_or_a_phase_without_agents_skips_admission() {
        let host = FakeHost::new(Some("held"));
        let (store, id) = store_with_item_in("run");
        let claimed = claim_with_admission::<(), _, _>(
            &store,
            &host,
            &id,
            &Claimant::person("p"),
            lease(),
            t0(),
        )
        .unwrap();
        assert!(claimed.granted().is_some());

        let (store, id) = store_with_item_in("check");
        let claimed = claim_with_admission::<(), _, _>(
            &store,
            &host,
            &id,
            &Claimant::agent("a"),
            lease(),
            t0(),
        )
        .unwrap();
        assert!(claimed.granted().is_some());
        assert!(host.asked.lock().unwrap().is_empty());
    }

    #[test]
    fn an_unknown_item_is_not_found() {
        let store = InMemoryQueueStore::new();
        let host = FakeHost::new(None);
        assert!(matches!(
            claim_with_admission::<(), _, _>(
                &store,
                &host,
                &ItemId::new(),
                &Claimant::agent("a"),
                lease(),
                t0()
            ),
            Err(QueueError::NotFound(_))
        ));
    }
}
