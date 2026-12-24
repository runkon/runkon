//! Remembered phases in the runner: what to do before a start, storing an ending, and
//! checking parked items again when their input changes.

use chrono::{DateTime, Utc};
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::types::WorkflowRun;
use runkon_pool::Place;
use serde::de::DeserializeOwned;

use super::{with_causes, Runner, StartHold};
use crate::error::QueueError;
use crate::host::QueueHost;
use crate::item::{truncate, StoredItem};
use crate::phase::PhaseDef;
use crate::remember::{RememberedOutcome, RememberedResult};
use crate::state::PhaseState;

/// What to do with an item that is otherwise ready to start its phase.
enum BeforeStart {
    /// Start it. The fingerprint is the one to record with a new run, when its ending is to
    /// be remembered.
    Start(Option<String>),
    /// End the phase as this stored result did, with no run.
    Reuse(RememberedResult),
    /// Not this poll.
    Held(StartHold),
}

impl<P, H> Runner<P, H>
where
    P: DeserializeOwned,
    H: QueueHost<P>,
{
    /// Whether `item` starts the phase `def` now: `Some`, holding the fingerprint to record
    /// with a new run, when it does. Otherwise the claim and `place` an interrupted start
    /// left it are given back, and a hold is handed to `on_hold` or a remembered result ends
    /// the phase. The caller takes the item out of line.
    pub(super) fn check_start(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        place: Option<&Place>,
        on_hold: impl FnOnce(StartHold),
        now: DateTime<Utc>,
    ) -> Result<Option<Option<String>>, QueueError> {
        match self.before_start(item, def, now) {
            BeforeStart::Start(fingerprint) => return Ok(Some(fingerprint)),
            BeforeStart::Held(hold) => {
                on_hold(hold);
                self.give_back_start(item, place, now)?;
            }
            BeforeStart::Reuse(result) => self.reuse(item, place, &result, now)?,
        }
        Ok(None)
    }

    /// Ask the host whether `item` may start the phase `def`, then, for a remembered phase,
    /// whether a stored result still holds. A phase whose run a person resumes isn't
    /// fingerprinted: the run keeps the fingerprint its start saw. One a person's retry
    /// forced is, but no result is reused, nor is one by a phase on the way back from a
    /// send-back, which would skip the phase the item was sent back to. An error (the host's `fingerprint`, or the store's
    /// on reading the result) is logged and holds this item only.
    fn before_start(&self, item: &StoredItem, def: &PhaseDef, now: DateTime<Utc>) -> BeforeStart {
        if let Some(hold) = self.host_hold(item, def, now) {
            return BeforeStart::Held(hold);
        }
        let memo = match &item.phase {
            PhaseState::InPhase {
                resume: None, memo, ..
            } if def.remembered => memo,
            _ => return BeforeStart::Start(None),
        };
        // A payload that can't be read isn't a hold: the start reports it.
        let Ok(decoded) = self.decode(item) else {
            return BeforeStart::Start(None);
        };
        let asked = self.host.fingerprint(&decoded, def).and_then(|current| {
            let Some(fingerprint) = current else {
                return Ok(BeforeStart::Start(None));
            };
            let stored = match memo.forced || item.in_send_back_pass(&def.name) {
                true => None,
                false => self
                    .stores
                    .queue
                    .remembered(&self.host.subject(&decoded), &def.name)?,
            };
            Ok(match stored.filter(|r| r.fingerprint == fingerprint) {
                Some(result) => BeforeStart::Reuse(result),
                None => BeforeStart::Start(Some(fingerprint)),
            })
        });
        asked.unwrap_or_else(|e| {
            let reason = with_causes(&e);
            tracing::warn!(
                "runner: could not check what is remembered for item {}'s phase {}: {reason}",
                item.id,
                def.name
            );
            BeforeStart::Held(StartHold {
                item: item.id,
                phase: def.name.clone(),
                reason,
            })
        })
    }

    /// End `item`'s waiting phase as `result` did, with no run, giving back first the claim
    /// and `place` an interrupted start left it.
    fn reuse(
        &self,
        item: &StoredItem,
        place: Option<&Place>,
        result: &RememberedResult,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        self.give_back_start(item, place, now)?;
        self.update_item(item, now, |it| it.reuse_result(result, now))?;
        Ok(())
    }

    /// Store `outcome` as the ending of `item`'s phase `def`, under the fingerprint its
    /// `run` saw at its start. Returns whether it was stored: only a completed run of a
    /// remembered phase that was fingerprinted is.
    pub(super) fn remember_ending(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        run: &WorkflowRun,
        outcome: RememberedOutcome,
        now: DateTime<Utc>,
    ) -> Result<bool, QueueError> {
        if !def.remembered || run.status != WorkflowRunStatus::Completed {
            return Ok(false);
        }
        let PhaseState::InPhase { memo, .. } = &item.phase else {
            return Ok(false);
        };
        let Some(fingerprint) = memo.fingerprint.clone() else {
            return Ok(false);
        };
        self.stores.queue.remember(&RememberedResult {
            subject: self.host.subject(&self.decode(item)?),
            phase: def.name.clone(),
            fingerprint,
            outcome,
            run_id: Some(run.id.clone()),
            recorded_at: truncate(now),
        })?;
        Ok(true)
    }

    /// Put each item parked on a remembered answer back in its phase when the host's
    /// fingerprint is no longer the one it was parked for, replacing it in `items`. Each
    /// failure is logged and leaves the item parked.
    pub(super) fn recheck_parked(&self, items: &mut [StoredItem], now: DateTime<Utc>) {
        for item in items {
            match self.recheck(item, now) {
                Ok(Some(moved)) => *item = moved,
                Ok(None) => {}
                Err(e) => tracing::warn!(
                    "runner: could not check whether parked item {}'s input changed: {}",
                    item.id,
                    with_causes(&e)
                ),
            }
        }
    }

    /// The item, back in its phase, when its park is a remembered answer to an input that
    /// changed.
    fn recheck(
        &self,
        item: &StoredItem,
        now: DateTime<Utc>,
    ) -> Result<Option<StoredItem>, QueueError> {
        let Some((name, memo)) = item.remembered_park() else {
            return Ok(None);
        };
        let Some(def) = self.host.phases().get(name).filter(|def| def.remembered) else {
            return Ok(None);
        };
        let current = self.host.fingerprint(&self.decode(item)?, def)?;
        match current {
            Some(current) if memo.fingerprint.as_ref() != Some(&current) => {
                self.update_item(item, now, |it| it.recheck_phase(&current, now))
            }
            _ => Ok(None),
        }
    }
}
