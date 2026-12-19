//! The step before a poll reaps: renew what the runner's own live items hold, or take it
//! again, so a gap in polling never costs an item its claim or place.

use chrono::{DateTime, Utc};
use runkon_pool::{Holder, PoolStatus};
use serde::de::DeserializeOwned;

use super::{live_phase, phase_place, pool_err, with_causes, Runner};
use crate::claim::ClaimOutcome;
use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::host::QueueHost;
use crate::item::StoredItem;
use crate::phase::PhaseName;

impl<P, H> Runner<P, H>
where
    P: DeserializeOwned,
    H: QueueHost<P>,
{
    /// Renew the runner's claim on every [live](live_phase) item and the place the item
    /// holds, or take them again when they are gone. No attempt is counted. An item another
    /// claimant holds is left alone, its place too. Each failure is logged and stops neither
    /// the item's other half nor the other items.
    ///
    /// False when the items or the pools can't be read: the caller then reaps no claims or
    /// places, since a live item may hold them.
    pub(super) fn renew_live(&self, now: DateTime<Utc>) -> bool {
        let Some((items, statuses)) = self.snapshot() else {
            return false;
        };
        let claimant = self.claimant();
        for item in &items {
            let Some((phase, _, run_id)) = live_phase(item) else {
                continue;
            };
            if item.claim.as_ref().is_some_and(|c| c.claimant != claimant) {
                continue;
            }
            if let Err(e) = self.renew_or_claim(item, run_id, now) {
                tracing::warn!(
                    "runner: could not renew the claim on item {}: {}",
                    item.id,
                    with_causes(&e)
                );
            }
            if let Err(e) = self.renew_or_reinstate(item, phase, run_id, &statuses, now) {
                tracing::warn!(
                    "runner: could not renew item {}'s place for phase {phase}: {}",
                    item.id,
                    with_causes(&e)
                );
            }
        }
        true
    }

    /// Renew the runner's claim on `item`, also one whose lease ran out, or claim the item
    /// when it has none. Admission isn't asked: the phase's run `run_id` already goes. A
    /// claim that names no run gets `run_id`, so an attempt that ends it names the run.
    fn renew_or_claim(
        &self,
        item: &StoredItem,
        run_id: &str,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        let (queue, lease) = (&self.stores.queue, self.config.claim_lease);
        let claim = match &item.claim {
            Some(claim) => match queue.renew_claim(claim, lease, now)?.applied() {
                Some(claim) => claim,
                None => {
                    tracing::warn!("runner: item {}'s claim was gone when renewed", item.id);
                    return Ok(());
                }
            },
            None => {
                let claimed = queue.claim(&item.id, &self.claimant(), lease, now)?;
                if let Some(expired) = &claimed.expired {
                    self.notify(expired.events());
                }
                match claimed.outcome {
                    ClaimOutcome::Granted(claim) => {
                        tracing::info!(
                            "runner: item {} had no claim while run {run_id} goes; claimed it",
                            item.id
                        );
                        self.notify(vec![QueueEvent::ClaimStarted {
                            item: item.id,
                            claimant: claim.claimant.clone(),
                        }]);
                        claim
                    }
                    ClaimOutcome::Refused(refusal) => {
                        tracing::warn!(
                            "runner: item {} has no claim while run {run_id} goes, and can't be \
                             claimed: {refusal:?}",
                            item.id
                        );
                        return Ok(());
                    }
                }
            }
        };
        if claim.run_id.is_none() && queue.attach_run(&claim, run_id, now)?.is_stale() {
            tracing::warn!(
                "runner: item {}'s claim ended before run {run_id} was attached",
                item.id
            );
        }
        Ok(())
    }

    /// Renew the place `item` holds for its phase, or take one again, whatever the pool's
    /// capacity and line: the work already goes.
    ///
    /// In a phase that runs agents the run holds the place, so none is taken. Only a place
    /// the item still has because its run went missing before taking it over is renewed.
    fn renew_or_reinstate(
        &self,
        item: &StoredItem,
        phase: &PhaseName,
        run_id: &str,
        statuses: &[PoolStatus],
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        let def = self.phase_def(phase)?;
        let (pools, lease) = (&self.stores.pools, self.config.place_lease);
        if def.runs_agents {
            let Some(place) = phase_place(statuses, &item.id, phase) else {
                return Ok(());
            };
            if self.get_run(run_id)?.is_some() {
                return Ok(());
            }
            let renewed = pools.renew(&place, lease, now).map_err(pool_err)?;
            if renewed.is_stale() {
                tracing::warn!(
                    "runner: item {}'s place in pool {} was gone when renewed",
                    item.id,
                    place.pool
                );
            }
            return Ok(());
        }
        let (pool, held) = self.pool_and_place(item, &def, statuses)?;
        let holder = Holder::queue_item(item.id.to_string(), phase.as_str());
        pools
            .reinstate(&pool, &holder, lease, now)
            .map_err(pool_err)?;
        if held.is_none() {
            tracing::info!(
                "runner: item {} had no place in pool {pool} while run {run_id} goes; took one",
                item.id
            );
        }
        Ok(())
    }
}
