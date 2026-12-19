//! The step before a poll reaps: renew what the runner's own live items hold, or take it
//! again, so a gap in polling never costs an item its claim or place.

use chrono::{DateTime, Utc};
use runkon_pool::{Holder, PoolStatus};
use serde::de::DeserializeOwned;

use super::{item_place, live_phase, phase_place, pool_err, with_causes, Runner};
use crate::claim::ClaimOutcome;
use crate::error::QueueError;
use crate::host::QueueHost;
use crate::item::StoredItem;
use crate::phase::PhaseName;

/// What a poll may reap after [`renew_live`](Runner::renew_live). False where a live item
/// may hold something that wasn't renewed.
pub(super) struct Reapable {
    pub(super) claims: bool,
    pub(super) places: bool,
}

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
    /// What the caller may reap: no claims or places when the items or the pools can't be
    /// read, and not the kind a store failed to renew, since a live item may hold them.
    /// Other errors, such as an unknown phase, may never pass and hold nothing back.
    pub(super) fn renew_live(&self, now: DateTime<Utc>) -> Reapable {
        let mut reapable = Reapable {
            claims: true,
            places: true,
        };
        let unread = Reapable {
            claims: false,
            places: false,
        };
        let items = match self.stores.queue.list_open() {
            Ok(items) => items,
            Err(e) => {
                tracing::warn!("runner: could not list the queue: {e}");
                return unread;
            }
        };
        let claimant = self.claimant();
        let live: Vec<_> = items
            .iter()
            .filter(|item| item.claim.as_ref().is_none_or(|c| c.claimant == claimant))
            .filter_map(|item| Some((item, live_phase(item)?)))
            .collect();
        if live.is_empty() {
            return reapable;
        }
        let Some(statuses) = self.pool_statuses(now) else {
            return unread;
        };
        for (item, (phase, _, run_id)) in live {
            if let Err(e) = self.renew_or_claim(item, run_id, now) {
                reapable.claims &= !matches!(e, QueueError::Backend { .. });
                tracing::warn!(
                    "runner: could not renew the claim on item {}: {}",
                    item.id,
                    with_causes(&e)
                );
            }
            if let Err(e) = self.renew_or_reinstate(item, phase, run_id, &statuses, now) {
                reapable.places &= !matches!(e, QueueError::Backend { .. });
                tracing::warn!(
                    "runner: could not renew item {}'s place for phase {phase}: {}",
                    item.id,
                    with_causes(&e)
                );
            }
        }
        reapable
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
        let queue = &self.stores.queue;
        let claim = match &item.claim {
            Some(claim) => match self.renew_item_claim(claim, now)? {
                Some(claim) => claim,
                None => return Ok(()),
            },
            None => match self.take_claim(item.id, now)? {
                ClaimOutcome::Granted(claim) => {
                    tracing::info!(
                        "runner: item {} had no claim while run {run_id} goes; claimed it",
                        item.id
                    );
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
            },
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
    ///
    /// A run that gives its place back at gates may have none, and takes one itself before it
    /// works again, so its place is only renewed: taking one here would pass the pool's
    /// capacity by for a run that may wait behind another.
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
            return self.renew_item_place(&item.id, &place, now);
        }
        if let Some(pool) = item.gate_pool() {
            let Some(place) = item_place(statuses, pool, &item.id) else {
                return Ok(());
            };
            // Stale when the run gave it back since `statuses` was read.
            let renewed = pools.renew(&place, lease, now).map_err(pool_err)?;
            if renewed.is_stale() {
                tracing::debug!(
                    "runner: item {}'s place in pool {pool} was gone when renewed",
                    item.id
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
