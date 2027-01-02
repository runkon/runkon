//! Being-fixed marks in the runner: ending the marks that ran out.

use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;

use super::{with_causes, Runner};
use crate::host::QueueHost;
use crate::item::StoredItem;

impl<P, H> Runner<P, H>
where
    P: DeserializeOwned,
    H: QueueHost<P>,
{
    /// End the being-fixed mark of each parked item in `items` whose mark no longer counts
    /// at `now`, sending `queue.being_fixed_ended` after the write and replacing the item in
    /// `items`. The mark is checked again on the item's fresh copy, so one renewed
    /// meanwhile stays and nothing is written. Each failure is logged and leaves the mark.
    pub(super) fn end_run_out_marks(&self, items: &mut [StoredItem], now: DateTime<Utc>) {
        for item in items {
            if self.lease_lost() {
                return;
            }
            let ran_out = item
                .park
                .as_ref()
                .and_then(|park| park.being_fixed.as_ref())
                .is_some_and(|mark| !mark.counts_at(now));
            if !ran_out {
                continue;
            }
            let ended = self.update_item_if(item, now, |it| {
                Ok(it.end_run_out_mark(now).map(|event| vec![event]))
            });
            match ended {
                Ok(Some(stored)) => *item = stored,
                Ok(None) => {}
                Err(e) => tracing::warn!(
                    "runner: could not end parked item {}'s being-fixed mark that ran out: {}",
                    item.id,
                    with_causes(&e)
                ),
            }
        }
    }
}
