//! Removing several items in one step, only when nothing happened to them since the caller
//! read them ([`QueueStore::remove_unchanged`](crate::QueueStore::remove_unchanged)), and
//! the check both backends share, so they can't drift.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::claim::{Claim, Claimant};
use crate::item::{truncate, ItemId, QueueItem};

/// An item and the revision the caller read it at.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct ItemRevision {
    /// The item.
    pub id: ItemId,
    /// Its [`revision`](QueueItem::revision) when the caller read it.
    pub revision: u64,
}

impl ItemRevision {
    /// `item` at the revision this copy of it has.
    pub fn of<P>(item: &QueueItem<P>) -> Self {
        Self {
            id: item.id,
            revision: item.revision,
        }
    }
}

runkon_pool::__schema_twin! {
    /// What a [`QueueStore::remove_unchanged`](crate::QueueStore::remove_unchanged) did.
    ///
    /// A client must accept a value it doesn't know.
    #[must_use]
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum RemoveOutcome {
        /// Every item given was removed.
        Removed,
        /// Nothing was removed, because of these items: every one that stood in the way, in
        /// the order given. Never empty.
        Blocked(Vec<RemoveBlock>),
    }
}

impl RemoveOutcome {
    /// Whether the items were removed.
    pub fn is_removed(&self) -> bool {
        matches!(self, Self::Removed)
    }

    /// The items that stood in the way; empty when the items were removed.
    pub fn blocks(&self) -> &[RemoveBlock] {
        match self {
            Self::Removed => &[],
            Self::Blocked(blocks) => blocks,
        }
    }
}

/// An item that stood in the way of a removal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct RemoveBlock {
    /// The item.
    pub item: ItemId,
    /// Why it stood in the way.
    pub why: RemoveBlocked,
}

runkon_pool::__schema_twin! {
    /// Why an item stood in the way of a removal. An item that is claimed and has changed too
    /// is reported as [`Claimed`](Self::Claimed).
    ///
    /// A client must accept a `blocked` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "blocked", rename_all = "snake_case")]
    #[non_exhaustive]
    pub enum RemoveBlocked {
        /// The item isn't stored: it was removed already, or never enqueued.
        Gone,
        /// The item was written since the caller read it.
        Changed {
            /// The stored revision.
            revision: u64,
        },
        /// The item has a claim whose lease still holds, so it may be in flight.
        Claimed {
            /// Who holds it.
            by: Claimant,
            /// Until when the lease holds.
            lease_until: DateTime<Utc>,
        },
    }
}

/// The items of `items` that stand in the way of removing them all at `now`, in the order
/// given; empty when they can all go. `stored` looks up an item in the store: its revision
/// and its claim, which is all the check needs.
///
/// Claims don't bump the revision, so the claim is checked as well as the revision.
pub(crate) fn remove_blocks<'a>(
    items: &[ItemRevision],
    now: DateTime<Utc>,
    stored: impl Fn(&ItemId) -> Option<(u64, Option<&'a Claim>)>,
) -> Vec<RemoveBlock> {
    // As claim_on does, so both agree on whether a lease still holds.
    let now = truncate(now);
    items
        .iter()
        .filter_map(|given| {
            let why = match stored(&given.id) {
                None => RemoveBlocked::Gone,
                Some((revision, claim)) => match claim {
                    Some(claim) if claim.is_live(now) => RemoveBlocked::Claimed {
                        by: claim.claimant.clone(),
                        lease_until: claim.lease_until,
                    },
                    _ if revision != given.revision => RemoveBlocked::Changed { revision },
                    _ => return None,
                },
            };
            Some(RemoveBlock {
                item: given.id,
                why,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::item::StoredItem;
    use crate::test_util::{claim_until, item, t0};
    use chrono::Duration;

    fn stored() -> StoredItem {
        item().encode().unwrap()
    }

    fn check(items: &[ItemRevision], now: DateTime<Utc>, all: &[StoredItem]) -> Vec<RemoveBlock> {
        remove_blocks(items, now, |id| {
            let item = all.iter().find(|i| i.id == *id)?;
            Some((item.revision, item.claim.as_ref()))
        })
    }

    #[test]
    fn unchanged_unclaimed_items_are_not_in_the_way() {
        let all = [stored(), stored()];
        let given = [ItemRevision::of(&all[1]), ItemRevision::of(&all[0])];
        assert!(check(&given, t0(), &all).is_empty());
        assert!(check(&[], t0(), &all).is_empty());
        // The same entry twice is harmless.
        assert!(check(&[given[0], given[0]], t0(), &all).is_empty());
    }

    #[test]
    fn every_item_in_the_way_is_named_in_the_order_given() {
        let mut claimed = stored();
        claimed.claim = Some(claim_until(&claimed, t0()));
        let changed = stored();
        let fine = stored();
        let gone = stored();
        let given = [
            ItemRevision::of(&gone),
            ItemRevision::of(&fine),
            ItemRevision {
                id: changed.id,
                revision: changed.revision + 1,
            },
            ItemRevision::of(&claimed),
        ];
        let blocks = check(
            &given,
            t0(),
            &[claimed.clone(), changed.clone(), fine.clone()],
        );
        let expected = vec![
            RemoveBlock {
                item: gone.id,
                why: RemoveBlocked::Gone,
            },
            RemoveBlock {
                item: changed.id,
                why: RemoveBlocked::Changed {
                    revision: changed.revision,
                },
            },
            RemoveBlock {
                item: claimed.id,
                why: RemoveBlocked::Claimed {
                    by: Claimant::agent("a"),
                    lease_until: t0(),
                },
            },
        ];
        assert_eq!(blocks, expected);
    }

    #[test]
    fn a_live_claim_is_reported_ahead_of_a_change() {
        let mut it = stored();
        it.claim = Some(claim_until(&it, t0()));
        let given = [ItemRevision {
            id: it.id,
            revision: it.revision + 1,
        }];
        let all = [it];
        let blocks = check(&given, t0(), &all);
        assert!(matches!(blocks[0].why, RemoveBlocked::Claimed { .. }));
        // Once the lease ran out, the change is what stands in the way.
        let blocks = check(&given, t0() + Duration::microseconds(1), &all);
        assert!(matches!(blocks[0].why, RemoveBlocked::Changed { .. }));
    }

    #[test]
    fn the_lease_is_compared_in_whole_microseconds() {
        let mut it = stored();
        it.claim = Some(claim_until(&it, t0()));
        let given = [ItemRevision::of(&it)];
        let all = [it];
        assert_eq!(
            check(&given, t0() + Duration::nanoseconds(999), &all).len(),
            1
        );
        assert!(check(&given, t0() + Duration::microseconds(1), &all).is_empty());
    }

    #[test]
    fn outcomes_round_trip() {
        let blocked = RemoveOutcome::Blocked(vec![RemoveBlock {
            item: ItemId::new(),
            why: RemoveBlocked::Claimed {
                by: Claimant::agent("a"),
                lease_until: t0(),
            },
        }]);
        assert!(!blocked.is_removed());
        assert_eq!(blocked.blocks().len(), 1);
        assert!(RemoveOutcome::Removed.is_removed());
        assert!(RemoveOutcome::Removed.blocks().is_empty());
        for outcome in [RemoveOutcome::Removed, blocked] {
            let json = serde_json::to_string(&outcome).unwrap();
            let back: RemoveOutcome = serde_json::from_str(&json).unwrap();
            assert_eq!(back, outcome);
        }
    }
}
