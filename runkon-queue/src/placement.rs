//! Where [`QueueStore::reposition`](crate::QueueStore::reposition) and
//! [`QueueStore::enqueue_at`](crate::QueueStore::enqueue_at) put a block of items, and the
//! position arithmetic both backends share, so they can't drift.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::QueueError;
use crate::item::{ItemId, NewItem, StoredItem};

/// Where a block of items goes in the queue.
///
/// The block keeps the order it is given in, and every other item keeps its relative
/// order. Order only decides which unclaimed item is lined up and granted next: moving a
/// block ahead of a claimed or running item changes nothing for that item, which keeps its
/// claim, its run and any pool place it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Placement {
    /// Directly before this item.
    Before(ItemId),
    /// Directly after this item.
    After(ItemId),
    /// Ahead of every other item.
    First,
    /// Behind every other item (where [`QueueStore::enqueue`](crate::QueueStore::enqueue)
    /// puts an item with no position).
    Last,
}

impl Placement {
    /// The item the block goes before or after, if any.
    pub fn anchor(&self) -> Option<ItemId> {
        match self {
            Placement::Before(id) | Placement::After(id) => Some(*id),
            Placement::First | Placement::Last => None,
        }
    }
}

/// Check the block's shape, which needs no store read: not empty (unless `allow_empty`),
/// no id twice, and the anchor not among the items.
///
/// Errors: [`QueueError::InvalidPlacement`].
pub(crate) fn check_block(
    items: &[ItemId],
    place: &Placement,
    allow_empty: bool,
) -> Result<(), QueueError> {
    if items.is_empty() && !allow_empty {
        return Err(QueueError::InvalidPlacement("no items to place".into()));
    }
    let mut seen = HashSet::with_capacity(items.len());
    for id in items {
        if !seen.insert(*id) {
            return Err(QueueError::InvalidPlacement(format!(
                "item {id} is given more than once"
            )));
        }
    }
    if let Some(anchor) = place.anchor() {
        if seen.contains(&anchor) {
            return Err(QueueError::InvalidPlacement(format!(
                "the anchor {anchor} is one of the items placed"
            )));
        }
    }
    Ok(())
}

/// The new position of every item once `block` is placed at `place`.
///
/// `rest` is every other item, as `(id, position)` in list order (position, then id).
/// `block` is the items placed, in the order wanted, each with its current position (`None`
/// for an item not stored yet). Returns every item, `rest` and `block`, as `(id, position)`
/// in the new order.
///
/// When the block already sits in its slot in the order given, its positions are kept.
/// Otherwise, when it fits strictly between its neighbours' positions, only the block
/// gets new positions; otherwise every item is renumbered `0, 1, 2, …` in the new order.
/// A block's new positions are never negative, and the rest keep their relative order.
///
/// Errors: [`QueueError::NotFound`] when the anchor isn't in `rest`.
pub(crate) fn place_block(
    rest: &[(ItemId, i64)],
    block: &[(ItemId, Option<i64>)],
    place: &Placement,
) -> Result<Vec<(ItemId, i64)>, QueueError> {
    let slot = match place {
        Placement::First => 0,
        Placement::Last => rest.len(),
        Placement::Before(anchor) | Placement::After(anchor) => {
            let index = rest
                .iter()
                .position(|(id, _)| id == anchor)
                .ok_or(QueueError::NotFound(*anchor))?;
            if matches!(place, Placement::After(_)) {
                index + 1
            } else {
                index
            }
        }
    };
    let before = slot
        .checked_sub(1)
        .and_then(|i| rest.get(i))
        .map(|(_, p)| *p);
    let after = rest.get(slot).map(|(_, p)| *p);

    let positions = kept(block, before, after)
        .or_else(|| gap(block.len(), before, after))
        .filter(|positions| positions.iter().all(|p| *p >= 0));

    Ok(match positions {
        Some(positions) => rest[..slot]
            .iter()
            .copied()
            .chain(block.iter().map(|(id, _)| *id).zip(positions))
            .chain(rest[slot..].iter().copied())
            .collect(),
        None => rest[..slot]
            .iter()
            .map(|(id, _)| *id)
            .chain(block.iter().map(|(id, _)| *id))
            .chain(rest[slot..].iter().map(|(id, _)| *id))
            .zip(0_i64..)
            .collect(),
    })
}

/// `stored`, every stored item as `(id, position)`, sorted into list order: position, then
/// id.
fn in_list_order(stored: &[(ItemId, i64)]) -> Vec<(ItemId, i64)> {
    let mut order = stored.to_vec();
    order.sort_by(|a, b| a.1.cmp(&b.1).then(a.0.cmp(&b.0)));
    order
}

/// The writes a [`reposition`](crate::QueueStore::reposition) of `items` to `place` makes,
/// given every stored item as `(id, position)` in any order: each item whose position
/// changes, with its new position, in the new order.
///
/// Errors: [`QueueError::InvalidPlacement`] for the block's shape (see [`check_block`]),
/// then [`QueueError::NotFound`] for an item or the anchor not stored.
pub(crate) fn reposition_moves(
    stored: &[(ItemId, i64)],
    items: &[ItemId],
    place: &Placement,
) -> Result<Vec<(ItemId, i64)>, QueueError> {
    check_block(items, place, false)?;
    let order = in_list_order(stored);
    let current: HashMap<ItemId, i64> = order.iter().copied().collect();
    let block = items
        .iter()
        .map(|id| {
            current
                .get(id)
                .map(|p| (*id, Some(*p)))
                .ok_or(QueueError::NotFound(*id))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let moved: HashSet<ItemId> = items.iter().copied().collect();
    let rest: Vec<(ItemId, i64)> = order
        .into_iter()
        .filter(|(id, _)| !moved.contains(id))
        .collect();
    Ok(place_block(&rest, &block, place)?
        .into_iter()
        .filter(|(id, position)| current.get(id) != Some(position))
        .collect())
}

/// The writes an [`enqueue_at`](crate::QueueStore::enqueue_at) of the new items `new` at
/// `place` makes, given every stored item as `(id, position)`: the stored items whose
/// position changes, and the position of each new item. None of `new` is stored.
///
/// Errors: [`QueueError::NotFound`] for an anchor not stored.
fn enqueue_moves(
    stored: &[(ItemId, i64)],
    new: &[ItemId],
    place: &Placement,
) -> Result<EnqueueMoves, QueueError> {
    let rest = in_list_order(stored);
    let current: HashMap<ItemId, i64> = rest.iter().copied().collect();
    let block: Vec<(ItemId, Option<i64>)> = new.iter().map(|id| (*id, None)).collect();
    let mut moves = EnqueueMoves::default();
    for (id, position) in place_block(&rest, &block, place)? {
        match current.get(&id) {
            None => {
                moves.new.insert(id, position);
            }
            Some(old) if *old != position => moves.moved.push((id, position)),
            Some(_) => {}
        }
    }
    Ok(moves)
}

/// The writes of an [`enqueue_at`](crate::QueueStore::enqueue_at).
#[derive(Debug, Default)]
struct EnqueueMoves {
    /// Stored items whose position changes, with the new position.
    moved: Vec<(ItemId, i64)>,
    /// The position of each new item.
    new: HashMap<ItemId, i64>,
}

/// A checked, non-empty batch for [`enqueue_at`](crate::QueueStore::enqueue_at), the part
/// both backends share: they only read the positions and the open keys, write the plan and
/// read back the plan's `ids`.
pub(crate) struct EnqueueBatch {
    items: Vec<NewItem<serde_json::Value>>,
}

impl EnqueueBatch {
    /// Validate `items`; `None` when there are none, so nothing is to be done.
    ///
    /// Errors: those of [`NewItem::validate`].
    pub(crate) fn new(items: Vec<NewItem<serde_json::Value>>) -> Result<Option<Self>, QueueError> {
        for item in &items {
            item.validate()?;
        }
        Ok((!items.is_empty()).then_some(Self { items }))
    }

    /// How many items were given. At least 1.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn size(&self) -> usize {
        self.items.len()
    }

    /// The unique keys the batch's items give, which may repeat.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn keys(&self) -> Vec<&str> {
        self.items
            .iter()
            .filter_map(|item| item.unique_key.as_deref())
            .collect()
    }

    /// The writes that place the batch at `place`, given every stored item as
    /// `(id, position)` and, for each of the batch's [`keys`](Self::keys) that a stored item
    /// which isn't done has, that item: the stored items that move, and the new items to insert.
    ///
    /// Each item given is, in this order: the stored item with its id, the item that has
    /// its key (stored, or new earlier in the batch), or new. Only new items are placed.
    ///
    /// Errors: [`QueueError::InvalidPlacement`] for an id given twice or the anchor among
    /// the ids given, then [`QueueError::NotFound`] for an anchor not stored.
    pub(crate) fn plan(
        self,
        stored: &[(ItemId, i64)],
        mut open_keys: HashMap<String, ItemId>,
        place: &Placement,
        now: DateTime<Utc>,
    ) -> Result<EnqueuePlan, QueueError> {
        let given: Vec<ItemId> = self.items.iter().map(|i| i.id).collect();
        check_block(&given, place, true)?;
        let known: HashSet<ItemId> = stored.iter().map(|(id, _)| *id).collect();
        let mut ids = Vec::with_capacity(given.len());
        let mut new = Vec::new();
        for item in self.items {
            if known.contains(&item.id) {
                ids.push(item.id);
                continue;
            }
            if let Some(key) = &item.unique_key {
                if let Some(holder) = open_keys.get(key) {
                    ids.push(*holder);
                    continue;
                }
                open_keys.insert(key.clone(), item.id);
            }
            ids.push(item.id);
            new.push(item);
        }

        let new_ids: Vec<ItemId> = new.iter().map(|i| i.id).collect();
        let moves = enqueue_moves(stored, &new_ids, place)?;
        let new = new
            .into_iter()
            .filter_map(|item| {
                let position = *moves.new.get(&item.id)?;
                Some(item.into_item(position, now))
            })
            .collect();
        Ok(EnqueuePlan {
            moved: moves.moved,
            new,
            ids,
        })
    }
}

/// What an [`EnqueueBatch`] writes, and the items it returns.
pub(crate) struct EnqueuePlan {
    /// Stored items whose position changes, with the new position.
    pub(crate) moved: Vec<(ItemId, i64)>,
    /// The items to insert.
    pub(crate) new: Vec<StoredItem>,
    /// The item each one given turned out to be, in the order given. An id may repeat.
    pub(crate) ids: Vec<ItemId>,
}

/// The block's current positions, when they already put it in its slot in the order given:
/// strictly increasing and strictly between its neighbours.
fn kept(
    block: &[(ItemId, Option<i64>)],
    before: Option<i64>,
    after: Option<i64>,
) -> Option<Vec<i64>> {
    let positions: Vec<i64> = block.iter().map(|(_, p)| *p).collect::<Option<_>>()?;
    let increasing = positions.windows(2).all(|w| w[0] < w[1]);
    let first = positions.first().copied();
    let last = positions.last().copied();
    let past_before = match (before, first) {
        (Some(b), Some(f)) => b < f,
        _ => true,
    };
    let short_of_after = match (after, last) {
        (Some(a), Some(l)) => l < a,
        _ => true,
    };
    (increasing && past_before && short_of_after).then_some(positions)
}

/// `k` consecutive positions strictly between `before` and `after`, when they fit without
/// overflowing: right after `before`, or right before `after` when the block goes first,
/// or from 0 in an empty queue.
fn gap(k: usize, before: Option<i64>, after: Option<i64>) -> Option<Vec<i64>> {
    let k = i64::try_from(k).ok()?;
    let start = match (before, after) {
        (Some(b), Some(a)) => {
            let start = b.checked_add(1)?;
            (b.checked_add(k)? < a).then_some(start)?
        }
        (Some(b), None) => b.checked_add(k).and_then(|_| b.checked_add(1))?,
        (None, Some(a)) => a.checked_sub(k)?,
        (None, None) => 0,
    };
    Some((0..k).map(|i| start + i).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(n: usize) -> Vec<ItemId> {
        let mut ids: Vec<ItemId> = (0..n).map(|_| ItemId::new()).collect();
        ids.sort();
        ids
    }

    fn new(block: &[ItemId]) -> Vec<(ItemId, Option<i64>)> {
        block.iter().map(|id| (*id, None)).collect()
    }

    #[test]
    fn check_block_refuses_empty_repeated_and_anchor_among_items() {
        let v = ids(2);
        let (a, b) = (v[0], v[1]);
        assert!(matches!(
            check_block(&[], &Placement::First, false),
            Err(QueueError::InvalidPlacement(_))
        ));
        assert!(check_block(&[], &Placement::First, true).is_ok());
        assert!(matches!(
            check_block(&[a, a], &Placement::Last, false),
            Err(QueueError::InvalidPlacement(_))
        ));
        assert!(matches!(
            check_block(&[a, b], &Placement::After(b), false),
            Err(QueueError::InvalidPlacement(_))
        ));
        assert!(check_block(&[a], &Placement::Before(b), false).is_ok());
    }

    #[test]
    fn a_block_that_fits_in_a_gap_moves_alone() {
        let v = ids(4);
        let rest = [(v[0], 0), (v[1], 10)];
        let placed = place_block(&rest, &new(&[v[3], v[2]]), &Placement::After(v[0])).unwrap();
        assert_eq!(placed, vec![(v[0], 0), (v[3], 1), (v[2], 2), (v[1], 10)]);
    }

    #[test]
    fn no_gap_renumbers_the_whole_queue() {
        let v = ids(4);
        let rest = [(v[0], 0), (v[1], 1)];
        let placed = place_block(&rest, &new(&[v[2], v[3]]), &Placement::Before(v[1])).unwrap();
        assert_eq!(placed, vec![(v[0], 0), (v[2], 1), (v[3], 2), (v[1], 3)]);
    }

    #[test]
    fn first_and_last_go_to_the_ends() {
        let v = ids(3);
        let rest = [(v[0], 0), (v[1], 1)];
        let first = place_block(&rest, &[(v[2], Some(5))], &Placement::First).unwrap();
        assert_eq!(first, vec![(v[2], 0), (v[0], 1), (v[1], 2)]);
        let last = place_block(&rest, &[(v[2], Some(-3))], &Placement::Last).unwrap();
        assert_eq!(last, vec![(v[0], 0), (v[1], 1), (v[2], 2)]);
        let rest = [(v[0], 4), (v[1], 5)];
        let first = place_block(&rest, &new(&[v[2]]), &Placement::First).unwrap();
        assert_eq!(first, vec![(v[2], 3), (v[0], 4), (v[1], 5)]);
    }

    #[test]
    fn a_block_already_in_its_slot_keeps_its_positions() {
        let v = ids(3);
        let rest = [(v[2], 9)];
        let block = [(v[0], Some(0)), (v[1], Some(4))];
        let placed = place_block(&rest, &block, &Placement::First).unwrap();
        assert_eq!(placed, vec![(v[0], 0), (v[1], 4), (v[2], 9)]);
        // In the other order it isn't in place, and is moved.
        let block = [(v[1], Some(4)), (v[0], Some(0))];
        let placed = place_block(&rest, &block, &Placement::First).unwrap();
        assert_eq!(placed, vec![(v[1], 7), (v[0], 8), (v[2], 9)]);
    }

    #[test]
    fn tied_neighbours_force_a_renumber() {
        let v = ids(3);
        let rest = [(v[0], 2), (v[1], 2)];
        let placed = place_block(&rest, &new(&[v[2]]), &Placement::After(v[0])).unwrap();
        assert_eq!(placed, vec![(v[0], 0), (v[2], 1), (v[1], 2)]);
    }

    #[test]
    fn overflow_and_negative_positions_force_a_renumber() {
        let v = ids(3);
        let rest = [(v[0], i64::MAX)];
        let placed = place_block(&rest, &new(&[v[1]]), &Placement::Last).unwrap();
        assert_eq!(placed, vec![(v[0], 0), (v[1], 1)]);
        let rest = [(v[0], 0), (v[1], 5)];
        let placed = place_block(&rest, &new(&[v[2]]), &Placement::First).unwrap();
        assert_eq!(placed, vec![(v[2], 0), (v[0], 1), (v[1], 2)]);
        let rest = [(v[0], -5)];
        let placed = place_block(&rest, &new(&[v[1]]), &Placement::Before(v[0])).unwrap();
        assert!(placed.iter().all(|(_, p)| *p >= 0), "{placed:?}");
        assert_eq!(placed, vec![(v[1], 0), (v[0], 1)]);
    }

    #[test]
    fn an_empty_queue_places_from_zero() {
        let v = ids(2);
        for place in [Placement::First, Placement::Last] {
            let placed = place_block(&[], &new(&v), &place).unwrap();
            assert_eq!(placed, vec![(v[0], 0), (v[1], 1)]);
        }
    }

    #[test]
    fn an_unknown_anchor_is_not_found() {
        let v = ids(2);
        let err = place_block(
            &[(v[0], 0)],
            &new(&[v[1]]),
            &Placement::Before(ItemId::new()),
        );
        assert!(matches!(err, Err(QueueError::NotFound(_))));
    }

    #[test]
    fn a_batch_resolves_ids_then_keys_and_places_only_new_items() {
        let v = ids(6);
        let new_item = |id: ItemId, key: Option<&str>| {
            let item = NewItem::new(serde_json::Value::Null, vec!["run".into()]).with_id(id);
            match key {
                Some(key) => item.with_unique_key(key),
                None => item,
            }
        };
        let stored = [(v[0], 0), (v[1], 1)];
        let keys = HashMap::from([("a".to_string(), v[0])]);
        let batch = EnqueueBatch::new(vec![
            new_item(v[1], Some("a")), // Its id is stored, which counts before its key.
            new_item(v[2], Some("a")), // The stored item has the key.
            new_item(v[3], Some("b")), // New.
            new_item(v[4], Some("b")), // The item before it has the key.
            new_item(v[5], None),      // New.
        ])
        .unwrap()
        .unwrap();
        // The anchor may be the item that has a key.
        let plan = batch
            .plan(
                &stored,
                keys,
                &Placement::After(v[0]),
                crate::test_util::t0(),
            )
            .unwrap();
        assert_eq!(plan.ids, vec![v[1], v[0], v[3], v[3], v[5]]);
        let new: Vec<(ItemId, i64)> = plan.new.iter().map(|i| (i.id, i.position)).collect();
        assert_eq!(new, vec![(v[3], 1), (v[5], 2)]);
        assert_eq!(plan.moved, vec![(v[1], 3)]);
    }

    #[test]
    fn an_empty_block_changes_nothing() {
        let v = ids(2);
        let rest = [(v[0], 3), (v[1], 3)];
        let placed = place_block(&rest, &[], &Placement::After(v[0])).unwrap();
        assert_eq!(placed, rest.to_vec());
    }
}
