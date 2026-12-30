//! Where [`QueueStore::reposition`](crate::QueueStore::reposition) and
//! [`QueueStore::enqueue_at`](crate::QueueStore::enqueue_at) put a block of items, and the
//! position arithmetic both backends share, so they can't drift.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::QueueError;
use crate::item::{ItemId, NewItem, StoredItem};
use crate::phase::PhaseName;

runkon_pool::__schema_twin! {
    /// Where a block of items goes in the queue.
    ///
    /// The block keeps the order it is given in, and every other item keeps its relative
    /// order. Order only decides which unclaimed item is lined up and granted next: moving a
    /// block ahead of a claimed or running item changes nothing for that item, which keeps
    /// its claim, its run and any pool place it holds.
    ///
    /// A client must accept a value it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Placement {
        /// Directly before this item.
        Before(ItemId),
        /// Directly after this item.
        After(ItemId),
        /// Ahead of every other item, started ones too. Position is also the priority for
        /// pool places, so the block takes the next free place ahead of an item that is
        /// halfway.
        First,
        /// Behind every other item (where [`QueueStore::enqueue`](crate::QueueStore::enqueue)
        /// puts an item with no position).
        Last,
        /// Directly ahead of the first item in the queue that hasn't started
        /// ([`QueueItem::has_started`](crate::QueueItem::has_started)), so ahead of every
        /// item that hasn't; [`Last`](Self::Last) when there is none. Build it with
        /// [`Phases::before_unstarted`](crate::Phases::before_unstarted).
        ///
        /// The store finds that item in the same atomic step as the write, so an item the
        /// runner claims meanwhile is seen either before its claim or after it. Started items
        /// ahead of that point stay ahead of the block. One that stands behind an unstarted
        /// item ends up behind the block.
        ///
        /// The item is found before the block is taken out: when it is one of the items
        /// placed, the block goes where it stood. A started item among the items placed moves
        /// with them.
        BeforeUnstarted {
            /// The phases that don't count as a start.
            preparatory: Vec<PhaseName>,
        },
    }
}

impl Placement {
    /// The item the caller named to put the block before or after, if any.
    pub fn anchor(&self) -> Option<ItemId> {
        match self {
            Placement::Before(id) | Placement::After(id) => Some(*id),
            Placement::First | Placement::Last | Placement::BeforeUnstarted { .. } => None,
        }
    }
}

/// A [`Placement`] worked out against the stored items: where the block goes among the items
/// that aren't in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Spot {
    /// Directly before this item.
    Before(ItemId),
    /// Directly after this item.
    After(ItemId),
    /// Ahead of every other item.
    First,
    /// Behind every other item.
    Last,
}

/// Where `place` puts `block`, given every stored item in list order, the block's own
/// included.
///
/// `first_unstarted` finds the first stored item that hasn't started, given the preparatory
/// phases. It is called only for [`Placement::BeforeUnstarted`], whose block goes before the
/// first item outside it that stands at or after that one.
fn spot(
    place: &Placement,
    order: &[(ItemId, i64)],
    block: &HashSet<ItemId>,
    first_unstarted: impl FnOnce(&[PhaseName]) -> Result<Option<ItemId>, QueueError>,
) -> Result<Spot, QueueError> {
    Ok(match place {
        Placement::Before(id) => Spot::Before(*id),
        Placement::After(id) => Spot::After(*id),
        Placement::First => Spot::First,
        Placement::Last => Spot::Last,
        Placement::BeforeUnstarted { preparatory } => match first_unstarted(preparatory)? {
            None => Spot::Last,
            Some(first) => order
                .iter()
                .map(|(id, _)| *id)
                .skip_while(|id| *id != first)
                .find(|id| !block.contains(id))
                .map_or(Spot::Last, Spot::Before),
        },
    })
}

/// The first item in `list`, which is in list order, that
/// [hasn't started](crate::QueueItem::has_started).
pub(crate) fn first_unstarted(
    list: &[StoredItem],
    preparatory: &[PhaseName],
    now: DateTime<Utc>,
) -> Option<ItemId> {
    list.iter()
        .find(|item| !item.has_started(preparatory, now))
        .map(|item| item.id)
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

/// The new position of every item once `block` is placed at `spot`.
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
    spot: &Spot,
) -> Result<Vec<(ItemId, i64)>, QueueError> {
    let slot = match spot {
        Spot::First => 0,
        Spot::Last => rest.len(),
        Spot::Before(anchor) | Spot::After(anchor) => {
            let index = rest
                .iter()
                .position(|(id, _)| id == anchor)
                .ok_or(QueueError::NotFound(*anchor))?;
            if matches!(spot, Spot::After(_)) {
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
/// changes, with its new position, in the new order. See [`spot`] for `first_unstarted`.
///
/// Errors: [`QueueError::InvalidPlacement`] for the block's shape (see [`check_block`]),
/// then [`QueueError::NotFound`] for an item or the anchor not stored, and those of
/// `first_unstarted`.
pub(crate) fn reposition_moves(
    stored: &[(ItemId, i64)],
    items: &[ItemId],
    place: &Placement,
    first_unstarted: impl FnOnce(&[PhaseName]) -> Result<Option<ItemId>, QueueError>,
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
    let spot = spot(place, &order, &moved, first_unstarted)?;
    let rest: Vec<(ItemId, i64)> = order
        .into_iter()
        .filter(|(id, _)| !moved.contains(id))
        .collect();
    Ok(place_block(&rest, &block, &spot)?
        .into_iter()
        .filter(|(id, position)| current.get(id) != Some(position))
        .collect())
}

/// The writes an [`enqueue_at`](crate::QueueStore::enqueue_at) of the new items `new` at
/// `place` makes, given every stored item as `(id, position)`: the stored items whose
/// position changes, and the position of each new item. None of `new` is stored. See
/// [`spot`] for `first_unstarted`.
///
/// Errors: [`QueueError::NotFound`] for an anchor not stored, and those of
/// `first_unstarted`.
fn enqueue_moves(
    stored: &[(ItemId, i64)],
    new: &[ItemId],
    place: &Placement,
    first_unstarted: impl FnOnce(&[PhaseName]) -> Result<Option<ItemId>, QueueError>,
) -> Result<EnqueueMoves, QueueError> {
    let rest = in_list_order(stored);
    // None of the block is stored, so there is nothing to pass over.
    let spot = spot(place, &rest, &HashSet::new(), first_unstarted)?;
    let current: HashMap<ItemId, i64> = rest.iter().copied().collect();
    let block: Vec<(ItemId, Option<i64>)> = new.iter().map(|id| (*id, None)).collect();
    let mut moves = EnqueueMoves::default();
    for (id, position) in place_block(&rest, &block, &spot)? {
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
    /// `first_unstarted` finds the first stored item that hasn't started, given the
    /// preparatory phases; it is called only for [`Placement::BeforeUnstarted`].
    ///
    /// Each item given is, in this order: the stored item with its id, the item that has
    /// its key (stored, or new earlier in the batch), or new. Only new items are placed.
    ///
    /// Errors: [`QueueError::InvalidPlacement`] for an id given twice or the anchor among
    /// the ids given, then [`QueueError::NotFound`] for an anchor not stored, and those of
    /// `first_unstarted`.
    pub(crate) fn plan(
        self,
        stored: &[(ItemId, i64)],
        mut open_keys: HashMap<String, ItemId>,
        place: &Placement,
        now: DateTime<Utc>,
        first_unstarted: impl FnOnce(&[PhaseName]) -> Result<Option<ItemId>, QueueError>,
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
        let moves = enqueue_moves(stored, &new_ids, place, first_unstarted)?;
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
        let placed = place_block(&rest, &new(&[v[3], v[2]]), &Spot::After(v[0])).unwrap();
        assert_eq!(placed, vec![(v[0], 0), (v[3], 1), (v[2], 2), (v[1], 10)]);
    }

    #[test]
    fn no_gap_renumbers_the_whole_queue() {
        let v = ids(4);
        let rest = [(v[0], 0), (v[1], 1)];
        let placed = place_block(&rest, &new(&[v[2], v[3]]), &Spot::Before(v[1])).unwrap();
        assert_eq!(placed, vec![(v[0], 0), (v[2], 1), (v[3], 2), (v[1], 3)]);
    }

    #[test]
    fn first_and_last_go_to_the_ends() {
        let v = ids(3);
        let rest = [(v[0], 0), (v[1], 1)];
        let first = place_block(&rest, &[(v[2], Some(5))], &Spot::First).unwrap();
        assert_eq!(first, vec![(v[2], 0), (v[0], 1), (v[1], 2)]);
        let last = place_block(&rest, &[(v[2], Some(-3))], &Spot::Last).unwrap();
        assert_eq!(last, vec![(v[0], 0), (v[1], 1), (v[2], 2)]);
        let rest = [(v[0], 4), (v[1], 5)];
        let first = place_block(&rest, &new(&[v[2]]), &Spot::First).unwrap();
        assert_eq!(first, vec![(v[2], 3), (v[0], 4), (v[1], 5)]);
    }

    #[test]
    fn a_block_already_in_its_slot_keeps_its_positions() {
        let v = ids(3);
        let rest = [(v[2], 9)];
        let block = [(v[0], Some(0)), (v[1], Some(4))];
        let placed = place_block(&rest, &block, &Spot::First).unwrap();
        assert_eq!(placed, vec![(v[0], 0), (v[1], 4), (v[2], 9)]);
        // In the other order it isn't in place, and is moved.
        let block = [(v[1], Some(4)), (v[0], Some(0))];
        let placed = place_block(&rest, &block, &Spot::First).unwrap();
        assert_eq!(placed, vec![(v[1], 7), (v[0], 8), (v[2], 9)]);
    }

    #[test]
    fn tied_neighbours_force_a_renumber() {
        let v = ids(3);
        let rest = [(v[0], 2), (v[1], 2)];
        let placed = place_block(&rest, &new(&[v[2]]), &Spot::After(v[0])).unwrap();
        assert_eq!(placed, vec![(v[0], 0), (v[2], 1), (v[1], 2)]);
    }

    #[test]
    fn overflow_and_negative_positions_force_a_renumber() {
        let v = ids(3);
        let rest = [(v[0], i64::MAX)];
        let placed = place_block(&rest, &new(&[v[1]]), &Spot::Last).unwrap();
        assert_eq!(placed, vec![(v[0], 0), (v[1], 1)]);
        let rest = [(v[0], 0), (v[1], 5)];
        let placed = place_block(&rest, &new(&[v[2]]), &Spot::First).unwrap();
        assert_eq!(placed, vec![(v[2], 0), (v[0], 1), (v[1], 2)]);
        let rest = [(v[0], -5)];
        let placed = place_block(&rest, &new(&[v[1]]), &Spot::Before(v[0])).unwrap();
        assert!(placed.iter().all(|(_, p)| *p >= 0), "{placed:?}");
        assert_eq!(placed, vec![(v[1], 0), (v[0], 1)]);
    }

    #[test]
    fn an_empty_queue_places_from_zero() {
        let v = ids(2);
        for place in [Spot::First, Spot::Last] {
            let placed = place_block(&[], &new(&v), &place).unwrap();
            assert_eq!(placed, vec![(v[0], 0), (v[1], 1)]);
        }
    }

    #[test]
    fn an_unknown_anchor_is_not_found() {
        let v = ids(2);
        let err = place_block(&[(v[0], 0)], &new(&[v[1]]), &Spot::Before(ItemId::new()));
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
                not_asked,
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
        let placed = place_block(&rest, &[], &Spot::After(v[0])).unwrap();
        assert_eq!(placed, rest.to_vec());
    }

    /// The lookup for a placement that must not ask for the first unstarted item.
    fn not_asked(_: &[PhaseName]) -> Result<Option<ItemId>, QueueError> {
        panic!("only `BeforeUnstarted` looks for the first unstarted item")
    }

    fn before_unstarted() -> Placement {
        Placement::BeforeUnstarted {
            preparatory: vec!["check".into()],
        }
    }

    /// The order after moving `block` in a queue of `v` at positions 0, 10, 20, …, whose
    /// first unstarted item is `first`, and how many items changed position.
    fn moved(v: &[ItemId], block: &[ItemId], first: Option<ItemId>) -> (Vec<ItemId>, usize) {
        let stored: Vec<(ItemId, i64)> = v.iter().copied().zip((0_i64..).step_by(10)).collect();
        let moves = reposition_moves(&stored, block, &before_unstarted(), |preparatory| {
            assert_eq!(preparatory, [PhaseName::new("check")]);
            Ok(first)
        })
        .unwrap();
        let mut after: HashMap<ItemId, i64> = stored.into_iter().collect();
        after.extend(moves.iter().copied());
        let after: Vec<(ItemId, i64)> = after.into_iter().collect();
        let order = in_list_order(&after).into_iter().map(|(id, _)| id);
        (order.collect(), moves.len())
    }

    #[test]
    fn before_unstarted_goes_ahead_of_the_first_unstarted_item() {
        let v = ids(4);
        let (a, b, c, d) = (v[0], v[1], v[2], v[3]);
        assert_eq!(moved(&v, &[d, c], Some(b)), (vec![a, d, c, b], 2));
        // No unstarted item: last.
        assert_eq!(moved(&v, &[b], None).0, vec![a, c, d, b]);
    }

    #[test]
    fn before_unstarted_keeps_the_slot_of_an_item_in_the_block() {
        let v = ids(3);
        let (a, b, c) = (v[0], v[1], v[2]);
        // `a` is the first unstarted item and stays where it is, ahead of `b`.
        assert_eq!(moved(&v, &[a], Some(a)), (vec![a, b, c], 0));
        assert_eq!(moved(&v, &[c, a], Some(a)).0, vec![c, a, b]);
        // The last item, with none behind it.
        assert_eq!(moved(&v, &[c], Some(c)), (vec![a, b, c], 0));
    }

    #[test]
    fn only_before_unstarted_looks_for_the_first_unstarted_item() {
        let v = ids(3);
        let stored = [(v[0], 0), (v[1], 1), (v[2], 2)];
        for place in [
            Placement::First,
            Placement::Last,
            Placement::Before(v[0]),
            Placement::After(v[0]),
        ] {
            assert!(reposition_moves(&stored, &[v[2]], &place, not_asked).is_ok());
        }
        // A refused block is refused before the look-up.
        let place = before_unstarted();
        assert!(matches!(
            reposition_moves(&stored, &[], &place, not_asked),
            Err(QueueError::InvalidPlacement(_))
        ));
        assert!(matches!(
            reposition_moves(&stored, &[ItemId::new()], &place, not_asked),
            Err(QueueError::NotFound(_))
        ));
        // Its error is passed on.
        assert!(matches!(
            reposition_moves(&stored, &[v[2]], &place, |_| Err(QueueError::backend(
                "down"
            ))),
            Err(QueueError::Backend { .. })
        ));
    }

    #[test]
    fn first_unstarted_is_the_first_in_the_list() {
        let now = crate::test_util::t0();
        let mut list: Vec<StoredItem> = (0..3)
            .map(|n| NewItem::new(serde_json::Value::Null, vec!["run".into()]).into_item(n, now))
            .collect();
        assert_eq!(first_unstarted(&list, &[], now), Some(list[0].id));
        list[0].close_as_done(now).unwrap();
        assert_eq!(first_unstarted(&list, &[], now), Some(list[1].id));
        assert_eq!(first_unstarted(&list[..1], &[], now), None);
    }

    #[test]
    fn placements_round_trip() {
        for place in [
            Placement::First,
            Placement::After(ItemId::new()),
            before_unstarted(),
        ] {
            let json = serde_json::to_string(&place).unwrap();
            assert_eq!(serde_json::from_str::<Placement>(&json).unwrap(), place);
        }
        assert_eq!(before_unstarted().anchor(), None);
    }
}
