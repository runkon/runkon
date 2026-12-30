//! [`PoolOps`]: list the pools, and set and reset their sizes.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use runkon_pool::{
    Holder, PoolCapacity, PoolError, PoolId, PoolKey, PoolSize, PoolStatus, PoolStore,
};
use serde::{Deserialize, Serialize};

use crate::error::{IdKind, OpError, Refusal, RefusalCode};

/// The host's words for a holder, or `None` for the default.
type LabelHook = dyn Fn(&Holder) -> Option<String> + Send + Sync;

/// What a person does with pools, over any [`PoolStore`].
///
/// It works from any process on the store: no runner has to be live. Each call blocks on the
/// store, so an async host runs it on a blocking thread.
///
/// Operations take a pool by the text of its [`PoolId`]. A caller that has a [`PoolKey`]
/// passes `key.id().as_str()`.
///
/// # Which pools are known
///
/// A pool is known when it is in use, when its key or pattern has a size in the store, or
/// when a stored pattern sizes it. So `merge:b` is known while `merge:*` is configured, also
/// when nothing merges. Anything else is refused as `unknown_pool`, which catches a typo such
/// as `merg:*`. It can't catch one a pattern covers: giving `merge:mian` a size of its own is
/// accepted, and that size stays until it is reset.
///
/// # Cost
///
/// The store has no read of a single pool. So [`get`](Self::get) reads every pool to answer
/// about one, and [`set_capacity`](Self::set_capacity) and
/// [`reset_capacity`](Self::reset_capacity) read every pool twice, before and after the
/// change. A host that polls should call [`list`](Self::list) once rather than `get` for
/// each pool. Each read of the pools is one [`PoolStore::status_and_sizes`] call, which the
/// SQLite and in-memory stores answer in one step that reads the sizes once.
///
/// # Several steps
///
/// Each store call is one atomic step, but a change makes several: it reads the pools and
/// their sizes, checks that the pool is known, writes, and reads again. A store that
/// doesn't override `status_and_sizes` reads the pools and the sizes in two steps.
/// Another process may change something in between. At worst, a size is set for a pool that
/// was just forgotten, or a view misses a change that the next call shows.
#[derive(Clone)]
pub struct PoolOps {
    store: Arc<dyn PoolStore>,
    label: Option<Arc<LabelHook>>,
    max_capacity: Option<u32>,
}

impl fmt::Debug for PoolOps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolOps")
            .field("has_labels", &self.label.is_some())
            .field("max_capacity", &self.max_capacity)
            .finish_non_exhaustive()
    }
}

impl PoolOps {
    /// Operations on `store`, with the default labels and no capacity limit.
    pub fn new(store: Arc<dyn PoolStore>) -> Self {
        Self {
            store,
            label: None,
            max_capacity: None,
        }
    }

    /// Label holders and waiters with `label`. Where it returns `None`, the label is the
    /// holder's kind and id, such as `run 01J…`, and for a process outside any run its own
    /// label (`process <id>` when that is empty).
    ///
    /// It is called for every holder and waiter in every view, after the store call has
    /// returned. So it must be quick: read the host's own data, never the network.
    #[must_use]
    pub fn with_labels(
        mut self,
        label: impl Fn(&Holder) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        self.label = Some(Arc::new(label));
        self
    }

    /// Refuse a capacity over `max` as `capacity_too_large`. `max` itself is allowed.
    /// Without this there is no limit.
    #[must_use]
    pub fn with_max_capacity(mut self, max: u32) -> Self {
        self.max_capacity = Some(max);
        self
    }

    /// Every pool in use, and every key and pattern with a size in the store, each once,
    /// ordered by key. So a pattern such as `merge:*` is listed also when nothing merges.
    ///
    /// Never refused.
    pub fn list(&self, now: DateTime<Utc>) -> Result<Vec<PoolView>, OpError> {
        let reading = self.read(now)?;
        let keys: BTreeSet<&PoolKey> = reading
            .pools
            .iter()
            .map(|status| &status.pool)
            .chain(reading.sizes.iter().map(|size| &size.key))
            .collect();
        Ok(keys
            .into_iter()
            .filter_map(|key| self.view(&reading, key))
            .collect())
    }

    /// One pool or pattern. A pool that isn't in use has no holders or waiters, and the size
    /// its key or pattern gives it. A pattern has its own size, and never holders or waiters:
    /// those are in the pools it sizes.
    ///
    /// Refusals: `invalid_pool_id`, `unknown_pool`.
    pub fn get(&self, pool: &str, now: DateTime<Utc>) -> Result<PoolView, OpError> {
        let key = parse(pool)?;
        self.view(&self.read(now)?, &key)
            .ok_or_else(|| unknown_pool(pool))
    }

    /// Give a pool or pattern `request.capacity` places, until `request.until` if given. It
    /// replaces an earlier override, its end time included.
    ///
    /// Lowering a capacity takes no place back at once: the result shows more holders than
    /// places until they leave, and a run over the capacity gives its place up at its next
    /// step. 0 holds the pool, so nobody gets a new place.
    ///
    /// A pattern's size applies to each pool it sizes, but not to one whose own key or longer
    /// pattern has a size. For a pool that a pattern sizes, this gives the pool a size of its
    /// own, which stays until it ends or is reset.
    ///
    /// Refusals, checked in this order: `invalid_pool_id`, `capacity_too_large`,
    /// `unknown_pool`, `invalid_until`, `pool_unlimited`. A key with a `*` that isn't last
    /// can't have a size, so it is `invalid_pool_id`. An unlimited pool, a pattern stored as
    /// unlimited and a pool an unlimited pattern sizes have no size to set, so they are
    /// `pool_unlimited`.
    pub fn set_capacity(
        &self,
        pool: &str,
        request: &SetCapacity,
        now: DateTime<Utc>,
    ) -> Result<CapacitySet, OpError> {
        let key = parse_sizable(pool)?;
        if let Some(max) = self.max_capacity.filter(|max| request.capacity > *max) {
            return Err(Refusal::new(
                RefusalCode::CapacityTooLarge,
                format!(
                    "a capacity of {} is over the limit of {max}",
                    request.capacity
                ),
            )
            .about(IdKind::Pool, pool)
            .into());
        }
        let before = self.read_known(&key, pool, now)?;
        self.store
            .set_capacity(&key, request.capacity, request.until, now)
            .map_err(|error| refused_or_failed(error, pool))?;
        Ok(CapacitySet {
            pools: self.changed(&key, &before, now)?,
        })
    }

    /// Clear the override of a pool or pattern, so its default applies again. A pool whose
    /// own key has no default goes back to the pattern that sizes it, if one does.
    ///
    /// Without an override it changes nothing and says so in
    /// [`had_override`](CapacityReset::had_override). That is also the answer for a pool sized
    /// by a pattern: reset the pattern, which [`PoolView::sized_by`] names.
    ///
    /// Refusals: `invalid_pool_id` (as for [`set_capacity`](Self::set_capacity)),
    /// `unknown_pool`, `pool_unlimited` (as for [`set_capacity`](Self::set_capacity)).
    pub fn reset_capacity(&self, pool: &str, now: DateTime<Utc>) -> Result<CapacityReset, OpError> {
        let key = parse_sizable(pool)?;
        let before = self.read_known(&key, pool, now)?;
        let had_override = self
            .store
            .reset_capacity(&key, now)
            .map_err(|error| refused_or_failed(error, pool))?;
        Ok(CapacityReset {
            pools: self.changed(&key, &before, now)?,
            had_override,
        })
    }

    fn read(&self, now: DateTime<Utc>) -> Result<Reading, OpError> {
        let (pools, sizes) = self.store.status_and_sizes(now).map_err(OpError::failed)?;
        Ok(Reading { pools, sizes })
    }

    /// The reading before a change to `key`, or `unknown_pool`.
    fn read_known(
        &self,
        key: &PoolKey,
        pool: &str,
        now: DateTime<Utc>,
    ) -> Result<Reading, OpError> {
        let reading = self.read(now)?;
        if reading.knows(key) {
            Ok(reading)
        } else {
            Err(unknown_pool(pool))
        }
    }

    /// The pools a change to `key` touched, as they are after it: `key` itself, if it is
    /// still known, then every other pool in use that it sizes now or sized `before`.
    fn changed(
        &self,
        key: &PoolKey,
        before: &Reading,
        now: DateTime<Utc>,
    ) -> Result<Vec<PoolView>, OpError> {
        let after = self.read(now)?;
        let sized_before: BTreeSet<&PoolKey> = before.sized_by(key).collect();
        let sized_after: BTreeSet<&PoolKey> = after.sized_by(key).collect();
        let others = after
            .pools
            .iter()
            .filter(|status| status.pool != *key)
            .filter(|status| {
                sized_before.contains(&status.pool) || sized_after.contains(&status.pool)
            })
            .map(|status| self.view_in_use(status));
        Ok(self.view(&after, key).into_iter().chain(others).collect())
    }

    /// The view of `key`, or `None` when it isn't known.
    fn view(&self, reading: &Reading, key: &PoolKey) -> Option<PoolView> {
        match reading.status_of(key) {
            Some(status) => Some(self.view_in_use(status)),
            None => PoolSize::sizing(&reading.sizes, key).map(|size| idle_view(key, size)),
        }
    }

    fn view_in_use(&self, status: &PoolStatus) -> PoolView {
        PoolView::new(
            &status.pool,
            status.size.clone(),
            status.sized_by.as_ref().map(PoolRef::to),
            status
                .places
                .iter()
                .map(|place| self.holder_view(&place.holder, place.granted_at))
                .collect(),
            status
                .waiters
                .iter()
                .map(|waiter| self.holder_view(&waiter.holder, waiter.waiting_since))
                .collect(),
        )
    }

    fn holder_view(&self, holder: &Holder, since: DateTime<Utc>) -> HolderView {
        let label = self.label.as_ref().and_then(|label| label(holder));
        HolderView {
            label: label.unwrap_or_else(|| default_label(holder)),
            holder: holder.clone(),
            since,
        }
    }
}

/// A holder's label when the host gives none: its kind and id, or a process's own label.
fn default_label(holder: &Holder) -> String {
    match holder {
        Holder::Process { label, .. } if !label.is_empty() => label.clone(),
        _ => format!("{} {}", holder.kind(), holder.id()),
    }
}

/// What the store said at one `now`.
struct Reading {
    /// The pools in use, and every concrete key with a size.
    pools: Vec<PoolStatus>,
    /// Every key and pattern with a size.
    sizes: Vec<PoolSize>,
}

impl Reading {
    fn status_of(&self, key: &PoolKey) -> Option<&PoolStatus> {
        self.pools.iter().find(|status| status.pool == *key)
    }

    fn knows(&self, key: &PoolKey) -> bool {
        self.status_of(key).is_some() || PoolSize::sizing(&self.sizes, key).is_some()
    }

    /// The pools whose size comes from `key`.
    fn sized_by<'a>(&'a self, key: &'a PoolKey) -> impl Iterator<Item = &'a PoolKey> {
        self.pools
            .iter()
            .filter(move |status| status.sized_by.as_ref() == Some(key))
            .map(|status| &status.pool)
    }
}

/// The view of a pattern, or of a pool that isn't in use, sized by `size`.
fn idle_view(key: &PoolKey, size: &PoolSize) -> PoolView {
    PoolView::new(
        key,
        size.size.clone(),
        Some(PoolRef::to(&size.key)),
        Vec::new(),
        Vec::new(),
    )
}

/// The key `pool` is the id of. The empty id is refused: no pool has it.
fn parse(pool: &str) -> Result<PoolKey, OpError> {
    match PoolId::parse(pool) {
        Ok(id) if !pool.is_empty() => Ok(id.key()),
        _ => Err(invalid_pool_id(pool, "it isn't the id of a pool")),
    }
}

/// [`parse`] for a change of size: also refuses a key that can't have one, before the pool
/// is looked for.
fn parse_sizable(pool: &str) -> Result<PoolKey, OpError> {
    let key = parse(pool)?;
    key.validate()
        .map_err(|error| refused_or_failed(error, pool))?;
    Ok(key)
}

fn invalid_pool_id(pool: &str, reason: &str) -> OpError {
    Refusal::new(
        RefusalCode::InvalidPoolId,
        format!("invalid pool id {pool:?}: {reason}"),
    )
    .about(IdKind::Pool, pool)
    .into()
}

fn unknown_pool(pool: &str) -> OpError {
    Refusal::new(
        RefusalCode::UnknownPool,
        format!("unknown pool {pool:?}: it is neither configured nor in use"),
    )
    .about(IdKind::Pool, pool)
    .into()
}

/// The store's refusal of a change to `pool` as ours, and any other error as a failure.
fn refused_or_failed(error: PoolError, pool: &str) -> OpError {
    match error {
        PoolError::InvalidUntil(reason) => Refusal::new(
            RefusalCode::InvalidUntil,
            format!("invalid end time: {reason}"),
        )
        .about(IdKind::Pool, pool)
        .into(),
        PoolError::InvalidSpec(reason) => invalid_pool_id(pool, &reason),
        error @ PoolError::Unlimited(_) => {
            Refusal::new(RefusalCode::PoolUnlimited, error.to_string())
                .about(IdKind::Pool, pool)
                .into()
        }
        other => OpError::failed(other),
    }
}

/// What [`PoolOps::set_capacity`] sets.
///
/// Unknown fields are refused when it is deserialized: a misspelled `until` would otherwise
/// set a size that never ends.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct SetCapacity {
    /// The number of places. 0 holds the pool.
    pub capacity: u32,
    /// When the size ends and the default applies again, or `None` for no end.
    #[serde(default)]
    pub until: Option<DateTime<Utc>>,
}

/// A pool, or a pattern that sizes pools, as a person sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct PoolView {
    /// The id to pass back to an operation. It fits in a URL path.
    pub id: PoolId,
    /// The key the host chose, such as `merge:shop/main`.
    pub key: PoolKey,
    /// Whether this is a pattern such as `merge:*`. Its size is what each pool it sizes
    /// gets, and it never has holders or waiters itself.
    pub is_pattern: bool,
    /// The pool's size, from the key or pattern in `sized_by`:
    ///
    /// - [`Limited`](PoolCapacity::Limited): its places (the size set live while one
    ///   counts, else the default), its default, and the size set live with its end. There
    ///   may be more holders than places.
    /// - [`Unlimited`](PoolCapacity::Unlimited): every holder gets a place at once, and
    ///   nobody waits. Its size can't be set.
    /// - [`External`](PoolCapacity::External): unlimited, and its holders wait on an outside
    ///   source, such as a pull request's checks. A host may label it "Waiting on outside
    ///   sources".
    /// - [`NotConfigured`](PoolCapacity::NotConfigured): nothing sizes the pool any more, so
    ///   it has no places.
    ///
    /// A client must accept a `kind` it doesn't know and show such a pool without a size.
    pub size: PoolCapacity,
    /// Deprecated, in the JSON only: `size`'s places, 0 when not configured, and `null`
    /// when unlimited or external. A later release removes it.
    #[cfg_attr(feature = "utoipa", schema(deprecated))]
    capacity: Option<u32>,
    /// Deprecated, in the JSON only: whether `size` is unlimited or external. A later
    /// release removes it.
    #[serde(default)]
    #[cfg_attr(feature = "utoipa", schema(deprecated))]
    unlimited: bool,
    /// Deprecated, in the JSON only: whether `size` is external. A later release removes
    /// it.
    #[serde(default)]
    #[cfg_attr(feature = "utoipa", schema(deprecated))]
    external: bool,
    /// Deprecated, in the JSON only: `size.default` of a limited pool. A later release
    /// removes it.
    #[cfg_attr(feature = "utoipa", schema(deprecated))]
    default_capacity: Option<u32>,
    /// Deprecated, in the JSON only: `size.live.places` of a limited pool. A later release
    /// removes it.
    #[cfg_attr(feature = "utoipa", schema(deprecated))]
    override_capacity: Option<u32>,
    /// Deprecated, in the JSON only: `size.live.until` of a limited pool. A later release
    /// removes it.
    #[cfg_attr(feature = "utoipa", schema(deprecated))]
    override_until: Option<DateTime<Utc>>,
    /// The key or pattern the size comes from: the one to set or reset to change it for
    /// every pool it sizes. A pattern names itself. `None` when nothing sizes the pool.
    pub sized_by: Option<PoolRef>,
    /// Who has a place, ordered by kind and id.
    pub holders: Vec<HolderView>,
    /// Who waits for a place, the next one first.
    pub waiters: Vec<HolderView>,
}

impl PoolView {
    /// The view of `key` with `size`, the deprecated JSON fields filled from it with the
    /// values they had before `size` replaced them.
    fn new(
        key: &PoolKey,
        size: PoolCapacity,
        sized_by: Option<PoolRef>,
        holders: Vec<HolderView>,
        waiters: Vec<HolderView>,
    ) -> Self {
        let live = size.live().copied();
        Self {
            id: key.id(),
            key: key.clone(),
            is_pattern: key.is_pattern(),
            capacity: size.limit(),
            unlimited: size.is_unlimited(),
            external: size.is_external(),
            default_capacity: size.default(),
            override_capacity: live.map(|l| l.places),
            override_until: live.and_then(|l| l.until),
            size,
            sized_by,
            holders,
            waiters,
        }
    }
}

/// A pool or pattern named by another view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct PoolRef {
    /// The id to pass to an operation.
    pub id: PoolId,
    /// The key.
    pub key: PoolKey,
}

impl PoolRef {
    fn to(key: &PoolKey) -> Self {
        Self {
            id: key.id(),
            key: key.clone(),
        }
    }
}

/// A holder of a place, or a waiter for one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct HolderView {
    /// The run, queue item or process outside any run (`kind: "process"`), with its step,
    /// phase or label.
    pub holder: Holder,
    /// The host's name for it, else its kind and id, or a process's own label.
    pub label: String,
    /// When it got its place, or when it began to wait. Renewing a place doesn't change it.
    pub since: DateTime<Utc>,
}

/// What [`PoolOps::set_capacity`] did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct CapacitySet {
    /// The pool or pattern that was set, then every other pool in use that it sizes or sized
    /// before, ordered by key. All as they are after the change.
    pub pools: Vec<PoolView>,
}

/// What [`PoolOps::reset_capacity`] did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct CapacityReset {
    /// As [`CapacitySet::pools`]. The pool or pattern that was reset is left out when nothing
    /// knows it any more: it had no default, isn't in use, and no pattern sizes it.
    pub pools: Vec<PoolView>,
    /// Whether there was an override to clear. `false` also when its end time had passed.
    pub had_override: bool,
}
