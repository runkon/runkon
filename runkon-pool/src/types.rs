//! The pool types every backend shares.

use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::PoolError;

/// The name of a pool, with an optional scope after the first `:`.
///
/// `agent`, `check` and `simulator` are plain names; `merge:conductor-ai/release/0.34.0`
/// is the `merge` pool scoped to one target branch. In a [`PoolSpec`] the key may also be
/// a pattern ending in `*`, such as `merge:*`, which sizes every concrete key it matches.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(transparent)]
pub struct PoolKey(String);

impl PoolKey {
    /// A key from its full text, such as `agent` or `merge:repo/main`.
    pub fn new(key: impl Into<String>) -> Self {
        Self(key.into())
    }

    /// The key `name:scope`.
    pub fn scoped(name: impl AsRef<str>, scope: impl AsRef<str>) -> Self {
        Self(format!("{}:{}", name.as_ref(), scope.as_ref()))
    }

    /// The key's full text.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The part before the first `:`, or the whole key when it has no scope.
    pub fn name(&self) -> &str {
        self.0
            .split_once(':')
            .map_or(self.0.as_str(), |(name, _)| name)
    }

    /// The part after the first `:`, or `None` when the key has no scope.
    pub fn scope(&self) -> Option<&str> {
        self.0.split_once(':').map(|(_, scope)| scope)
    }

    /// Whether the key is a pattern (ends in `*`) rather than a concrete key.
    pub fn is_pattern(&self) -> bool {
        self.0.ends_with('*')
    }

    /// Whether a size can be stored under this key: it isn't empty, and a `*` appears only
    /// at its end. Otherwise [`PoolError::InvalidSpec`].
    pub fn validate(&self) -> Result<(), PoolError> {
        let text = self.as_str();
        if text.is_empty() {
            return Err(PoolError::InvalidSpec("empty pool key".into()));
        }
        match text.find('*') {
            Some(i) if i + 1 != text.len() => Err(PoolError::InvalidSpec(format!(
                "{text}: `*` may appear only at the end of a pattern"
            ))),
            _ => Ok(()),
        }
    }

    /// Whether this key covers `other`: a pattern covers every key that starts with the
    /// text before its `*`, and a concrete key covers only itself.
    pub fn covers(&self, other: &PoolKey) -> bool {
        match self.0.strip_suffix('*') {
            Some(prefix) => other.0.starts_with(prefix),
            None => self == other,
        }
    }
}

impl fmt::Display for PoolKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for PoolKey {
    fn from(key: &str) -> Self {
        Self::new(key)
    }
}

impl From<String> for PoolKey {
    fn from(key: String) -> Self {
        Self::new(key)
    }
}

/// How many places a pool has.
///
/// `key` is a concrete key (`agent`) or a pattern ending in `*` (`merge:*`). A pattern
/// gives each concrete key it matches its own places: `merge:a` and `merge:b` each get
/// them all, not a share of them. An exact key beats any pattern, and among patterns the
/// longest wins. A size of 0 places is allowed: every `acquire` waits.
///
/// Specs are the defaults: each open records the specs it is given as the stored default
/// of each key or pattern (the last open wins), and never touches an override set live
/// with [`set_capacity`](crate::PoolStore::set_capacity), which wins over the default
/// until its time limit passes or [`reset_capacity`](crate::PoolStore::reset_capacity)
/// clears it.
///
/// A spec can instead make its pools [`unlimited`](Self::unlimited): every `acquire` is
/// granted at once and nobody waits, and the size can't be set live. An
/// [`external`](Self::external) pool is unlimited too, and holding one is a wait for an
/// outside source (CI checks, a network service), which the [`Place`] it grants says. An
/// open that records a key as unlimited clears its override.
///
/// Its JSON is `{"key", "capacity", "unlimited", "external"}`, the two flags optional:
/// reading resolves them as `external`, else `unlimited`, else `capacity` places, and
/// writing gives `capacity: 0` for an unlimited or external spec.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "PoolSpecJson", into = "PoolSpecJson")]
pub struct PoolSpec {
    /// A concrete key or a pattern ending in `*`.
    pub key: PoolKey,
    /// What the spec makes its pools: so many places each, unlimited or external.
    pub size: SpecCapacity,
}

impl PoolSpec {
    /// A spec for `key` with `places` places.
    pub fn new(key: impl Into<PoolKey>, places: u32) -> Self {
        Self {
            key: key.into(),
            size: SpecCapacity::Limited { places },
        }
    }

    /// The spec, making its pools unlimited. An external spec stays external, which is
    /// unlimited already.
    pub fn unlimited(mut self) -> Self {
        if self.size != SpecCapacity::External {
            self.size = SpecCapacity::Unlimited;
        }
        self
    }

    /// The spec, making its pools external, and so unlimited.
    pub fn external(mut self) -> Self {
        self.size = SpecCapacity::External;
        self
    }

    /// Whether the spec's pools are unlimited: it says so, or it is external.
    pub fn is_unlimited(&self) -> bool {
        self.size.is_unlimited()
    }
}

/// What a [`PoolSpec`] makes its pools.
///
/// Non-exhaustive: a later release may add a kind, so a `match` needs a wildcard arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SpecCapacity {
    /// Each matching pool has this many places. 0 is allowed: every `acquire` waits.
    Limited {
        /// The places of each matching pool.
        places: u32,
    },
    /// The matching pools have no limit: every holder gets a place at once.
    Unlimited,
    /// The matching pools have no limit, and holding one is a wait for an outside source.
    External,
}

impl SpecCapacity {
    /// Whether the pools have no limit: unlimited or external.
    pub fn is_unlimited(&self) -> bool {
        matches!(self, Self::Unlimited | Self::External)
    }

    /// Whether the pools are external.
    pub fn is_external(&self) -> bool {
        matches!(self, Self::External)
    }

    /// The places of each matching pool, or `None` when they have no limit.
    pub fn places(&self) -> Option<u32> {
        match self {
            Self::Limited { places } => Some(*places),
            Self::Unlimited | Self::External => None,
        }
    }
}

/// The JSON form of a [`PoolSpec`], which stays the one it had before the spec's size
/// became one value, so a spec a host keeps as JSON still reads.
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "utoipa", schema(as = PoolSpec))]
struct PoolSpecJson {
    /// A concrete key or a pattern ending in `*`.
    key: PoolKey,
    /// The number of places each matching pool has. Ignored for an unlimited pool, and
    /// written as 0 for one.
    capacity: u32,
    /// The matching pools have no limit: every holder gets a place at once.
    #[serde(default)]
    unlimited: bool,
    /// The matching pools are external: unlimited (whatever `unlimited` says), and holding
    /// one is a wait for an outside source.
    #[serde(default)]
    external: bool,
}

impl From<PoolSpecJson> for PoolSpec {
    fn from(json: PoolSpecJson) -> Self {
        let size = if json.external {
            SpecCapacity::External
        } else if json.unlimited {
            SpecCapacity::Unlimited
        } else {
            SpecCapacity::Limited {
                places: json.capacity,
            }
        };
        Self {
            key: json.key,
            size,
        }
    }
}

impl From<PoolSpec> for PoolSpecJson {
    fn from(spec: PoolSpec) -> Self {
        Self {
            key: spec.key,
            capacity: spec.size.places().unwrap_or(0),
            unlimited: spec.size.is_unlimited(),
            external: spec.size.is_external(),
        }
    }
}

#[cfg(feature = "utoipa")]
impl utoipa::PartialSchema for PoolSpec {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::schema::Schema> {
        <PoolSpecJson as utoipa::PartialSchema>::schema()
    }
}

#[cfg(feature = "utoipa")]
impl utoipa::ToSchema for PoolSpec {
    fn name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("PoolSpec")
    }

    fn schemas(
        schemas: &mut Vec<(
            String,
            utoipa::openapi::RefOr<utoipa::openapi::schema::Schema>,
        )>,
    ) {
        <PoolSpecJson as utoipa::ToSchema>::schemas(schemas);
    }
}

crate::__schema_twin! {
    required("default", "live");
    /// How big a pool is: so many places, no limit, external, or not configured.
    ///
    /// Its JSON is an object tagged by `kind`. A limited pool always has `default` and `live`,
    /// either of which may be `null`; the other kinds have no other fields:
    ///
    /// ```json
    /// { "kind": "limited", "places": 1, "default": 2, "live": { "places": 1, "until": null } }
    /// { "kind": "unlimited" }
    /// { "kind": "external" }
    /// { "kind": "not_configured" }
    /// ```
    ///
    /// A later release may add a kind. A client must accept a `kind` it doesn't know and show
    /// such a pool without a size (not as 0 places, and not as unlimited) rather than fail to
    /// read the list; in Rust, a `match` needs a wildcard arm.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "kind", rename_all = "snake_case")]
    #[non_exhaustive]
    pub enum PoolCapacity {
        /// The pool has so many places.
        Limited {
            /// The places in force: the live size's while one counts, else the default.
            places: u32,
            /// The default the configuration gives (the specs of the latest open that listed
            /// the key or pattern), or `None` when it gives none and only a live size sizes
            /// the pool.
            default: Option<u32>,
            /// The size set live with [`set_capacity`](crate::PoolStore::set_capacity), or
            /// `None` when none is set. One whose time limit has passed isn't reported.
            live: Option<LiveCapacity>,
        },
        /// The pool has no limit: every holder gets a place at once, and nobody waits.
        Unlimited,
        /// The pool has no limit, and holding a place is a wait for an outside source (CI
        /// checks, a network service).
        External,
        /// No key or pattern sizes the pool, so it has no places: it is listed because it has
        /// places or waiters left.
        NotConfigured,
    }
}

/// A size set live with [`set_capacity`](crate::PoolStore::set_capacity), while it counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct LiveCapacity {
    /// The places it sets.
    pub places: u32,
    /// When it stops counting, or `None` when it stays until it is reset.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub until: Option<DateTime<Utc>>,
}

impl PoolCapacity {
    /// How many holders the pool lets hold a place at once: the places when limited, 0
    /// when not configured, and `None` when it has no limit (unlimited or external).
    pub fn limit(&self) -> Option<u32> {
        match self {
            Self::Limited { places, .. } => Some(*places),
            Self::NotConfigured => Some(0),
            Self::Unlimited | Self::External => None,
        }
    }

    /// Whether the pool has no limit: unlimited or external.
    pub fn is_unlimited(&self) -> bool {
        matches!(self, Self::Unlimited | Self::External)
    }

    /// Whether the pool is external.
    pub fn is_external(&self) -> bool {
        matches!(self, Self::External)
    }

    /// The default the configuration gives a limited pool, or `None`.
    pub fn default(&self) -> Option<u32> {
        match self {
            Self::Limited { default, .. } => *default,
            _ => None,
        }
    }

    /// The size set live on a limited pool, or `None`.
    pub fn live(&self) -> Option<&LiveCapacity> {
        match self {
            Self::Limited { live, .. } => live.as_ref(),
            _ => None,
        }
    }

    /// Whether `taken` places fill the pool, so the next holder waits. Never for a pool
    /// with no limit.
    pub fn is_full(&self, taken: u32) -> bool {
        self.limit().is_some_and(|limit| limit <= taken)
    }
}

crate::__schema_twin! {
    /// Who holds or waits for a place.
    ///
    /// A holder's identity is its kind and id (`run` and `run_id`, `queue_item` and `item_id`,
    /// or `process` and its `id`). The step, phase or label is carried with it but is not part
    /// of the identity, so a run holds at most one place in a pool whichever step asks.
    ///
    /// A [`Process`](Self::Process) is a process outside any run or queue item, such as a
    /// script that wraps one command. It waits in line with the others, takes its place itself
    /// with [`acquire`](crate::PoolStore::acquire), and lives by its leases: the lease on its
    /// place, and while it waits the lease on its waiter row (see
    /// [`renew_wait`](crate::PoolStore::renew_wait)). The queue runner never grants, drops or
    /// ends it.
    ///
    /// A client must accept a `kind` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(tag = "kind", rename_all = "snake_case")]
    pub enum Holder {
        /// A workflow run, at one of its steps.
        Run {
            /// The run's id.
            run_id: String,
            /// The step that asked for the place, or that uses it now.
            step: String,
        },
        /// A queue item, in one of its phases.
        QueueItem {
            /// The queue item's id.
            item_id: String,
            /// The phase that asked for the place, or that uses it now.
            phase: String,
        },
        /// A process outside any run or queue item.
        Process {
            /// The process's id, chosen by the host (unique among live processes).
            id: String,
            /// A label to show for it, such as the command it runs. Not part of its identity.
            label: String,
        },
    }
}

impl Holder {
    /// A run holder.
    pub fn run(run_id: impl Into<String>, step: impl Into<String>) -> Self {
        Self::Run {
            run_id: run_id.into(),
            step: step.into(),
        }
    }

    /// A queue item holder.
    pub fn queue_item(item_id: impl Into<String>, phase: impl Into<String>) -> Self {
        Self::QueueItem {
            item_id: item_id.into(),
            phase: phase.into(),
        }
    }

    /// A process holder, for a process outside any run or queue item.
    pub fn process(id: impl Into<String>, label: impl Into<String>) -> Self {
        Self::Process {
            id: id.into(),
            label: label.into(),
        }
    }

    /// `"run"`, `"queue_item"` or `"process"`, as stored in `holder_kind`.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Run { .. } => "run",
            Self::QueueItem { .. } => "queue_item",
            Self::Process { .. } => "process",
        }
    }

    /// The run id, item id or process id, as stored in `holder_id`.
    pub fn id(&self) -> &str {
        match self {
            Self::Run { run_id, .. } => run_id,
            Self::QueueItem { item_id, .. } => item_id,
            Self::Process { id, .. } => id,
        }
    }

    /// The step, phase or label, as stored in `holder_part`.
    pub fn part(&self) -> &str {
        match self {
            Self::Run { step, .. } => step,
            Self::QueueItem { phase, .. } => phase,
            Self::Process { label, .. } => label,
        }
    }

    /// Whether the holder is a process outside any run.
    pub fn is_process(&self) -> bool {
        matches!(self, Self::Process { .. })
    }

    /// Whether `other` is the same holder (same kind and id), whatever its step, phase or
    /// label.
    pub fn same_as(&self, other: &Holder) -> bool {
        self.kind() == other.kind() && self.id() == other.id()
    }

    /// A holder from its stored columns, or `None` for an unknown kind.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn from_parts(kind: &str, id: String, part: String) -> Option<Self> {
        match kind {
            "run" => Some(Self::Run {
                run_id: id,
                step: part,
            }),
            "queue_item" => Some(Self::QueueItem {
                item_id: id,
                phase: part,
            }),
            "process" => Some(Self::Process { id, label: part }),
            _ => None,
        }
    }
}

/// A place a holder took in a pool.
///
/// `token` and `generation` fence it: [`renew`](crate::PoolStore::renew) and
/// [`release`](crate::PoolStore::release) change it only when both still match, so a
/// holder whose place was reaped and granted again can't touch the new one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct Place {
    /// The pool the place is in.
    pub pool: PoolKey,
    /// Who holds it, with the step or phase that uses it.
    pub holder: Holder,
    /// A ULID made by the crate on every grant.
    pub token: String,
    /// One more than the highest generation among the pool's places when it was granted.
    pub generation: u64,
    /// The lease runs out after this time; [`reap_expired`](crate::PoolStore::reap_expired)
    /// frees the place once `now` is past it.
    pub lease_until: DateTime<Utc>,
    /// When the holder got the place: the caller's `now` (truncated to whole microseconds)
    /// of the [`acquire`](crate::PoolStore::acquire),
    /// [`reinstate`](crate::PoolStore::reinstate) or
    /// [`transfer`](crate::PoolStore::transfer) that granted it. A renewal keeps it, and so
    /// does a `reinstate` of a place still held.
    ///
    /// Informational: no store reads the caller's copy, and only `token` and `generation`
    /// fence a place. It is the Unix epoch in a place read from JSON that a build without
    /// this field wrote, and never in one a store returns.
    #[serde(default)]
    pub granted_at: DateTime<Utc>,
    /// Whether the pool is external (see [`PoolSpec::external`]), from the specs in force
    /// when the store returned the place: holding it is a wait for an outside source.
    ///
    /// Informational, like `granted_at`: no store reads the caller's copy, and it isn't
    /// part of the fencing. `false` for a pool no spec matches any more.
    #[serde(default)]
    pub external: bool,
}

/// A holder waiting for a place.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct Waiter {
    /// Who waits, with the step or phase that asked.
    pub holder: Holder,
    /// Lower values are granted first.
    pub priority: i64,
    /// The caller's `now` when the holder first joined the waiters.
    pub waiting_since: DateTime<Utc>,
    /// When a process waiter's lease runs out: [`reap_expired`](crate::PoolStore::reap_expired)
    /// removes the waiter once `now` is past it, and
    /// [`renew_wait`](crate::PoolStore::renew_wait) extends it. Always set for a
    /// [`Holder::Process`], and `None` for runs and queue items, which wait until granted
    /// or cancelled.
    #[serde(default)]
    pub lease_until: Option<DateTime<Utc>>,
}

crate::__schema_twin! {
    /// One pool's size, places and waiters.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct PoolStatus {
        /// The concrete pool key.
        pub pool: PoolKey,
        /// The pool's size, from the key or pattern that sizes it:
        /// [`NotConfigured`](PoolCapacity::NotConfigured) when nothing does.
        pub size: PoolCapacity,
        /// The key or pattern that sizes the pool, whose live size or default is the size in
        /// force: the one to pass to [`set_capacity`](crate::PoolStore::set_capacity) or
        /// [`reset_capacity`](crate::PoolStore::reset_capacity) to change it. `None` when
        /// nothing matches the pool.
        ///
        /// An exact key beats a pattern whatever each of them has, so a pool whose exact key
        /// has only a default is sized by that default even when a matching pattern has an
        /// override. Among patterns the longest wins. This is the choice
        /// [`acquire`](crate::PoolStore::acquire) enforces.
        #[serde(default)]
        pub sized_by: Option<PoolKey>,
        /// The places taken, expired ones not yet reaped included, ordered by holder.
        pub places: Vec<Place>,
        /// The waiters, in grant order.
        pub waiters: Vec<Waiter>,
    }
}

/// The size stored for one key or pattern, as [`sizes`](crate::PoolStore::sizes) returns it,
/// whether or not a pool it sizes is in use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct PoolSize {
    /// The concrete key or the pattern the size is stored under.
    pub key: PoolKey,
    /// The size in force: a pattern gives each concrete key it sizes this size. Never
    /// [`NotConfigured`](PoolCapacity::NotConfigured).
    pub size: PoolCapacity,
}

impl PoolSize {
    /// The entry of `sizes` (from [`PoolStore::sizes`](crate::PoolStore::sizes)) that sizes
    /// `pool`, or `None` when none does.
    ///
    /// An entry with exactly that key wins, so a pattern finds its own entry. Otherwise a
    /// concrete key gets the longest pattern that covers it, the choice
    /// [`acquire`](crate::PoolStore::acquire) enforces and
    /// [`PoolStatus::sized_by`] names. A pattern that isn't stored itself has no size, also
    /// when another pattern covers it.
    pub fn sizing<'a>(sizes: &'a [PoolSize], pool: &PoolKey) -> Option<&'a PoolSize> {
        resolve_sizing(
            pool,
            sizes.iter().find(|s| s.key == *pool),
            sizes.iter().map(|s| (&s.key, s)),
        )
    }
}

/// The rule for which entry sizes `pool`: `exact`, the one stored under its own key, else
/// for a concrete key the one under the longest pattern that covers it. `entries` may
/// include concrete keys, which are passed over. Give only entries in force.
pub(crate) fn resolve_sizing<'a, T>(
    pool: &PoolKey,
    exact: Option<T>,
    entries: impl IntoIterator<Item = (&'a PoolKey, T)>,
) -> Option<T> {
    if exact.is_some() || pool.is_pattern() {
        return exact;
    }
    entries
        .into_iter()
        .filter(|(key, _)| key.is_pattern() && key.covers(pool))
        .max_by_key(|(key, _)| key.as_str().len())
        .map(|(_, entry)| entry)
}

/// The outcome of a fenced call: it was applied, or the caller's place is stale (its
/// token or generation no longer matches a current place) and nothing changed.
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fenced<T> {
    /// The call matched a current place and was applied.
    Applied(T),
    /// The place was released, reaped or granted again; nothing changed.
    Stale,
}

impl<T> Fenced<T> {
    /// Whether the call was applied.
    pub fn is_applied(&self) -> bool {
        matches!(self, Self::Applied(_))
    }

    /// Whether the caller's place was stale.
    pub fn is_stale(&self) -> bool {
        matches!(self, Self::Stale)
    }

    /// The applied value, or `None` when stale.
    pub fn applied(self) -> Option<T> {
        match self {
            Self::Applied(v) => Some(v),
            Self::Stale => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_name_and_scope() {
        let k = PoolKey::new("agent");
        assert_eq!(k.name(), "agent");
        assert_eq!(k.scope(), None);

        let k = PoolKey::scoped("merge", "conductor-ai/release/0.34.0");
        assert_eq!(k.as_str(), "merge:conductor-ai/release/0.34.0");
        assert_eq!(k.name(), "merge");
        assert_eq!(k.scope(), Some("conductor-ai/release/0.34.0"));
        assert_eq!(k.to_string(), "merge:conductor-ai/release/0.34.0");
    }

    #[test]
    fn key_pattern() {
        assert!(PoolKey::new("merge:*").is_pattern());
        assert!(!PoolKey::new("merge:a").is_pattern());
    }

    #[test]
    fn key_covers() {
        let pattern = PoolKey::new("merge:*");
        assert!(pattern.covers(&PoolKey::new("merge:a")));
        assert!(pattern.covers(&PoolKey::new("merge:")));
        assert!(!pattern.covers(&PoolKey::new("merge")));
        assert!(!pattern.covers(&PoolKey::new("agent:a")));

        let concrete = PoolKey::new("merge:a");
        assert!(concrete.covers(&concrete));
        assert!(!concrete.covers(&PoolKey::new("merge:ab")));
        assert!(!concrete.covers(&pattern));
    }

    #[test]
    fn holder_kind_id_part() {
        let h = Holder::run("r1", "build");
        assert_eq!((h.kind(), h.id(), h.part()), ("run", "r1", "build"));
        let h = Holder::queue_item("i1", "merge");
        assert_eq!((h.kind(), h.id(), h.part()), ("queue_item", "i1", "merge"));
        let h = Holder::process("p1", "ui tests");
        assert_eq!((h.kind(), h.id(), h.part()), ("process", "p1", "ui tests"));
        assert!(h.is_process() && !Holder::run("r1", "build").is_process());
    }

    #[test]
    fn holder_identity_ignores_part() {
        assert!(Holder::run("r1", "a").same_as(&Holder::run("r1", "b")));
        assert!(!Holder::run("r1", "a").same_as(&Holder::queue_item("r1", "a")));
        assert!(!Holder::run("r1", "a").same_as(&Holder::run("r2", "a")));
        assert!(Holder::process("p1", "a").same_as(&Holder::process("p1", "b")));
        assert!(!Holder::process("r1", "a").same_as(&Holder::run("r1", "a")));
    }

    #[test]
    fn holder_from_parts_round_trips() {
        for h in [
            Holder::run("r", "s"),
            Holder::queue_item("i", "p"),
            Holder::process("x", "label"),
        ] {
            let back = Holder::from_parts(h.kind(), h.id().into(), h.part().into());
            assert_eq!(back, Some(h));
        }
        assert_eq!(Holder::from_parts("other", "x".into(), "y".into()), None);
    }

    #[test]
    fn process_holder_json() {
        let h = Holder::process("p1", "ui tests");
        let json = serde_json::to_value(&h).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"kind": "process", "id": "p1", "label": "ui tests"})
        );
        assert_eq!(serde_json::from_value::<Holder>(json).unwrap(), h);
    }

    #[test]
    fn older_waiter_json_has_no_lease() {
        let w: Waiter = serde_json::from_str(
            r#"{"holder":{"kind":"run","run_id":"r","step":"s"},"priority":0,"waiting_since":"2026-01-01T00:00:00Z"}"#,
        )
        .unwrap();
        assert_eq!(w.lease_until, None);
    }

    #[test]
    fn sizing_finds_the_exact_key_then_the_longest_pattern() {
        let sizes = ["agent", "merge:*", "merge:main", "merge:repo/*"].map(|key| PoolSize {
            key: PoolKey::new(key),
            size: PoolCapacity::Limited {
                places: 1,
                default: Some(1),
                live: None,
            },
        });
        for (pool, expected) in [
            ("agent", Some("agent")),
            ("merge:main", Some("merge:main")),
            ("merge:a", Some("merge:*")),
            ("merge:repo/main", Some("merge:repo/*")),
            ("merge:*", Some("merge:*")),
            ("merge:repo/*", Some("merge:repo/*")),
            // A pattern that isn't stored has no size, though `merge:*` covers it.
            ("merge:sh*", None),
            ("agents", None),
            ("merg:a", None),
        ] {
            let found = PoolSize::sizing(&sizes, &PoolKey::new(pool));
            assert_eq!(found.map(|s| s.key.as_str()), expected, "{pool}");
        }
        assert_eq!(PoolSize::sizing(&[], &PoolKey::new("agent")), None);
    }

    #[test]
    fn external_implies_unlimited() {
        let spec = PoolSpec::new("ci", 0);
        assert!(!spec.is_unlimited());
        let unlimited = spec.clone().unlimited();
        assert!(unlimited.is_unlimited() && !unlimited.size.is_external());
        let external = spec.clone().external();
        assert!(external.is_unlimited() && external.size.is_external());
        assert_eq!(
            external.clone().unlimited(),
            external,
            "an external spec stays external"
        );
        let literal = PoolSpec {
            size: SpecCapacity::External,
            ..spec
        };
        assert!(literal.is_unlimited(), "external alone is unlimited too");
    }

    #[test]
    fn older_json_reads_as_limited() {
        let spec: PoolSpec = serde_json::from_str(r#"{"key":"agent","capacity":2}"#).unwrap();
        assert_eq!(spec, PoolSpec::new("agent", 2));
    }

    #[test]
    fn spec_json_keeps_its_form_for_each_kind() {
        use serde_json::json;
        for (spec, expected) in [
            (
                PoolSpec::new("agent", 2),
                json!({"key": "agent", "capacity": 2, "unlimited": false, "external": false}),
            ),
            (
                PoolSpec::new("net:*", 0).unlimited(),
                json!({"key": "net:*", "capacity": 0, "unlimited": true, "external": false}),
            ),
            (
                PoolSpec::new("ci", 0).external(),
                json!({"key": "ci", "capacity": 0, "unlimited": true, "external": true}),
            ),
        ] {
            let written = serde_json::to_value(&spec).unwrap();
            assert_eq!(written, expected);
            assert_eq!(serde_json::from_value::<PoolSpec>(written).unwrap(), spec);
        }
        let contradictory: PoolSpec =
            serde_json::from_str(r#"{"key":"ci","capacity":3,"external":true}"#).unwrap();
        assert_eq!(contradictory.size, SpecCapacity::External, "external wins");
        let unlimited: PoolSpec =
            serde_json::from_str(r#"{"key":"net","capacity":3,"unlimited":true}"#).unwrap();
        assert_eq!(unlimited.size, SpecCapacity::Unlimited);
    }

    fn until() -> DateTime<Utc> {
        use chrono::TimeZone;
        Utc.with_ymd_and_hms(2031, 1, 1, 12, 0, 0).unwrap()
    }

    #[test]
    fn capacity_json_for_each_kind() {
        use serde_json::json;
        let limited = |places, default, live| PoolCapacity::Limited {
            places,
            default,
            live,
        };
        let live = |places, until| Some(LiveCapacity { places, until });
        for (size, expected) in [
            (
                limited(1, Some(2), live(1, None)),
                json!({"kind": "limited", "places": 1, "default": 2,
                       "live": {"places": 1, "until": null}}),
            ),
            (
                limited(3, Some(2), live(3, Some(until()))),
                json!({"kind": "limited", "places": 3, "default": 2,
                       "live": {"places": 3, "until": "2031-01-01T12:00:00Z"}}),
            ),
            (
                limited(2, Some(2), None),
                json!({"kind": "limited", "places": 2, "default": 2, "live": null}),
            ),
            (
                limited(4, None, live(4, None)),
                json!({"kind": "limited", "places": 4, "default": null,
                       "live": {"places": 4, "until": null}}),
            ),
            (PoolCapacity::Unlimited, json!({"kind": "unlimited"})),
            (PoolCapacity::External, json!({"kind": "external"})),
            (
                PoolCapacity::NotConfigured,
                json!({"kind": "not_configured"}),
            ),
        ] {
            let written = serde_json::to_value(&size).unwrap();
            assert_eq!(written, expected);
            assert_eq!(
                serde_json::from_value::<PoolCapacity>(written).unwrap(),
                size
            );
        }
    }

    #[test]
    fn zero_places_not_configured_and_unlimited_are_three_values() {
        let zero = PoolCapacity::Limited {
            places: 0,
            default: Some(0),
            live: None,
        };
        let kinds = [
            zero.clone(),
            PoolCapacity::NotConfigured,
            PoolCapacity::Unlimited,
        ];
        let json: Vec<_> = kinds
            .iter()
            .map(|k| serde_json::to_value(k).unwrap())
            .collect();
        for i in 0..kinds.len() {
            for j in (i + 1)..kinds.len() {
                assert_ne!(kinds[i], kinds[j]);
                assert_ne!(json[i], json[j]);
            }
        }
        assert_eq!(zero.limit(), Some(0));
        assert_eq!(zero.default(), Some(0));
        assert_eq!(PoolCapacity::NotConfigured.limit(), Some(0));
        assert_eq!(PoolCapacity::NotConfigured.default(), None);
        assert_eq!(PoolCapacity::Unlimited.limit(), None);
        assert!(zero.is_full(0) && PoolCapacity::NotConfigured.is_full(0));
        assert!(!PoolCapacity::Unlimited.is_full(u32::MAX));
        assert!(!PoolCapacity::External.is_full(u32::MAX));
    }

    #[test]
    fn fenced_helpers() {
        assert!(Fenced::Applied(1).is_applied());
        assert!(Fenced::<u8>::Stale.is_stale());
        assert_eq!(Fenced::Applied(1).applied(), Some(1));
        assert_eq!(Fenced::<u8>::Stale.applied(), None);
    }
}
