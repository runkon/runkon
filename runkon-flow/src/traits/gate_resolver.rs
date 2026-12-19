use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::dsl::{ApprovalMode, GateKind};
use crate::engine_error::EngineError;
use crate::traits::run_context::RunContext;

// ---------------------------------------------------------------------------
// Core types
// ---------------------------------------------------------------------------

/// Outcome of a single poll tick from a `GateResolver`.
#[derive(Debug)]
pub enum GatePoll {
    Approved(Option<String>),
    Rejected(String),
    Pending,
}

/// All gate configuration passed to `GateResolver::poll`.
pub struct GateParams {
    pub gate_name: String,
    pub prompt: Option<String>,
    pub min_approvals: u32,
    pub approval_mode: ApprovalMode,
    /// Resolved options map (StepRef already expanded by the dispatcher).
    pub options: HashMap<String, String>,
    /// The gate's time limit in seconds. `None` means the gate has no time limit
    /// (`timeout = none`, human gates only): it waits until it is answered, the run is
    /// cancelled, or its lease is lost. This is the whole limit, counted from when the gate
    /// began to wait, not what remains of it after a resume.
    pub timeout_secs: Option<u64>,
    /// When `Some`, names the identity this gate should resolve as.
    /// Resolver implementations use it to select harness-defined auth
    /// material — e.g. signing approval webhooks or posting gate prompts
    /// as a specific bot. Examples:
    ///
    /// - GitHub App installation name → `GH_TOKEN`
    /// - AWS service account ID → `AWS_ACCESS_KEY_ID` / related vars
    /// - Slack bot user ID → `SLACK_BOT_TOKEN`
    /// - Agent persona key → API key scoped to that persona
    ///
    /// Resolvers that don't model named identities ignore the field.
    pub as_identity: Option<String>,
    pub step_id: String,
}

// ---------------------------------------------------------------------------
// GateResolver trait
// ---------------------------------------------------------------------------

pub trait GateResolver: Send + Sync {
    /// The gate kind this resolver decides. A custom gate type is
    /// `GateKind::parse("my_gate")` (or `GateKind::Custom`).
    fn gate_kind(&self) -> GateKind;
    /// Decide a waiting gate. The engine calls this synchronously on the executor thread, so
    /// the gate's `timeout_secs` and run cancellation are not checked while a call is in
    /// flight. Implementations must bound their own I/O (for example, a timeout on any
    /// subprocess or network call) and return an error rather than block indefinitely. Any
    /// time a call spends blocked is an overshoot of the gate's timeout and of cancellation.
    fn poll(
        &self,
        run_id: &str,
        params: &GateParams,
        ctx: &dyn RunContext,
    ) -> Result<GatePoll, EngineError>;

    /// Minimum time between `poll` calls for one waiting gate. `None` (the default) uses
    /// `WorkflowExecConfig::poll_interval`.
    fn poll_interval(&self) -> Option<Duration> {
        None
    }
}

// ---------------------------------------------------------------------------
// GateResolverRegistry
// ---------------------------------------------------------------------------

/// Registry mapping gate kinds to `GateResolver` implementations.
///
/// Mirrors the pattern of `ItemProviderRegistry`. Used by `FlowEngine::validate()`
/// to check that every `gate <type>` node that uses a resolver (every kind but
/// [`GateKind::Quality`]) has a registered resolver before execution starts, and by the
/// gate executor, which polls the node's resolver while the gate waits.
pub struct GateResolverRegistry {
    resolvers: HashMap<GateKind, Arc<dyn GateResolver>>,
}

impl GateResolverRegistry {
    pub fn new() -> Self {
        Self {
            resolvers: HashMap::new(),
        }
    }

    /// Register a resolver. Its `gate_kind()` is the lookup key.
    pub fn register<R: GateResolver + 'static>(&mut self, resolver: R) {
        let kind = resolver.gate_kind();
        self.resolvers.insert(kind, Arc::new(resolver));
    }

    /// Returns `true` if a resolver is registered for `kind`.
    pub fn has_kind(&self, kind: &GateKind) -> bool {
        self.resolvers.contains_key(kind)
    }

    /// Returns the resolver registered for `kind`, if any.
    pub fn get(&self, kind: &GateKind) -> Option<Arc<dyn GateResolver>> {
        self.resolvers.get(kind).cloned()
    }

    /// Returns all registered gate kinds, sorted by their gate type string.
    pub fn registered_kinds(&self) -> Vec<GateKind> {
        let mut kinds: Vec<GateKind> = self.resolvers.keys().cloned().collect();
        kinds.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        kinds
    }
}

impl Default for GateResolverRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MockResolver {
        kind: GateKind,
    }

    impl GateResolver for MockResolver {
        fn gate_kind(&self) -> GateKind {
            self.kind.clone()
        }
        fn poll(
            &self,
            _run_id: &str,
            _params: &GateParams,
            _ctx: &dyn RunContext,
        ) -> Result<GatePoll, EngineError> {
            Ok(GatePoll::Approved(None))
        }
    }

    fn mock(kind: GateKind) -> MockResolver {
        MockResolver { kind }
    }

    #[test]
    fn register_and_has_kind_roundtrip() {
        let mut registry = GateResolverRegistry::new();
        registry.register(mock(GateKind::HumanApproval));
        assert!(registry.has_kind(&GateKind::HumanApproval));
        assert!(!registry.has_kind(&GateKind::PrChecks));
    }

    #[test]
    fn missing_kind_returns_false() {
        let registry = GateResolverRegistry::new();
        assert!(!registry.has_kind(&GateKind::parse("nonexistent")));
    }

    #[test]
    fn custom_kind_is_looked_up_by_name() {
        let mut registry = GateResolverRegistry::new();
        registry.register(mock(GateKind::parse("slack_reaction")));
        assert!(registry.has_kind(&GateKind::Custom("slack_reaction".to_string())));
        assert!(!registry.has_kind(&GateKind::Custom("other".to_string())));
    }

    #[test]
    fn registered_kinds_is_sorted() {
        let mut registry = GateResolverRegistry::new();
        registry.register(mock(GateKind::PrChecks));
        registry.register(mock(GateKind::HumanApproval));
        let kinds = registry.registered_kinds();
        assert_eq!(kinds, vec![GateKind::HumanApproval, GateKind::PrChecks]);
    }

    #[test]
    fn get_returns_registered_resolver_and_default_poll_interval() {
        let mut registry = GateResolverRegistry::new();
        registry.register(mock(GateKind::PrChecks));
        let r = registry.get(&GateKind::PrChecks).expect("registered");
        assert_eq!(r.gate_kind(), GateKind::PrChecks);
        assert_eq!(r.poll_interval(), None);
        assert!(registry.get(&GateKind::parse("other")).is_none());
    }

    #[test]
    fn default_registry_is_empty() {
        let registry = GateResolverRegistry::default();
        assert!(registry.registered_kinds().is_empty());
    }
}
