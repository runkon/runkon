use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::dsl::GateKind;
use crate::extensions::Extensions;
use crate::status::{WorkflowRunStatus, WorkflowStepStatus};

/// A step key is a `(name, iteration)` pair used for skip-set and step-map lookups.
#[allow(dead_code)]
pub(crate) type StepKey = (String, u32);

/// The name of a resource pool: runkon-pool's key, so the pool a run waits on
/// ([`WaitingOn::Resource`]), the pool it suspended on ([`RunSuspension`]) and the key a
/// host passes to a [`runkon_pool::PoolStore`] are one type. Serialized as a plain string.
pub use runkon_pool::PoolKey;

/// The key that says "no agent pool" in [`WorkflowExecConfig::agent_pool`]: agent `call`
/// steps and `parallel` blocks with no `resource` then take no place. It is the empty key,
/// which no pool can have.
///
/// ```
/// use runkon_flow::types::{PoolKey, WorkflowExecConfig, NO_AGENT_POOL};
///
/// let config = WorkflowExecConfig {
///     agent_pool: Some(PoolKey::new(NO_AGENT_POOL)),
///     ..WorkflowExecConfig::default()
/// };
/// # let _ = config;
/// ```
pub const NO_AGENT_POOL: &str = "";

/// A gate a run is waiting at.
///
/// `run_id` is the run that owns the gate, which is a descendant when the wait was
/// inherited from a child run. `gate_name` is the gate step's `step_name`, and `step_id`
/// the id of its step row, which identifies the gate ([`is_same_gate`](Self::is_same_gate)).
/// For a wait stored without a `step_id`, hosts find the row by `run_id` plus `step_name`
/// with status `waiting`: a run has at most one waiting row per gate, because a gate
/// resumed after a takeover reuses its waiting row, and a cancelled run settles its waiting
/// rows as `failed`.
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GateWait {
    /// The run that owns the gate.
    pub run_id: String,
    /// The id of the gate's step row, in the run `run_id`. `None` only in a value stored
    /// before this field existed.
    #[serde(default)]
    pub step_id: Option<String>,
    pub gate_name: String,
    pub kind: GateKind,
    pub prompt: Option<String>,
    #[serde(default)]
    pub options: Vec<String>,
    /// For a `pr_approval` gate, the approvals it needs.
    #[serde(default)]
    pub approvals_needed: Option<u32>,
    /// When the wait began, as an RFC 3339 UTC timestamp. Orders equal waits.
    #[serde(default)]
    pub since: String,
}

impl GateWait {
    /// Whether both are waits at the same gate, by the id of its step row. A later round of
    /// a step has its own row, so it is another gate; an engine that takes the run over
    /// reuses the row, so it waits at the same gate. When either has no `step_id`, the run,
    /// the gate's name and `since` are compared instead.
    pub fn is_same_gate(&self, other: &Self) -> bool {
        match (&self.step_id, &other.step_id) {
            (Some(a), Some(b)) => a == b,
            _ => {
                self.run_id == other.run_id
                    && self.gate_name == other.gate_name
                    && self.since == other.since
            }
        }
    }

    /// The wait of a gate from its `waiting` step row, as a run's own gate wait is rebuilt
    /// when a child's wait no longer hides it. `None` for a row without a `gate_type`.
    /// A `pr_approval` row does not store its approvals, so `approvals_needed` is `None`.
    /// A row without `started_at` takes `fallback_since` (the run's start). Malformed
    /// `gate_options` are logged and read as no options.
    pub(crate) fn from_waiting_gate_row(
        step: &WorkflowRunStep,
        fallback_since: &str,
    ) -> Option<Self> {
        let kind = step.gate_kind()?;
        let options = step
            .gate_options
            .as_deref()
            .map(|json| gate_option_values(json, step))
            .unwrap_or_default();
        Some(Self {
            run_id: step.workflow_run_id.clone(),
            step_id: Some(step.id.clone()),
            gate_name: step.step_name.clone(),
            kind,
            prompt: step.gate_prompt.clone(),
            options,
            approvals_needed: None,
            since: step
                .started_at
                .clone()
                .unwrap_or_else(|| fallback_since.to_string()),
        })
    }

    /// The waits of a run's own `waiting` gate rows, as `Person` or `Automatic` waits.
    pub(crate) fn waits_from_rows<'a>(
        steps: impl IntoIterator<Item = &'a WorkflowRunStep>,
        fallback_since: &str,
    ) -> Vec<WaitingOn> {
        steps
            .into_iter()
            .filter_map(|s| Self::from_waiting_gate_row(s, fallback_since))
            .map(WaitingOn::for_gate)
            .collect()
    }
}

/// The `value` of each option in a stored `gate_options` JSON array. A malformed array or
/// an option without a string `value` is logged with the run and step, and skipped.
fn gate_option_values(json: &str, step: &WorkflowRunStep) -> Vec<String> {
    let opts = match serde_json::from_str::<Vec<serde_json::Value>>(json) {
        Ok(opts) => opts,
        Err(e) => {
            tracing::warn!(
                run_id = %step.workflow_run_id,
                step = %step.step_name,
                "Malformed gate_options JSON on a waiting gate step: {e}"
            );
            return Vec::new();
        }
    };
    opts.iter()
        .filter_map(|o| {
            let value = o["value"].as_str().map(String::from);
            if value.is_none() {
                tracing::warn!(
                    run_id = %step.workflow_run_id,
                    step = %step.step_name,
                    "Gate option without a string `value` skipped"
                );
            }
            value
        })
        .collect()
}

runkon_pool::__schema_twin! {
    /// What a run in `Waiting` status waits for.
    ///
    /// - `Person`: a person answers a gate (human gates and custom resolver gates).
    /// - `Automatic`: a resolver decides a gate on its own (`pr_approval`, `pr_checks`).
    /// - `Resource`: the run waits for a place in a resource pool.
    /// - `Paused`: a person paused the run tree ([`PauseRequest`]); it goes on only when
    ///   resumed. The gate a paused run waited at keeps its waiting step row and can still be
    ///   answered.
    ///
    /// A child run's wait also shows on every ancestor in the same store, so `run_id` names
    /// the run that is actually waiting. `since` is an RFC 3339 UTC timestamp.
    ///
    /// Values stored by earlier versions (the removed `BlockedOn`) read through
    /// [`WaitingOn::from_stored_json`]: human gates and custom gates as `Person`, PR gates as
    /// `Automatic`, with an empty `run_id` and `since` that the backends fill from the run row.
    ///
    /// A client must accept a `type` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    pub enum WaitingOn {
        Person(GateWait),
        Automatic(GateWait),
        Resource {
            /// The run that waits for the pool.
            run_id: String,
            pool: PoolKey,
            /// The step that waits.
            step: String,
            /// When the wait began, as an RFC 3339 UTC timestamp.
            #[serde(default)]
            since: String,
        },
        /// The run tree was paused at a step boundary, at a gate or while it waited for a
        /// pool place.
        Paused {
            /// The run where the pause took effect: a descendant when a child run paused.
            run_id: String,
            /// Who asked for the pause.
            by: String,
            /// Why, when they said.
            #[serde(default)]
            reason: Option<String>,
            /// The step the run paused before: it runs, or its gate waits again, on resume.
            step: String,
            /// When the pause took effect, as an RFC 3339 UTC timestamp.
            #[serde(default)]
            since: String,
        },
    }
}

impl WaitingOn {
    /// The wait for a gate: `Person` or `Automatic` by the gate's kind.
    pub fn for_gate(wait: GateWait) -> Self {
        if wait.kind.waits_on_person() {
            Self::Person(wait)
        } else {
            Self::Automatic(wait)
        }
    }

    /// The run that is actually waiting.
    pub fn run_id(&self) -> &str {
        match self {
            Self::Person(w) | Self::Automatic(w) => &w.run_id,
            Self::Resource { run_id, .. } | Self::Paused { run_id, .. } => run_id,
        }
    }

    /// When the wait began (RFC 3339 UTC).
    pub fn since(&self) -> &str {
        match self {
            Self::Person(w) | Self::Automatic(w) => &w.since,
            Self::Resource { since, .. } | Self::Paused { since, .. } => since,
        }
    }

    pub fn is_person(&self) -> bool {
        matches!(self, Self::Person(_))
    }

    /// Whether the run tree is paused.
    pub fn is_paused(&self) -> bool {
        matches!(self, Self::Paused { .. })
    }

    /// The wait an ancestor shows when several descendants wait: a `Paused` wait over any
    /// other, then a `Person` wait over an `Automatic` or `Resource` one, then the earliest
    /// `since`, then the lowest `run_id`.
    pub fn most_pressing<'a>(waits: impl IntoIterator<Item = &'a WaitingOn>) -> Option<&'a Self> {
        fn rank(w: &WaitingOn) -> u8 {
            match w {
                WaitingOn::Paused { .. } => 0,
                WaitingOn::Person(_) => 1,
                _ => 2,
            }
        }
        waits
            .into_iter()
            .min_by(|a, b| (rank(a), a.since(), a.run_id()).cmp(&(rank(b), b.since(), b.run_id())))
    }

    /// Fill an empty `run_id` and `since`, as a value stored before they existed reads.
    #[cfg_attr(not(any(test, feature = "sqlite")), allow(dead_code))]
    pub(crate) fn fill_missing(&mut self, run_id: &str, since: &str) {
        let (id, at) = match self {
            Self::Person(w) | Self::Automatic(w) => (&mut w.run_id, &mut w.since),
            Self::Resource { run_id, since, .. } | Self::Paused { run_id, since, .. } => {
                (run_id, since)
            }
        };
        if id.is_empty() {
            *id = run_id.to_string();
        }
        if at.is_empty() {
            *at = since.to_string();
        }
    }
}

/// The removed `BlockedOn`, as values stored before `WaitingOn` read.
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum LegacyBlockedOn {
    HumanApproval {
        gate_name: String,
        prompt: Option<String>,
        #[serde(default)]
        options: Vec<String>,
    },
    HumanReview {
        gate_name: String,
        prompt: Option<String>,
        #[serde(default)]
        options: Vec<String>,
    },
    PrApproval {
        gate_name: String,
        approvals_needed: u32,
    },
    PrChecks {
        gate_name: String,
    },
    Gate {
        gate_name: String,
        gate_type: String,
        prompt: Option<String>,
        #[serde(default)]
        options: Vec<String>,
    },
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StoredWaitingOn {
    Current(WaitingOn),
    Legacy(LegacyBlockedOn),
}

impl From<LegacyBlockedOn> for WaitingOn {
    fn from(b: LegacyBlockedOn) -> Self {
        let wait = |gate_name, kind, prompt, options, approvals_needed| GateWait {
            run_id: String::new(),
            step_id: None,
            gate_name,
            kind,
            prompt,
            options,
            approvals_needed,
            since: String::new(),
        };
        match b {
            LegacyBlockedOn::HumanApproval {
                gate_name,
                prompt,
                options,
            } => Self::Person(wait(
                gate_name,
                GateKind::HumanApproval,
                prompt,
                options,
                None,
            )),
            LegacyBlockedOn::HumanReview {
                gate_name,
                prompt,
                options,
            } => Self::Person(wait(
                gate_name,
                GateKind::HumanReview,
                prompt,
                options,
                None,
            )),
            LegacyBlockedOn::PrApproval {
                gate_name,
                approvals_needed,
            } => Self::Automatic(wait(
                gate_name,
                GateKind::PrApproval,
                None,
                Vec::new(),
                Some(approvals_needed),
            )),
            LegacyBlockedOn::PrChecks { gate_name } => {
                Self::Automatic(wait(gate_name, GateKind::PrChecks, None, Vec::new(), None))
            }
            // Old `Gate` values were custom resolver gates; parsing also normalises one
            // whose type was a known name.
            LegacyBlockedOn::Gate {
                gate_name,
                gate_type,
                prompt,
                options,
            } => Self::for_gate(wait(
                gate_name,
                GateKind::parse(&gate_type),
                prompt,
                options,
                None,
            )),
        }
    }
}

impl WaitingOn {
    /// Read a stored `blocked_on` value: the current shape, or one written before
    /// `WaitingOn` existed (the removed `BlockedOn`), which reads as the matching
    /// `Person` or `Automatic` case with an empty `run_id` and `since`.
    pub fn from_stored_json(json: &str) -> Result<Self, serde_json::Error> {
        Ok(match serde_json::from_str::<StoredWaitingOn>(json)? {
            StoredWaitingOn::Current(w) => w,
            StoredWaitingOn::Legacy(b) => b.into(),
        })
    }
}

runkon_pool::__schema_twin! {
    /// A workflow run record from the database.
    #[derive(Debug, Clone, Serialize)]
    pub struct WorkflowRun {
        pub id: String,
        pub workflow_name: String,
        pub parent_run_id: String,
        pub status: WorkflowRunStatus,
        pub dry_run: bool,
        pub trigger: String,
        pub started_at: String,
        pub ended_at: Option<String>,
        pub result_summary: Option<String>,
        /// Why the run failed, or, for a [`WorkflowRunStatus::Stopped`] run, the reason it
        /// stopped.
        ///
        /// [`WorkflowRunStatus::Stopped`]: crate::status::WorkflowRunStatus::Stopped
        pub error: Option<String>,
        pub definition_snapshot: Option<String>,
        pub inputs: HashMap<String, String>,
        pub parent_workflow_run_id: Option<String>,
        pub iteration: i64,
        /// What the run waits for while `Waiting`: its own gate, or a descendant's wait.
        /// Stored in the `blocked_on` column.
        pub waiting_on: Option<WaitingOn>,
        pub workflow_title: Option<String>,
        pub total_duration_ms: Option<i64>,
        pub dismissed: bool,
        /// The pause asked for this run's tree, on the root run only: there from the request
        /// until the resume, or until the run ends. A request whose run is not `waiting` on
        /// [`WaitingOn::Paused`] has not taken effect yet.
        #[serde(default)]
        pub pause: Option<PauseRequest>,
        #[serde(skip)]
        pub extensions: Extensions,
        #[serde(skip)]
        pub owner_token: Option<String>,
        #[serde(skip)]
        pub lease_until: Option<String>,
        #[serde(skip)]
        pub generation: i64,
    }
}

/// A pause asked for a run tree, stored on its root run
/// ([`RunStore::request_pause`](crate::traits::persistence::RunStore::request_pause)).
/// The engine reads it at each step boundary and pauses the tree there.
///
/// Its OpenAPI schema is named `RunPauseRequest`, apart from the queue's pause request.
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "utoipa", schema(as = RunPauseRequest))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PauseRequest {
    /// Who asked for the pause.
    pub by: String,
    /// Why, when they said.
    #[serde(default)]
    pub reason: Option<String>,
    /// When it was asked, as an RFC 3339 UTC timestamp.
    pub requested_at: String,
}

runkon_pool::__schema_twin! {
    /// A run as [`RunStore::list_runs`](crate::traits::persistence::RunStore::list_runs)
    /// returns it: every field of [`WorkflowRun`] except the definition snapshot, which can be
    /// large and which a list leaves out. There is no snapshot field to read as "none":
    /// [`has_definition_snapshot`](Self::has_definition_snapshot) says whether the run has
    /// one, and [`get_run`](crate::traits::persistence::RunStore::get_run) reads it.
    #[derive(Debug, Clone, Serialize)]
    pub struct RunSummary {
        pub id: String,
        pub workflow_name: String,
        pub parent_run_id: String,
        pub status: WorkflowRunStatus,
        pub dry_run: bool,
        pub trigger: String,
        pub started_at: String,
        pub ended_at: Option<String>,
        pub result_summary: Option<String>,
        /// Why the run failed, or, for a [`WorkflowRunStatus::Stopped`] run, the reason it
        /// stopped.
        pub error: Option<String>,
        /// Whether the run has a definition snapshot. A list leaves the snapshot itself out.
        pub has_definition_snapshot: bool,
        pub inputs: HashMap<String, String>,
        pub parent_workflow_run_id: Option<String>,
        pub iteration: i64,
        /// What the run waits for while `Waiting`: its own gate, or a descendant's wait.
        pub waiting_on: Option<WaitingOn>,
        pub workflow_title: Option<String>,
        pub total_duration_ms: Option<i64>,
        pub dismissed: bool,
        /// The pause asked for this run's tree, on the root run only (see
        /// [`WorkflowRun::pause`]).
        #[serde(default)]
        pub pause: Option<PauseRequest>,
        /// The run's own summed cost in US dollars, from its `workflow_step_usage` rows.
        /// Child runs are not included (see
        /// [`run_usage`](crate::traits::persistence::StepStore::run_usage)). `None` when the
        /// run has no rows, or no row has a cost.
        pub cost_usd: Option<f64>,
        /// The run's own summed input tokens; `None` as [`cost_usd`](Self::cost_usd) is.
        pub input_tokens: Option<i64>,
        /// The run's own summed output tokens; `None` as [`cost_usd`](Self::cost_usd) is.
        pub output_tokens: Option<i64>,
        /// The run's own summed cache-read tokens; `None` as [`cost_usd`](Self::cost_usd) is.
        pub cache_read_tokens: Option<i64>,
        /// The run's own summed cache-write tokens; `None` as [`cost_usd`](Self::cost_usd) is.
        pub cache_write_tokens: Option<i64>,
        #[serde(skip)]
        pub extensions: Extensions,
        #[serde(skip)]
        pub owner_token: Option<String>,
        #[serde(skip)]
        pub lease_until: Option<String>,
        #[serde(skip)]
        pub generation: i64,
    }
}

impl RunSummary {
    /// Set the run's own usage totals; `None` clears them all.
    pub(crate) fn set_usage(&mut self, totals: Option<UsageTotals>) {
        let totals = totals.unwrap_or_default();
        self.cost_usd = totals.cost_usd;
        self.input_tokens = totals.input_tokens;
        self.output_tokens = totals.output_tokens;
        self.cache_read_tokens = totals.cache_read_tokens;
        self.cache_write_tokens = totals.cache_write_tokens;
    }
}

/// By reference, so the definition snapshot is never copied.
impl From<&WorkflowRun> for RunSummary {
    fn from(run: &WorkflowRun) -> Self {
        // No `..`: a new `WorkflowRun` field must be mapped here to compile.
        let WorkflowRun {
            id,
            workflow_name,
            parent_run_id,
            status,
            dry_run,
            trigger,
            started_at,
            ended_at,
            result_summary,
            error,
            definition_snapshot,
            inputs,
            parent_workflow_run_id,
            iteration,
            waiting_on,
            workflow_title,
            total_duration_ms,
            dismissed,
            pause,
            extensions,
            owner_token,
            lease_until,
            generation,
        } = run;
        Self {
            has_definition_snapshot: definition_snapshot.is_some(),
            id: id.clone(),
            workflow_name: workflow_name.clone(),
            parent_run_id: parent_run_id.clone(),
            status: status.clone(),
            dry_run: *dry_run,
            trigger: trigger.clone(),
            started_at: started_at.clone(),
            ended_at: ended_at.clone(),
            result_summary: result_summary.clone(),
            error: error.clone(),
            inputs: inputs.clone(),
            parent_workflow_run_id: parent_workflow_run_id.clone(),
            iteration: *iteration,
            waiting_on: waiting_on.clone(),
            workflow_title: workflow_title.clone(),
            total_duration_ms: *total_duration_ms,
            dismissed: *dismissed,
            pause: pause.clone(),
            // A `WorkflowRun` holds no usage; `list_runs` fills these.
            cost_usd: None,
            input_tokens: None,
            output_tokens: None,
            cache_read_tokens: None,
            cache_write_tokens: None,
            extensions: extensions.clone(),
            owner_token: owner_token.clone(),
            lease_until: lease_until.clone(),
            generation: *generation,
        }
    }
}

/// The rule of [`WorkflowRun::lease_expired`] and [`RunSummary::lease_expired`].
fn lease_expired(lease_until: Option<&str>, now: chrono::DateTime<chrono::Utc>) -> Option<bool> {
    match lease_until {
        None => Some(true),
        Some(until) => WorkflowRun::parse_stored_time(until).map(|until| until < now),
    }
}

impl RunSummary {
    /// Whether this run's lease ran out before `now`, as
    /// [`WorkflowRun::lease_expired`] says of the full run.
    pub fn lease_expired(&self, now: chrono::DateTime<chrono::Utc>) -> Option<bool> {
        lease_expired(self.lease_until.as_deref(), now)
    }

    /// The full run, with the definition snapshot a backend read separately.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn into_run(self, definition_snapshot: Option<String>) -> WorkflowRun {
        WorkflowRun {
            id: self.id,
            workflow_name: self.workflow_name,
            parent_run_id: self.parent_run_id,
            status: self.status,
            dry_run: self.dry_run,
            trigger: self.trigger,
            started_at: self.started_at,
            ended_at: self.ended_at,
            result_summary: self.result_summary,
            error: self.error,
            definition_snapshot,
            inputs: self.inputs,
            parent_workflow_run_id: self.parent_workflow_run_id,
            iteration: self.iteration,
            waiting_on: self.waiting_on,
            workflow_title: self.workflow_title,
            total_duration_ms: self.total_duration_ms,
            dismissed: self.dismissed,
            pause: self.pause,
            extensions: self.extensions,
            owner_token: self.owner_token,
            lease_until: self.lease_until,
            generation: self.generation,
        }
    }
}

/// Extract the human-readable title from a workflow definition snapshot JSON string.
pub fn extract_workflow_title(snapshot: Option<&str>) -> Option<String> {
    let s = snapshot?;
    match serde_json::from_str::<serde_json::Value>(s) {
        Ok(v) => v["title"].as_str().map(String::from),
        Err(e) => {
            tracing::warn!(
                "Malformed definition_snapshot JSON — could not extract workflow title: {e}"
            );
            None
        }
    }
}

impl WorkflowRun {
    /// Whether the run is paused: `waiting` on [`WaitingOn::Paused`], its own pause or one
    /// under it.
    pub fn is_paused(&self) -> bool {
        self.status == WorkflowRunStatus::Waiting
            && self.waiting_on.as_ref().is_some_and(WaitingOn::is_paused)
    }

    /// Read a time a persistence backend wrote on a run (`started_at`, `lease_until`) or on
    /// a step (`started_at`, from which a resumed gate's time limit counts): RFC 3339, or `YYYY-MM-DD HH:MM:SS[.f]` in UTC. `None` for anything else.
    pub fn parse_stored_time(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
        if let Ok(t) = chrono::DateTime::parse_from_rfc3339(value) {
            return Some(t.with_timezone(&chrono::Utc));
        }
        chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f")
            .ok()
            .map(|t| t.and_utc())
    }

    /// Whether this run's lease ran out before `now`. A run with no `lease_until` counts
    /// as expired. `None` when `lease_until` is present but can't be read by
    /// [`parse_stored_time`](Self::parse_stored_time): the lease may well be live.
    pub fn lease_expired(&self, now: chrono::DateTime<chrono::Utc>) -> Option<bool> {
        lease_expired(self.lease_until.as_deref(), now)
    }

    /// Whether this run was triggered by a workflow hook (prevents infinite chains).
    pub fn is_triggered_by_hook(&self) -> bool {
        self.trigger == "hook"
    }

    /// Returns the human-readable display name for this run.
    pub fn display_name(&self) -> &str {
        self.workflow_title
            .as_deref()
            .unwrap_or(&self.workflow_name)
    }
}

runkon_pool::__schema_twin! {
    /// A workflow step execution record from the database.
    #[derive(Debug, Clone, Default, Serialize)]
    pub struct WorkflowRunStep {
        pub id: String,
        pub workflow_run_id: String,
        pub step_name: String,
        pub role: String,
        pub can_commit: bool,
        pub condition_expr: Option<String>,
        pub status: WorkflowStepStatus,
        pub child_run_id: Option<String>,
        pub position: i64,
        pub started_at: Option<String>,
        pub ended_at: Option<String>,
        pub result_text: Option<String>,
        pub condition_met: Option<bool>,
        pub iteration: i64,
        pub parallel_group_id: Option<String>,
        pub context_out: Option<String>,
        pub markers_out: Option<String>,
        pub retry_count: i64,
        pub gate_type: Option<String>,
        pub gate_prompt: Option<String>,
        pub gate_timeout: Option<String>,
        pub gate_approved_by: Option<String>,
        pub gate_approved_at: Option<String>,
        pub gate_feedback: Option<String>,
        pub structured_output: Option<String>,
        /// Meaning depends on `role`: for agent rows it is the prior-output file
        /// (feeds `{{prior_output_file}}`); for `STEP_ROLE_SCRIPT` rows it is the
        /// host-owned capped stderr log (#183), which must not be restored as a
        /// prior output. Check `role` before treating this as a prior-output path.
        pub output_file: Option<String>,
        pub gate_options: Option<String>,
        pub gate_selections: Option<String>,
        pub fan_out_total: Option<i64>,
        pub fan_out_completed: i64,
        pub fan_out_failed: i64,
        pub fan_out_skipped: i64,
        pub step_error: Option<String>,
        /// The newest progress a script step reported with a
        /// [`PROGRESS_MARKER`](crate::constants::PROGRESS_MARKER) line, written at most once per
        /// [`PROGRESS_INTERVAL`](crate::constants::PROGRESS_INTERVAL) while the step runs.
        /// Display only: no condition, marker, output or retry reads it. A retry's row, and a
        /// row reopened on resume, start without one; a step that ended keeps its last value.
        pub progress: Option<StepProgress>,
        /// When `progress` last changed, RFC 3339. `None` for a script that reported none.
        /// The engine's time when it took in a progress that differs from the one before in
        /// `doing`, `done` or `total`, from a progress line or a progress event; the same
        /// progress again leaves it, and an event's own `at` is never read. Written with
        /// `progress` and cleared like it: a retry's row, and a row reopened on resume, start
        /// without one; a step that ended keeps its last value.
        pub progress_at: Option<String>,
        /// When a script step last printed anything (RFC 3339), written with `progress` at
        /// most once per [`PROGRESS_INTERVAL`](crate::constants::PROGRESS_INTERVAL) while the
        /// step runs. Cleared like `progress`.
        pub last_output_at: Option<String>,
        /// The file a script step's attempt ran: the canonical path of a file found through
        /// the layered lookup, or the worktree path of a `run` found in the worktree as
        /// written. `None` for other steps and for a script `run` that is a shell command.
        pub script_file: Option<String>,
        /// The layer `script_file` was found in: `worktree`, `repo` or `fallback:<i>` (the
        /// index of the fallback root). Set together with `script_file`.
        pub script_layer: Option<String>,
        /// Why this attempt failed, when the failure has a cause of its own, such as an agent
        /// stopped at its turn limit ([`StepFailureCause::TurnLimit`]). `None` for any other
        /// failure and for a row that didn't fail. Written with the failed status; a row
        /// reopened on resume starts without one, and the rows of earlier attempts keep theirs.
        pub failure_cause: Option<StepFailureCause>,
        /// What a running script step says it waits for, from the events it writes to its
        /// events file (`RUNKON_EVENTS_FILE`). Written with `progress` while the step runs.
        /// A notice only: the step stays `running`, and no condition, output or retry reads
        /// it. `None` for every step that isn't a running script step: a starting update
        /// (a retry's row, a row reopened on resume) and a terminal update clear it.
        pub script_wait: Option<ScriptWait>,
    }
}

runkon_pool::__schema_twin! {
    /// Why a step attempt failed, when the failure has a cause of its own.
    ///
    /// Stored as JSON on the failed step row ([`WorkflowRunStep::failure_cause`]), for example
    /// `{"kind":"turn_limit","turns":40,"limit":40}`, and carried on the run's failure
    /// ([`RunFailureCause::cause`](crate::extensions::RunFailureCause::cause)). New causes may
    /// be added, so match with a wildcard arm.
    ///
    /// A client must accept a `kind` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "kind", rename_all = "snake_case")]
    #[non_exhaustive]
    pub enum StepFailureCause {
        /// The agent was stopped at its turn limit (the call's `max_turns`).
        ///
        /// The engine retries such a stop once in a row at most: when the next attempt of the
        /// step stops at the limit too, the step fails with this cause whatever retries are
        /// left. An attempt that fails for another reason in between starts the count again.
        TurnLimit {
            /// The whole turns the runtime counted before it stopped the agent.
            turns: u32,
            /// The turn limit in effect. Equal to `turns` with today's runtimes; kept apart
            /// so the cause keeps its shape if a runtime counts differently.
            limit: u32,
        },
        /// The agent's process was ended by SIGTERM, SIGINT or SIGHUP without a result, as
        /// far as its runtime can tell, for example `{"kind":"signal","signal":15}`.
        ///
        /// Such an end may come from a shutdown that stops the engine too, so the engine
        /// waits 10 seconds before it records the step. An engine stopped in that time
        /// leaves the step `running`, and the run is resumed from it; an engine still
        /// there records the step as failed with this cause. A cancel of the run is not
        /// waited for.
        Signal {
            /// The signal number, as the operating system gives it (15 for SIGTERM).
            signal: i32,
        },
    }
}

impl StepFailureCause {
    /// Whether this is a stop at the agent's turn limit.
    pub fn is_turn_limit(&self) -> bool {
        matches!(self, StepFailureCause::TurnLimit { .. })
    }

    /// The JSON text stored in the `failure_cause` column.
    pub fn to_json(&self) -> String {
        // Serializing a plain tagged enum of integers can't fail.
        serde_json::to_string(self).unwrap_or_default()
    }

    /// Reads the stored JSON text. Text that doesn't parse, or a cause this build
    /// doesn't know, reads as `None`.
    pub fn from_json(text: &str) -> Option<Self> {
        serde_json::from_str(text).ok()
    }
}

runkon_pool::__schema_twin! {
    /// What a running script says it waits for.
    ///
    /// Stored as JSON on the running step row ([`WorkflowRunStep::script_wait`]), for example
    /// `{"kind":"person","message":"Allow access in the dialog on this Mac","since_at":"2026-12-31T18:02:11Z"}`.
    /// `since_at` is the time the script stamped on the first event of the wait: the same
    /// wait sent again keeps it. New kinds may be added, so match with a wildcard arm.
    ///
    /// A client must accept a `kind` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "kind", rename_all = "snake_case")]
    #[non_exhaustive]
    pub enum ScriptWait {
        /// A person has to do something before it can go on.
        Person {
            /// What the person has to do.
            message: String,
            /// When the wait started.
            since_at: DateTime<Utc>,
        },
        /// It expects to be quiet. `until` is the latest end it expects; `None` when it
        /// doesn't know.
        Quiet {
            /// What it waits for.
            message: String,
            /// When the wait started.
            since_at: DateTime<Utc>,
            /// The latest time it expects the wait to end, if it knows. Written as `null`
            /// when it doesn't.
            until: Option<DateTime<Utc>>,
        },
    }
}

impl ScriptWait {
    /// What the wait is for.
    pub fn message(&self) -> &str {
        match self {
            ScriptWait::Person { message, .. } | ScriptWait::Quiet { message, .. } => message,
        }
    }

    /// When the wait started.
    pub fn since_at(&self) -> DateTime<Utc> {
        match self {
            ScriptWait::Person { since_at, .. } | ScriptWait::Quiet { since_at, .. } => *since_at,
        }
    }

    /// Whether `other` is the same wait: the same kind, message and `until`, whatever its
    /// `since_at`.
    pub fn same_wait(&self, other: &ScriptWait) -> bool {
        match (self, other) {
            (ScriptWait::Person { message: a, .. }, ScriptWait::Person { message: b, .. }) => {
                a == b
            }
            (
                ScriptWait::Quiet {
                    message: a,
                    until: ua,
                    ..
                },
                ScriptWait::Quiet {
                    message: b,
                    until: ub,
                    ..
                },
            ) => a == b && ua == ub,
            _ => false,
        }
    }

    /// The JSON text stored in the `script_wait` column.
    pub fn to_json(&self) -> String {
        // Serializing a tagged enum of strings and times can't fail.
        serde_json::to_string(self).unwrap_or_default()
    }

    /// Reads the stored JSON text. Text that doesn't parse, or a kind this build doesn't
    /// know, reads as `None`.
    pub fn from_json(text: &str) -> Option<Self> {
        serde_json::from_str(text).ok()
    }
}

/// How far a running script step is, as it reported with a line such as
/// `<<<PROGRESS>>> {"doing": "UI tests", "done": 43, "total": 74}`.
///
/// For display only. `doing` is stripped of control characters and cut to
/// [`PROGRESS_DOING_MAX_CHARS`](crate::constants::PROGRESS_DOING_MAX_CHARS) characters.
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct StepProgress {
    /// What the script is doing, as short text.
    pub doing: String,
    /// How many units of work are done.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub done: Option<u64>,
    /// How many units of work there are.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
}

impl WorkflowRunStep {
    /// The gate kind of a gate row, parsed from its stored `gate_type`.
    pub fn gate_kind(&self) -> Option<GateKind> {
        self.gate_type.as_deref().map(GateKind::parse)
    }
}

/// Lightweight summary of the currently-running step for a workflow run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowStepSummary {
    pub step_name: String,
    pub iteration: i64,
    pub workflow_chain: Vec<String>,
}

/// Configuration for workflow execution.
#[derive(Clone)]
pub struct WorkflowExecConfig {
    pub poll_interval: Duration,
    pub step_timeout: Duration,
    pub fail_fast: bool,
    pub dry_run: bool,
    /// The host's shutdown flag, shared by the run and its child runs. Set it to make the
    /// engine let go of the run's thread: executors get it as `RunContext::shutdown`, and a
    /// run that waits in its process, at a gate or for a pool place, sees it within 50 ms.
    /// Such a run ends cancelled with `CancellationReason::EngineShutdown`, which is final:
    /// it can't be resumed. To resume a run at its gate after a restart, don't set the flag
    /// for that run. A script step that runs doesn't see the flag.
    ///
    /// A step whose process a signal ended (SIGTERM, SIGINT or SIGHUP, a script's exit 143,
    /// 130 or 129, or [`StepFailureCause::Signal`] from an agent) is recorded only after a
    /// 10-second wait that doesn't read this flag, so an engine whose process the same
    /// shutdown stops leaves the step `running` for a resume.
    ///
    /// The engine only reads the flag, so runs may share it. To stop an executor when a run
    /// is cancelled or loses its lease, the engine calls `ActionExecutor::cancel`.
    pub shutdown: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    /// Event sinks that receive observability events after each state transition.
    /// Defaults to empty (no sinks). Use `..WorkflowExecConfig::default()` spread
    /// syntax to leave this unset when you don't need events.
    pub event_sinks: Vec<Arc<dyn crate::events::EventSink>>,
    /// Lease TTL passed to `acquire_lease`, in seconds. Defaults to 120.
    ///
    /// The refresh thread renews the lease every `lease_refresh_interval`. A renewal that
    /// fails with a store error is retried every second until the lease last renewed runs
    /// out, and only then is the run cancelled with `LeaseLost`, so a store that stalls for
    /// less than the TTL doesn't end a healthy run. The run of an engine that died can be
    /// taken over only once its lease has run out. Override in tests to use a shorter TTL.
    pub lease_ttl_secs: i64,
    /// How often the background refresh thread renews the lease. Defaults to 10s.
    /// Override in tests to exercise refresh behaviour without long waits.
    pub lease_refresh_interval: Duration,
    /// The priority this run asks for pool places with (`PoolStore::acquire`): lower values
    /// are granted first. A run that gives its place back at a step boundary, because the pool
    /// has more holders than its size, waits with it too. Defaults to 0. Children inherit it
    /// with the rest of the config.
    pub pool_priority: i64,
    /// A pool place the run takes over when it starts, before its first step: the engine
    /// hands it to the run with `PoolStore::transfer` (fenced by the place's token and
    /// generation), so a queue item's place passes to the run that starts its phase. When
    /// the place is stale or the transfer fails, the run goes on and takes places as
    /// usual. The run's first step in that pool keeps the place if the pool isn't over its size
    /// by then. Only the run it is given to adopts it; children never do. Defaults to
    /// `None`, and does nothing without a pool store.
    pub start_place: Option<runkon_pool::Place>,
    /// The pool agent `call` steps and `parallel` blocks with no `resource` take a place
    /// in, overriding the engine's agent pool (`FlowEngineBuilder::agent_pool`) for this
    /// run and its children. A queue sets it to `check` for a check run, so the check's agent
    /// steps use the `check` pool.
    ///
    /// Defaults to `None`, which means the engine's agent pool and not "no pool", also for a
    /// run with a [`gate_place`](Self::gate_place). Set it to [`NO_AGENT_POOL`] for a run whose
    /// agent steps take no place. A step's own `resource` counts either way.
    pub agent_pool: Option<PoolKey>,
    /// A place someone else holds for this run and its children, which the engine gives back
    /// while the run tree waits at a gate for a person and takes again before the next step
    /// that does anything. It also gives the place back, and waits for one, before a step when
    /// the pool has more holders than its size and no other run of the tree works. Set it on the root run; children share the root's. Defaults to
    /// `None`, and does nothing without a pool store.
    pub gate_place: Option<GatePlace>,
    /// Whether this run's agent `call` steps give their own pool place back while their agent
    /// waits for long tool calls, overriding the engine's setting
    /// (`FlowEngineBuilder::long_tool_calls`) for this run and its children. Defaults to
    /// `None`, which means the engine's setting.
    pub long_tool_calls: Option<crate::pools::LongToolCalls>,
}

/// A pool place held for a whole run tree by a holder other than its runs, such as the queue
/// item whose phase the run is ([`WorkflowExecConfig::gate_place`]).
///
/// The run tree works only while `holder` has a place in `pool`: each step that does
/// anything makes sure of it first, and the run suspends
/// ([`WaitingOn::Resource`]) when the pool is full. While the tree only waits at gates for a
/// person ([`GateKind::waits_on_person`]), the engine gives the place back. The engine doesn't
/// renew the place, nor release it when the run ends or suspends: its owner does both.
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GatePlace {
    /// The pool the place is in.
    pub pool: PoolKey,
    /// Who holds the place, and waits for it.
    pub holder: runkon_pool::Holder,
    /// The priority the engine asks for the place with; lower values are granted first.
    pub priority: i64,
}

impl std::fmt::Debug for WorkflowExecConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkflowExecConfig")
            .field("poll_interval", &self.poll_interval)
            .field("step_timeout", &self.step_timeout)
            .field("fail_fast", &self.fail_fast)
            .field("dry_run", &self.dry_run)
            .field("shutdown", &self.shutdown)
            .field(
                "event_sinks",
                &format_args!("[{} sink(s)]", self.event_sinks.len()),
            )
            .field("lease_ttl_secs", &self.lease_ttl_secs)
            .field("lease_refresh_interval", &self.lease_refresh_interval)
            .field("pool_priority", &self.pool_priority)
            .field("start_place", &self.start_place)
            .field("agent_pool", &self.agent_pool)
            .field("gate_place", &self.gate_place)
            .field("long_tool_calls", &self.long_tool_calls)
            .finish()
    }
}

impl Default for WorkflowExecConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(5),
            step_timeout: Duration::from_secs(12 * 60 * 60),
            fail_fast: true,
            dry_run: false,
            shutdown: None,
            event_sinks: vec![],
            lease_ttl_secs: 120,
            lease_refresh_interval: Duration::from_secs(10),
            pool_priority: 0,
            start_place: None,
            agent_pool: None,
            gate_place: None,
            long_tool_calls: None,
        }
    }
}

/// A run that suspended: the pool place its next step needs was not free, or its tree was
/// paused ([`SuspensionKind`]).
///
/// Suspending is not an ending: the run is `waiting` with [`WaitingOn::Resource`] or
/// [`WaitingOn::Paused`] (built from this value), its lease and pool places are released,
/// and the host resumes it with `FlowEngine::resume`: for a pool, once the scheduler has
/// granted the place; for a pause, once a person resumes it. In a run tree, `run_id` is the
/// run that actually waits, which is a descendant when a child run suspended and its
/// ancestors suspended with it.
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSuspension {
    /// The run that waits.
    pub run_id: String,
    /// What it waits for.
    pub kind: SuspensionKind,
    /// The step that waits: the one that needs the place, or the one the run paused before.
    pub step: String,
    /// When the wait began, as an RFC 3339 UTC timestamp.
    pub since: String,
}

runkon_pool::__schema_twin! {
    /// Why a run suspended.
    ///
    /// A client must accept a `type` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    pub enum SuspensionKind {
        /// It waits for a place in this pool.
        Pool {
            pool: PoolKey,
        },
        /// Its tree was paused ([`PauseRequest`]).
        Paused {
            /// Who asked for the pause.
            by: String,
            /// Why, when they said.
            #[serde(default)]
            reason: Option<String>,
        },
    }
}

impl RunSuspension {
    /// The pool the run waits for, when it suspended on one.
    pub fn pool(&self) -> Option<&PoolKey> {
        match &self.kind {
            SuspensionKind::Pool { pool } => Some(pool),
            SuspensionKind::Paused { .. } => None,
        }
    }

    /// Whether the run suspended because its tree was paused.
    pub fn is_paused(&self) -> bool {
        matches!(self.kind, SuspensionKind::Paused { .. })
    }
}

impl std::fmt::Display for SuspensionKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pool { pool } => write!(f, "waiting for pool {pool}"),
            Self::Paused { by, .. } => write!(f, "paused by {by}"),
        }
    }
}

impl From<&RunSuspension> for WaitingOn {
    fn from(s: &RunSuspension) -> Self {
        match &s.kind {
            SuspensionKind::Pool { pool } => Self::Resource {
                run_id: s.run_id.clone(),
                pool: pool.clone(),
                step: s.step.clone(),
                since: s.since.clone(),
            },
            SuspensionKind::Paused { by, reason } => Self::Paused {
                run_id: s.run_id.clone(),
                by: by.clone(),
                reason: reason.clone(),
                step: s.step.clone(),
                since: s.since.clone(),
            },
        }
    }
}

/// Result of executing a workflow.
#[derive(Debug, Clone)]
pub struct WorkflowResult {
    pub workflow_run_id: String,
    pub workflow_name: String,
    /// `false` when the run suspended: check [`suspended`](Self::suspended) first.
    pub all_succeeded: bool,
    pub total_duration_ms: i64,
    pub extensions: Extensions,
    /// `Some` when the run did not end but suspended, waiting for a pool place or paused.
    /// The run is `waiting`; resume it with `FlowEngine::resume` once the place is granted
    /// or a person resumes it.
    pub suspended: Option<RunSuspension>,
}

/// Input describing a successfully completed step, passed to `record_step_success`.
///
/// Groups the step output data that previously made call sites unwieldy.
/// Does not include `step_key` — that is an execution bookkeeping concern kept
/// as a separate parameter. `iteration` is included because it is needed to
/// populate `ContextEntry`.
#[derive(Debug, Clone, Default)]
pub struct StepSuccess {
    pub step_name: String,
    pub result_text: Option<String>,
    /// Executor-provided metric metadata (keys from `runkon_flow::constants::metadata_keys`).
    pub metadata: HashMap<String, String>,
    pub markers: Vec<String>,
    pub context: String,
    pub child_run_id: Option<String>,
    pub iteration: u32,
    pub structured_output: Option<String>,
    pub output_file: Option<String>,
}

impl StepSuccess {
    /// Build a [`StepSuccess`] from an [`ActionOutput`] plus execution bookkeeping.
    pub fn from_action_output(
        output: &crate::traits::action_executor::ActionOutput,
        step_name: String,
        context: String,
        iteration: u32,
        output_file: Option<String>,
    ) -> Self {
        Self {
            step_name,
            result_text: output.result_text.clone(),
            metadata: output.metadata.clone(),
            markers: output.markers.clone(),
            context,
            child_run_id: output.child_run_id.clone(),
            iteration,
            structured_output: output.structured_output.clone(),
            output_file,
        }
    }

    /// Build a [`StepSuccess`] from a database [`WorkflowRunStep`] record.
    pub fn from_workflow_run_step(
        step_name: String,
        step: &WorkflowRunStep,
        markers: Vec<String>,
        context: String,
        iteration: u32,
    ) -> Self {
        Self {
            step_name,
            result_text: step.result_text.clone(),
            markers,
            context,
            child_run_id: step.child_run_id.clone(),
            structured_output: step.structured_output.clone(),
            // A script row's `output_file` is its stderr log (#183), which must
            // not feed `{{prior_output_file}}` after a resume.
            output_file: if step.role == crate::constants::STEP_ROLE_SCRIPT {
                None
            } else {
                step.output_file.clone()
            },
            iteration,
            metadata: HashMap::new(),
        }
    }
}

/// Result of a single step execution (kept in memory during execution).
#[derive(Debug, Clone, Default)]
pub struct StepResult {
    pub step_name: String,
    pub status: WorkflowStepStatus,
    pub result_text: Option<String>,
    pub markers: Vec<String>,
    pub context: String,
    pub child_run_id: Option<String>,
    pub structured_output: Option<String>,
    pub output_file: Option<String>,
}

impl StepResult {
    /// Create a failed StepResult with the given error text.
    pub fn failed(step_name: &str, result_text: String) -> Self {
        Self {
            step_name: step_name.to_string(),
            status: WorkflowStepStatus::Failed,
            result_text: Some(result_text),
            ..Self::default()
        }
    }

    /// Create a stopped StepResult: the step stopped the run on purpose with `reason`.
    pub fn stopped(step_name: &str, reason: String) -> Self {
        Self {
            step_name: step_name.to_string(),
            status: WorkflowStepStatus::Stopped,
            result_text: Some(reason),
            ..Self::default()
        }
    }

    /// Create a skipped StepResult.
    pub fn skipped(step_name: &str) -> Self {
        Self {
            step_name: step_name.to_string(),
            status: WorkflowStepStatus::Skipped,
            ..Self::default()
        }
    }

    /// Create a completed StepResult without per-step metrics (for resume paths).
    pub fn completed_without_metrics(success: &StepSuccess) -> Self {
        Self::completed(success)
    }

    /// Create a completed StepResult from a [`StepSuccess`] description.
    pub fn completed(success: &StepSuccess) -> Self {
        Self {
            step_name: success.step_name.clone(),
            status: WorkflowStepStatus::Completed,
            result_text: success.result_text.clone(),
            markers: success.markers.clone(),
            context: success.context.clone(),
            child_run_id: success.child_run_id.clone(),
            structured_output: success.structured_output.clone(),
            output_file: success.output_file.clone(),
        }
    }
}

/// An entry in the accumulated context history.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextEntry {
    pub step: String,
    pub iteration: u32,
    pub context: String,
    #[serde(default)]
    pub markers: Vec<String>,
    #[serde(default)]
    pub structured_output: Option<String>,
    #[serde(default)]
    pub output_file: Option<String>,
}

impl From<StepSuccess> for ContextEntry {
    fn from(success: StepSuccess) -> Self {
        Self {
            step: success.step_name,
            iteration: success.iteration,
            context: success.context,
            markers: success.markers,
            structured_output: success.structured_output,
            output_file: success.output_file,
        }
    }
}

/// A single row in the `workflow_run_step_fan_out_items` table.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct FanOutItemRow {
    pub id: String,
    pub step_run_id: String,
    pub item_type: String,
    pub item_id: String,
    pub item_ref: String,
    pub child_run_id: Option<String>,
    pub status: String,
    pub dispatched_at: Option<String>,
    pub completed_at: Option<String>,
    /// Per-item context map, merged into child workflow inputs as `item.<key>`.
    #[serde(default)]
    pub context: std::collections::HashMap<String, String>,
}

/// The tokens and cost of one agent step attempt, as
/// [`StepStore::record_step_usage`](crate::traits::persistence::StepStore::record_step_usage)
/// writes it. Each field is `None` when the executor didn't report it: `cost_usd` is
/// `None` when an executor reports tokens but no price, and `model` is the model the
/// step asked for (the workflow's override, or else the agent's own), not one a runtime
/// reported back.
#[derive(Debug, Clone, PartialEq, Default, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct StepUsage {
    pub model: Option<String>,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub cache_read_tokens: Option<i64>,
    pub cache_write_tokens: Option<i64>,
    pub cost_usd: Option<f64>,
}

impl StepUsage {
    /// Whether any token or cost value is set. The model alone is not usage.
    pub fn has_values(&self) -> bool {
        self.cost_usd.is_some()
            || self.input_tokens.is_some()
            || self.output_tokens.is_some()
            || self.cache_read_tokens.is_some()
            || self.cache_write_tokens.is_some()
    }
}

/// One row of the `workflow_step_usage` table, as
/// [`StepStore::step_usage`](crate::traits::persistence::StepStore::step_usage) reads it.
#[derive(Debug, Clone, PartialEq, Default, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct StepUsageRow {
    /// The row's own id, a ULID the store makes.
    pub id: String,
    pub run_id: String,
    /// The `workflow_run_steps` row id of the step.
    pub step_id: String,
    /// The attempt the row is for, counted from 0.
    pub attempt: u32,
    pub usage: StepUsage,
    /// When the row was written, from the caller's clock.
    pub recorded_at: String,
}

/// The summed tokens and cost of a run, or of a run and its descendants, as
/// [`StepStore::run_usage`](crate::traits::persistence::StepStore::run_usage) returns
/// them. Each field is the sum of the rows' non-null values, and `None` when every row's
/// value is null.
#[derive(Debug, Clone, PartialEq, Default, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct UsageTotals {
    pub cost_usd: Option<f64>,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub cache_read_tokens: Option<i64>,
    pub cache_write_tokens: Option<i64>,
}

impl UsageTotals {
    /// Add one row's values: a `None` value leaves its total as it was.
    pub(crate) fn add(&mut self, usage: &StepUsage) {
        self.merge(&UsageTotals {
            cost_usd: usage.cost_usd,
            input_tokens: usage.input_tokens,
            output_tokens: usage.output_tokens,
            cache_read_tokens: usage.cache_read_tokens,
            cache_write_tokens: usage.cache_write_tokens,
        });
    }

    /// Add another set of totals: a `None` value leaves its total as it was.
    pub(crate) fn merge(&mut self, other: &UsageTotals) {
        fn sum_i64(total: &mut Option<i64>, value: Option<i64>) {
            if let Some(v) = value {
                *total = Some(total.unwrap_or(0).saturating_add(v));
            }
        }
        if let Some(v) = other.cost_usd {
            self.cost_usd = Some(self.cost_usd.unwrap_or(0.0) + v);
        }
        sum_i64(&mut self.input_tokens, other.input_tokens);
        sum_i64(&mut self.output_tokens, other.output_tokens);
        sum_i64(&mut self.cache_read_tokens, other.cache_read_tokens);
        sum_i64(&mut self.cache_write_tokens, other.cache_write_tokens);
    }

    /// The totals of `rows`, or `None` when there are no rows.
    pub(crate) fn from_rows<'a>(rows: impl IntoIterator<Item = &'a StepUsage>) -> Option<Self> {
        let mut totals = None::<Self>;
        for usage in rows {
            totals.get_or_insert_with(Self::default).add(usage);
        }
        totals
    }
}

/// What a row of `workflow_run_waits` records a run as waiting for: time that is not
/// working time. Stored as `pool`, `external` or `stopped` in the `kind` column.
///
/// Waits for a gate are not recorded here: a gate's own step row holds its times.
///
/// A client must accept a value it doesn't know.
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunWaitKind {
    /// Waiting for a place in a resource pool. `detail` is the pool's key.
    Pool,
    /// Waiting on an outside source, such as a step holding an external pool. `detail`
    /// says what the source is.
    External,
    /// The gap between a `failed` or `stopped` run's end and its resume. `detail` is the
    /// status the run had ended with.
    Stopped,
}

impl RunWaitKind {
    /// The value stored in the `kind` column.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pool => "pool",
            Self::External => "external",
            Self::Stopped => "stopped",
        }
    }
}

impl std::fmt::Display for RunWaitKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[allow(clippy::try_from_instead_of_from_str)] // public impl: replacing it would break callers
impl TryFrom<&str> for RunWaitKind {
    type Error = String;
    fn try_from(s: &str) -> std::result::Result<Self, Self::Error> {
        match s {
            "pool" => Ok(Self::Pool),
            "external" => Ok(Self::External),
            "stopped" => Ok(Self::Stopped),
            other => Err(format!("unknown RunWaitKind: {other}")),
        }
    }
}

/// A wait to open, as
/// [`RunStore::open_run_wait`](crate::traits::persistence::RunStore::open_run_wait) writes
/// it: a row of `workflow_run_waits` with no `ended_at` yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewRunWait {
    /// The run that waits. Its own wait only: an ancestor that shows the wait gets no row.
    pub run_id: String,
    /// The step row that waits, when there is one yet.
    pub step_id: Option<String>,
    pub kind: RunWaitKind,
    /// The pool's key for a `Pool` wait, the source for an `External` one, the ended
    /// status for a `Stopped` one.
    pub detail: String,
    /// When the wait began, from the caller's clock.
    pub started_at: chrono::DateTime<chrono::Utc>,
}

/// One row of the `workflow_run_waits` table, as
/// [`RunStore::run_waits`](crate::traits::persistence::RunStore::run_waits) reads it.
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RunWaitRow {
    /// The row's own id, a ULID the store makes.
    pub id: String,
    pub run_id: String,
    /// The step row that waited, if the wait was recorded with one.
    pub step_id: Option<String>,
    pub kind: RunWaitKind,
    /// See [`NewRunWait::detail`].
    pub detail: String,
    /// When the wait began (RFC 3339), from the caller's clock.
    pub started_at: String,
    /// When it ended (RFC 3339), or `None` while it lasts.
    pub ended_at: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::WorkflowRun;
    use crate::traits::persistence::RunStore as _;

    #[test]
    fn a_turn_limit_cause_round_trips_through_its_stored_json() {
        let cause = super::StepFailureCause::TurnLimit {
            turns: 40,
            limit: 40,
        };
        let json = cause.to_json();
        assert_eq!(json, r#"{"kind":"turn_limit","turns":40,"limit":40}"#);
        assert_eq!(super::StepFailureCause::from_json(&json), Some(cause));
    }

    #[test]
    fn a_script_wait_round_trips_through_its_stored_json() {
        let at = |s: &str| {
            chrono::DateTime::parse_from_rfc3339(s)
                .unwrap()
                .with_timezone(&chrono::Utc)
        };
        let person = super::ScriptWait::Person {
            message: "Allow access".into(),
            since_at: at("2026-12-31T18:02:11Z"),
        };
        assert_eq!(
            person.to_json(),
            r#"{"kind":"person","message":"Allow access","since_at":"2026-12-31T18:02:11Z"}"#
        );
        assert_eq!(
            super::ScriptWait::from_json(&person.to_json()),
            Some(person)
        );
        let quiet = super::ScriptWait::Quiet {
            message: "CI checks".into(),
            since_at: at("2026-12-31T18:02:11Z"),
            until: None,
        };
        assert_eq!(
            quiet.to_json(),
            r#"{"kind":"quiet","message":"CI checks","since_at":"2026-12-31T18:02:11Z","until":null}"#
        );
        assert_eq!(super::ScriptWait::from_json(&quiet.to_json()), Some(quiet));
        assert_eq!(super::ScriptWait::from_json("not json"), None);
        assert_eq!(super::ScriptWait::from_json(r#"{"kind":"later"}"#), None);
    }

    #[test]
    fn the_same_wait_ignores_since_at_only() {
        let at = |secs| chrono::DateTime::from_timestamp(secs, 0).unwrap();
        let person = |m: &str, s| super::ScriptWait::Person {
            message: m.into(),
            since_at: at(s),
        };
        let quiet = |m: &str, s, u: Option<i64>| super::ScriptWait::Quiet {
            message: m.into(),
            since_at: at(s),
            until: u.map(at),
        };
        assert!(person("a", 1).same_wait(&person("a", 2)));
        assert!(!person("a", 1).same_wait(&person("b", 1)));
        assert!(!person("a", 1).same_wait(&quiet("a", 1, None)));
        assert!(quiet("a", 1, Some(5)).same_wait(&quiet("a", 2, Some(5))));
        assert!(!quiet("a", 1, Some(5)).same_wait(&quiet("a", 1, None)));
    }

    #[test]
    fn a_stored_cause_that_does_not_parse_reads_as_none() {
        assert_eq!(super::StepFailureCause::from_json("not json"), None);
        assert_eq!(
            super::StepFailureCause::from_json(r#"{"kind":"unknown_cause"}"#),
            None
        );
        assert_eq!(
            super::StepFailureCause::from_json(r#"{"kind":"turn_limit","turns":3}"#),
            None
        );
    }

    #[test]
    fn the_default_lease_lasts_120_seconds_and_is_renewed_every_10() {
        let config = super::WorkflowExecConfig::default();
        assert_eq!(config.lease_ttl_secs, 120);
        assert_eq!(
            config.lease_refresh_interval,
            std::time::Duration::from_secs(10)
        );
    }

    #[test]
    fn a_lease_is_read_in_both_formats_and_an_unreadable_one_is_unknown() {
        let t = WorkflowRun::parse_stored_time("2031-01-01T00:00:30+00:00").unwrap();
        for value in ["2031-01-01 00:00:30", "2031-01-01 00:00:30.000"] {
            assert_eq!(WorkflowRun::parse_stored_time(value), Some(t));
        }
        let mut run = crate::persistence_memory::InMemoryWorkflowPersistence::new()
            .create_run(
                crate::traits::persistence::NewRun {
                    workflow_name: "wf".into(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "test".into(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                t,
            )
            .unwrap();
        let later = t + chrono::Duration::seconds(1);
        assert_eq!(run.lease_expired(later), Some(true), "no lease");
        run.lease_until = Some("2031-01-01 00:00:30".into());
        assert_eq!(run.lease_expired(t), Some(false));
        assert_eq!(run.lease_expired(later), Some(true));
        run.lease_until = Some("2031-01-01 00:00:30+00".into());
        assert_eq!(run.lease_expired(later), None);
    }

    use std::collections::HashMap;

    use super::{GateWait, PoolKey, StepResult, StepSuccess, WaitingOn, WorkflowRunStep};
    use crate::dsl::GateKind;
    use crate::status::WorkflowStepStatus;

    fn gate_wait(run_id: &str, kind: GateKind, since: &str) -> GateWait {
        GateWait {
            run_id: run_id.to_string(),
            step_id: None,
            gate_name: "g".to_string(),
            kind,
            prompt: Some("ok?".to_string()),
            options: vec!["a".to_string()],
            approvals_needed: None,
            since: since.to_string(),
        }
    }

    #[test]
    fn waiting_on_serde_round_trip() {
        let waits = [
            WaitingOn::Person(gate_wait(
                "r1",
                GateKind::HumanApproval,
                "2026-01-01T00:00:00+00:00",
            )),
            WaitingOn::Person(gate_wait(
                "r1",
                GateKind::Custom("slack".into()),
                "2026-01-01T00:00:00+00:00",
            )),
            WaitingOn::Automatic(GateWait {
                step_id: Some("step-1".to_string()),
                approvals_needed: Some(2),
                ..gate_wait("r2", GateKind::PrApproval, "2026-01-01T00:00:00+00:00")
            }),
            WaitingOn::Resource {
                run_id: "r3".to_string(),
                pool: PoolKey::new("merge"),
                step: "merge".to_string(),
                since: "2026-01-01T00:00:00+00:00".to_string(),
            },
        ];
        for w in waits {
            let json = serde_json::to_string(&w).unwrap();
            let back: WaitingOn = serde_json::from_str(&json).unwrap();
            assert_eq!(back, w, "{json}");
        }
        let json = serde_json::to_value(WaitingOn::Resource {
            run_id: "r".to_string(),
            pool: PoolKey::new("p"),
            step: "s".to_string(),
            since: String::new(),
        })
        .unwrap();
        assert_eq!(json["type"], "resource");
        assert_eq!(json["pool"], "p");
    }

    #[test]
    fn a_gate_wait_stored_without_a_step_id_reads_as_none() {
        let json = r#"{"type":"person","run_id":"r","gate_name":"g","kind":"human_approval",
            "prompt":null,"options":[],"approvals_needed":null,"since":"t"}"#;
        let w = WaitingOn::from_stored_json(json).unwrap();
        assert!(
            matches!(&w, WaitingOn::Person(g) if g.step_id.is_none() && g.run_id == "r"),
            "{w:?}"
        );
    }

    #[test]
    fn is_same_gate_compares_step_ids_and_falls_back_without_one() {
        let (t1, t2) = ("2026-01-01T00:00:00+00:00", "2026-01-02T00:00:00+00:00");
        let wait = |run: &str, step: Option<&str>, since: &str| GateWait {
            step_id: step.map(String::from),
            ..gate_wait(run, GateKind::HumanApproval, since)
        };
        let a = wait("r", Some("s1"), t1);
        assert!(a.is_same_gate(&wait("r", Some("s1"), t2)), "a takeover");
        assert!(!a.is_same_gate(&wait("r", Some("s2"), t1)), "a later round");

        let old = wait("r", None, t1);
        for other in [&a, &old] {
            assert!(old.is_same_gate(other) && other.is_same_gate(&old));
        }
        for step in [None, Some("s1")] {
            assert!(!old.is_same_gate(&wait("r", step, t2)), "another start");
            assert!(!old.is_same_gate(&wait("r2", step, t1)), "another run");
            let renamed = GateWait {
                gate_name: "h".to_string(),
                ..wait("r", step, t1)
            };
            assert!(!old.is_same_gate(&renamed), "another gate");
        }
    }

    #[test]
    fn legacy_blocked_on_reads_as_person_or_automatic() {
        let read = |json: &str| WaitingOn::from_stored_json(json).unwrap();

        let w = read(r#"{"type":"human_approval","gate_name":"g","prompt":"ok?","options":["a"]}"#);
        let WaitingOn::Person(g) = &w else {
            panic!("{w:?}")
        };
        assert_eq!(g.kind, GateKind::HumanApproval);
        assert_eq!(g.prompt.as_deref(), Some("ok?"));
        assert_eq!(g.options, vec!["a"]);
        assert_eq!(g.run_id, "");
        assert_eq!(g.since, "");

        let w = read(r#"{"type":"human_review","gate_name":"g","prompt":null}"#);
        assert!(matches!(&w, WaitingOn::Person(g) if g.kind == GateKind::HumanReview));

        let w = read(r#"{"type":"pr_approval","gate_name":"g","approvals_needed":2}"#);
        assert!(matches!(&w, WaitingOn::Automatic(g)
            if g.kind == GateKind::PrApproval && g.approvals_needed == Some(2)));

        let w = read(r#"{"type":"pr_checks","gate_name":"g"}"#);
        assert!(matches!(&w, WaitingOn::Automatic(g) if g.kind == GateKind::PrChecks));

        let w = read(r#"{"type":"gate","gate_name":"g","gate_type":"slack","prompt":null}"#);
        assert!(matches!(&w, WaitingOn::Person(g)
            if g.kind == GateKind::Custom("slack".into()) && g.gate_name == "g"));

        let mut w = w;
        w.fill_missing("run-1", "2026-01-01T00:00:00+00:00");
        assert_eq!(w.run_id(), "run-1");
        assert_eq!(w.since(), "2026-01-01T00:00:00+00:00");
    }

    #[test]
    fn gate_wait_from_row_logs_bad_options_and_falls_back_on_since() {
        let row = |options: Option<&str>, started_at: Option<&str>| WorkflowRunStep {
            id: "step-1".to_string(),
            workflow_run_id: "r".to_string(),
            step_name: "g".to_string(),
            gate_type: Some("human_approval".to_string()),
            gate_options: options.map(String::from),
            started_at: started_at.map(String::from),
            ..WorkflowRunStep::default()
        };
        let run_start = "2026-01-01T00:00:00+00:00";

        // Malformed options read as none; a missing start takes the run's.
        let w = GateWait::from_waiting_gate_row(&row(Some("not json"), None), run_start).unwrap();
        assert!(w.options.is_empty());
        assert_eq!(w.since, run_start);
        assert_eq!(w.step_id.as_deref(), Some("step-1"));

        // An option without a string value is skipped; the others stay. The row's own
        // start wins over the fallback.
        let w = GateWait::from_waiting_gate_row(
            &row(
                Some(r#"[{"value":"a"},{"value":3},{"label":"x"}]"#),
                Some("2026-02-02T00:00:00+00:00"),
            ),
            run_start,
        )
        .unwrap();
        assert_eq!(w.options, vec!["a"]);
        assert_eq!(w.since, "2026-02-02T00:00:00+00:00");
    }

    #[test]
    fn for_gate_picks_person_or_automatic_by_kind() {
        let t = "2026-01-01T00:00:00+00:00";
        assert!(WaitingOn::for_gate(gate_wait("r", GateKind::HumanReview, t)).is_person());
        assert!(WaitingOn::for_gate(gate_wait("r", GateKind::Custom("x".into()), t)).is_person());
        assert!(matches!(
            WaitingOn::for_gate(gate_wait("r", GateKind::PrChecks, t)),
            WaitingOn::Automatic(_)
        ));
    }

    #[test]
    fn most_pressing_prefers_person_then_oldest() {
        let early = "2026-01-01T00:00:00+00:00";
        let late = "2026-01-02T00:00:00+00:00";
        let auto_early = WaitingOn::Automatic(gate_wait("a", GateKind::PrChecks, early));
        let auto_late = WaitingOn::Automatic(gate_wait("b", GateKind::PrChecks, late));
        let person_late = WaitingOn::Person(gate_wait("c", GateKind::HumanApproval, late));
        let resource_early = WaitingOn::Resource {
            run_id: "d".to_string(),
            pool: PoolKey::new("p"),
            step: "s".to_string(),
            since: early.to_string(),
        };

        assert_eq!(WaitingOn::most_pressing([]), None);
        assert_eq!(
            WaitingOn::most_pressing([&auto_late, &person_late, &auto_early, &resource_early]),
            Some(&person_late)
        );
        assert_eq!(
            WaitingOn::most_pressing([&auto_late, &auto_early]),
            Some(&auto_early)
        );
        assert_eq!(
            WaitingOn::most_pressing([&auto_late, &resource_early]),
            Some(&resource_early)
        );
    }

    #[test]
    fn step_result_failed_sets_status_and_text() {
        let r = StepResult::failed("plan", "out of tokens".to_string());
        assert_eq!(r.step_name, "plan");
        assert_eq!(r.status, WorkflowStepStatus::Failed);
        assert_eq!(r.result_text, Some("out of tokens".to_string()));
        assert!(r.markers.is_empty());
        assert_eq!(r.context, "");
    }

    #[test]
    fn step_result_skipped_sets_status_and_defaults() {
        let r = StepResult::skipped("lint");
        assert_eq!(r.step_name, "lint");
        assert_eq!(r.status, WorkflowStepStatus::Skipped);
        assert!(r.result_text.is_none());
        assert!(r.markers.is_empty());
        assert_eq!(r.context, "");
    }

    #[test]
    fn step_result_completed_sets_all_fields() {
        let success = StepSuccess {
            step_name: "review".to_string(),
            result_text: Some("looks good".to_string()),
            markers: vec!["approved".to_string()],
            context: "ctx".to_string(),
            child_run_id: Some("child-1".to_string()),
            structured_output: Some(r#"{"ok":true}"#.to_string()),
            output_file: Some("/tmp/out".to_string()),
            ..StepSuccess::default()
        };
        let r = StepResult::completed(&success);
        assert_eq!(r.step_name, "review");
        assert_eq!(r.status, WorkflowStepStatus::Completed);
        assert_eq!(r.result_text, Some("looks good".to_string()));
        assert_eq!(r.markers, vec!["approved"]);
        assert_eq!(r.context, "ctx");
        assert_eq!(r.child_run_id, Some("child-1".to_string()));
        assert_eq!(r.structured_output, Some(r#"{"ok":true}"#.to_string()));
        assert_eq!(r.output_file, Some("/tmp/out".to_string()));
    }

    #[test]
    fn completed_without_metrics_delegates_to_completed() {
        let success = StepSuccess {
            step_name: "restore".to_string(),
            result_text: Some("ok".to_string()),
            markers: vec!["done".to_string()],
            context: "restored".to_string(),
            ..StepSuccess::default()
        };
        let r = StepResult::completed_without_metrics(&success);
        assert_eq!(r.step_name, "restore");
        assert_eq!(r.status, WorkflowStepStatus::Completed);
        assert_eq!(r.result_text, Some("ok".to_string()));
        assert_eq!(r.markers, vec!["done"]);
        assert_eq!(r.context, "restored");
    }

    #[test]
    fn step_success_into_context_entry_maps_all_fields() {
        let success = StepSuccess {
            step_name: "my-step".to_string(),
            iteration: 7,
            context: "ctx-body".to_string(),
            markers: vec!["m1".to_string(), "m2".to_string()],
            structured_output: Some(r#"{"k":"v"}"#.to_string()),
            output_file: Some("/tmp/out".to_string()),
            result_text: Some("rt".to_string()),
            child_run_id: Some("child-1".to_string()),
            ..StepSuccess::default()
        };
        let entry: super::ContextEntry = success.into();
        assert_eq!(entry.step, "my-step", "step should come from step_name");
        assert_eq!(entry.iteration, 7);
        assert_eq!(entry.context, "ctx-body");
        assert_eq!(entry.markers, vec!["m1", "m2"]);
        assert_eq!(entry.structured_output, Some(r#"{"k":"v"}"#.to_string()));
        assert_eq!(entry.output_file, Some("/tmp/out".to_string()));
    }

    #[test]
    fn from_workflow_run_step_maps_fields() {
        let step = WorkflowRunStep {
            result_text: Some("all good".to_string()),
            child_run_id: Some("child-1".to_string()),
            structured_output: Some(r#"{"ok":true}"#.to_string()),
            output_file: Some("/tmp/out".to_string()),
            ..WorkflowRunStep::default()
        };
        let success = StepSuccess::from_workflow_run_step(
            "child-step".to_string(),
            &step,
            vec!["m1".to_string(), "m2".to_string()],
            "ctx-body".to_string(),
            7,
        );
        assert_eq!(success.step_name, "child-step");
        assert_eq!(success.result_text, Some("all good".to_string()));
        assert_eq!(success.markers, vec!["m1", "m2"]);
        assert_eq!(success.context, "ctx-body");
        assert_eq!(success.child_run_id, Some("child-1".to_string()));
        assert_eq!(
            success.structured_output,
            Some(r#"{"ok":true}"#.to_string())
        );
        assert_eq!(success.output_file, Some("/tmp/out".to_string()));
        assert_eq!(success.iteration, 7);
        assert!(success.metadata.is_empty());

        // A script row's output_file is its stderr log: not restored into context.
        let script_step = WorkflowRunStep {
            role: "script".to_string(),
            output_file: Some("/tmp/log".to_string()),
            ..WorkflowRunStep::default()
        };
        let restored = StepSuccess::from_workflow_run_step(
            "s".to_string(),
            &script_step,
            vec![],
            String::new(),
            0,
        );
        assert_eq!(restored.output_file, None);
    }

    #[test]
    fn from_action_output_maps_all_fields() {
        use crate::constants::metadata_keys;
        let mut metadata = HashMap::new();
        metadata.insert(metadata_keys::COST_USD.to_string(), "0.05".to_string());
        metadata.insert(metadata_keys::NUM_TURNS.to_string(), "3".to_string());
        metadata.insert(metadata_keys::DURATION_MS.to_string(), "1200".to_string());
        metadata.insert(metadata_keys::INPUT_TOKENS.to_string(), "100".to_string());
        metadata.insert(metadata_keys::OUTPUT_TOKENS.to_string(), "200".to_string());
        metadata.insert(
            metadata_keys::CACHE_READ_INPUT_TOKENS.to_string(),
            "50".to_string(),
        );
        metadata.insert(
            metadata_keys::CACHE_CREATION_INPUT_TOKENS.to_string(),
            "25".to_string(),
        );
        let output = crate::traits::action_executor::ActionOutput {
            markers: vec!["m1".to_string()],
            context: Some("ctx".to_string()),
            result_text: Some("rt".to_string()),
            metadata: metadata.clone(),
            child_run_id: Some("child-1".to_string()),
            structured_output: Some(r#"{"ok":true}"#.to_string()),
        };
        let success = StepSuccess::from_action_output(
            &output,
            "review".to_string(),
            "ctx".to_string(),
            5,
            Some("/tmp/out".to_string()),
        );
        assert_eq!(success.step_name, "review");
        assert_eq!(success.result_text, Some("rt".to_string()));
        assert_eq!(
            success.metadata.get(metadata_keys::COST_USD),
            Some(&"0.05".to_string())
        );
        assert_eq!(
            success.metadata.get(metadata_keys::NUM_TURNS),
            Some(&"3".to_string())
        );
        assert_eq!(
            success.metadata.get(metadata_keys::DURATION_MS),
            Some(&"1200".to_string())
        );
        assert_eq!(success.markers, vec!["m1"]);
        assert_eq!(success.context, "ctx");
        assert_eq!(success.child_run_id, Some("child-1".to_string()));
        assert_eq!(success.iteration, 5);
        assert_eq!(
            success.structured_output,
            Some(r#"{"ok":true}"#.to_string())
        );
        assert_eq!(success.output_file, Some("/tmp/out".to_string()));
    }
}
