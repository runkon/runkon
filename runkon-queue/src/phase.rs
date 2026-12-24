//! The host's phases: each with a workflow and the pool its start needs.

use std::collections::HashSet;
use std::fmt;

use runkon_pool::PoolKey;
use serde::{Deserialize, Serialize};

use crate::error::QueueError;
use crate::placement::Placement;

/// The name of a phase, such as `check`, `run` or `finish`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(transparent)]
pub struct PhaseName(String);

impl PhaseName {
    /// A phase name from its text.
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    /// The name's text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for PhaseName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for PhaseName {
    fn from(name: &str) -> Self {
        Self::new(name)
    }
}

impl From<String> for PhaseName {
    fn from(name: String) -> Self {
        Self::new(name)
    }
}

/// One phase the host defines: the workflow an item runs in it and the pool its start
/// needs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct PhaseDef {
    /// The phase's name, unique among the host's phases.
    pub name: PhaseName,
    /// The workflow an item runs in this phase.
    pub workflow: String,
    /// The pool a phase start takes a place in, unless the host chooses another for the item
    /// with [`QueueHost::pool`](crate::QueueHost::pool).
    pub pool: PoolKey,
    /// Whether the phase runs agents, so a claim by an agent goes through the host's
    /// admission check ([`QueueHost::admit`](crate::QueueHost::admit)) and a usage hold
    /// applies.
    pub runs_agents: bool,
    /// Whether an item may skip the phase. A required phase is in every item's plan.
    pub optional: bool,
    /// Whether the phase drains approved work (a host's merge): it may still start, and
    /// its suspended runs may still be granted a place, while the runner is paused with
    /// [`PauseAllow::FinishPhases`](crate::PauseAllow::FinishPhases) or
    /// [`PauseAllow::StartedRunsAndFinishPhases`](crate::PauseAllow::StartedRunsAndFinishPhases).
    #[serde(default)]
    pub finishing: bool,
    /// Whether the phase's ending is remembered by the host's
    /// [`subject`](crate::QueueHost::subject) and
    /// [`fingerprint`](crate::QueueHost::fingerprint), and reused, with no run, until the
    /// fingerprint changes. See [`remember`](crate::remember).
    #[serde(default)]
    pub remembered: bool,
    /// Whether an item gives its place in the phase's pool back while its run, or a run nested
    /// in it, waits at a gate for a person, so other items can start the phase meanwhile. Once
    /// the gate is answered, the run does nothing until it has a place again, ahead of every
    /// item that hasn't started the phase.
    ///
    /// The run's workflow must cope with what the other items did in between, such as a base
    /// branch that moved;
    /// [`keeps_place_at_gates`](crate::QueueHost::keeps_place_at_gates) exempts an item whose
    /// workflow can't. No effect on a phase that [runs agents](Self::runs_agents), whose run
    /// gives its place back at every gate already.
    #[serde(default)]
    pub yields_at_gates: bool,
    /// Whether the phase comes before the item's real work, so that being in it doesn't count
    /// as a start for [`Placement::BeforeUnstarted`]
    /// ([`Phases::before_unstarted`] collects the marks). The runner treats the phase as any
    /// other. No effect on a phase that comes after one without the mark.
    #[serde(default)]
    pub preparatory: bool,
    /// How many times an item may be [sent back](crate::RunVerdict::SendBack) to this phase
    /// before the next send-back parks it for a person, with that send-back's kind and
    /// text. Counted per item, since it was enqueued or a person last retried it.
    /// [`DEFAULT_MAX_SEND_BACKS`] unless the host sets it; `0` parks the item at every
    /// send-back to the phase.
    #[serde(default = "default_max_send_backs")]
    pub max_send_backs: u32,
}

/// How many times an item may be sent back to a phase, unless the phase says otherwise
/// ([`PhaseDef::max_send_backs`]).
pub const DEFAULT_MAX_SEND_BACKS: u32 = 3;

fn default_max_send_backs() -> u32 {
    DEFAULT_MAX_SEND_BACKS
}

impl PhaseDef {
    /// A required phase that runs no agents.
    pub fn new(
        name: impl Into<PhaseName>,
        workflow: impl Into<String>,
        pool: impl Into<PoolKey>,
    ) -> Self {
        Self {
            name: name.into(),
            workflow: workflow.into(),
            pool: pool.into(),
            runs_agents: false,
            optional: false,
            finishing: false,
            remembered: false,
            yields_at_gates: false,
            preparatory: false,
            max_send_backs: DEFAULT_MAX_SEND_BACKS,
        }
    }

    /// The phase, marked as running agents.
    pub fn running_agents(mut self) -> Self {
        self.runs_agents = true;
        self
    }

    /// The phase, marked as one an item may skip.
    pub fn optional(mut self) -> Self {
        self.optional = true;
        self
    }

    /// The phase, marked as [finishing](Self::finishing()): it may still start while the
    /// runner is paused with an `allow` that permits
    /// [finishing phases](crate::PauseAllow::finish_phases).
    pub fn finishing(mut self) -> Self {
        self.finishing = true;
        self
    }

    /// The phase, marked as [remembered](Self::remembered()): once its run completes and the
    /// item advances or is parked for a person, the same input isn't run again, unless the
    /// host says not to remember the advance
    /// ([`RunVerdict::advance_unremembered`](crate::RunVerdict::advance_unremembered)).
    pub fn remembered(mut self) -> Self {
        self.remembered = true;
        self
    }

    /// The phase, marked as [giving its place back](Self::yields_at_gates) while its run waits
    /// at a gate for a person.
    pub fn yielding_at_gates(mut self) -> Self {
        self.yields_at_gates = true;
        self
    }

    /// The phase, marked as [preparatory](Self::preparatory()): an item that has only been in
    /// such phases hasn't started, for [`Placement::BeforeUnstarted`].
    pub fn preparatory(mut self) -> Self {
        self.preparatory = true;
        self
    }

    /// The phase, letting an item be [sent back](crate::RunVerdict::SendBack) to it at most
    /// `max` times before the next send-back parks it for a person
    /// ([`max_send_backs`](Self::max_send_backs)).
    pub fn with_max_send_backs(mut self, max: u32) -> Self {
        self.max_send_backs = max;
        self
    }
}

/// The host's phases, in the order every item goes through them. Validated: at least one
/// phase, unique names, and a workflow for each.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Phases(Vec<PhaseDef>);

impl Phases {
    /// The phases, in order.
    ///
    /// Errors: [`QueueError::InvalidPhases`] when there are none, a name repeats, or a
    /// workflow or name is empty.
    pub fn new(defs: Vec<PhaseDef>) -> Result<Self, QueueError> {
        if defs.is_empty() {
            return Err(QueueError::InvalidPhases("no phases".into()));
        }
        let mut seen = HashSet::new();
        for def in &defs {
            if def.name.as_str().is_empty() {
                return Err(QueueError::InvalidPhases("a phase has no name".into()));
            }
            if def.workflow.is_empty() {
                return Err(QueueError::InvalidPhases(format!(
                    "phase {} has no workflow",
                    def.name
                )));
            }
            if !seen.insert(&def.name) {
                return Err(QueueError::InvalidPhases(format!(
                    "phase {} is defined twice",
                    def.name
                )));
            }
        }
        Ok(Self(defs))
    }

    /// The phase called `name`, if the host defines one.
    pub fn get(&self, name: &PhaseName) -> Option<&PhaseDef> {
        self.0.iter().find(|d| &d.name == name)
    }

    /// The phases, in order.
    pub fn as_slice(&self) -> &[PhaseDef] {
        &self.0
    }

    /// The placement directly ahead of the first item that hasn't started, where the phases
    /// marked [preparatory](PhaseDef::preparatory()) don't count as a start.
    pub fn before_unstarted(&self) -> Placement {
        Placement::BeforeUnstarted {
            preparatory: self
                .0
                .iter()
                .filter(|d| d.preparatory)
                .map(|d| d.name.clone())
                .collect(),
        }
    }

    /// An item's phase plan: every phase in order, minus the optional ones in `skip`.
    ///
    /// Errors: [`QueueError::UnknownPhase`] for a name in `skip` the host doesn't define,
    /// and [`QueueError::InvalidPhases`] for a required phase in `skip` or a plan left
    /// empty.
    pub fn plan(&self, skip: &[PhaseName]) -> Result<Vec<PhaseName>, QueueError> {
        for name in skip {
            let def = self
                .get(name)
                .ok_or_else(|| QueueError::UnknownPhase(name.clone()))?;
            if !def.optional {
                return Err(QueueError::InvalidPhases(format!(
                    "phase {name} is required and can't be skipped"
                )));
            }
        }
        let plan: Vec<PhaseName> = self
            .0
            .iter()
            .filter(|d| !skip.contains(&d.name))
            .map(|d| d.name.clone())
            .collect();
        if plan.is_empty() {
            return Err(QueueError::InvalidPhases(
                "the plan skips every phase".into(),
            ));
        }
        Ok(plan)
    }

    /// Check an item's plan against the host's phases: not empty, every name known, in the
    /// host's order with no repeats, and every required phase present.
    ///
    /// Errors: [`QueueError::UnknownPhase`] or [`QueueError::InvalidPhases`].
    pub fn check_plan(&self, plan: &[PhaseName]) -> Result<(), QueueError> {
        if plan.is_empty() {
            return Err(QueueError::InvalidPhases("the plan is empty".into()));
        }
        let mut last: Option<usize> = None;
        for name in plan {
            let index = self
                .0
                .iter()
                .position(|d| &d.name == name)
                .ok_or_else(|| QueueError::UnknownPhase(name.clone()))?;
            if last.is_some_and(|l| index <= l) {
                return Err(QueueError::InvalidPhases(format!(
                    "phase {name} is out of order or repeated"
                )));
            }
            last = Some(index);
        }
        if let Some(missing) = self
            .0
            .iter()
            .find(|d| !d.optional && !plan.contains(&d.name))
        {
            return Err(QueueError::InvalidPhases(format!(
                "required phase {} is missing",
                missing.name
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn phases() -> Phases {
        Phases::new(vec![
            PhaseDef::new("check", "check-ticket", "check").optional(),
            PhaseDef::new("run", "ticket-to-pr", "agent").running_agents(),
            PhaseDef::new(
                "finish",
                "verify-and-merge",
                PoolKey::scoped("merge", "repo/main"),
            ),
        ])
        .expect("valid phases")
    }

    fn names(names: &[&str]) -> Vec<PhaseName> {
        names.iter().map(|n| PhaseName::new(*n)).collect()
    }

    #[test]
    fn phase_def_builders() {
        let def = PhaseDef::new("run", "wf", "agent")
            .running_agents()
            .optional()
            .finishing()
            .remembered();
        assert!(def.runs_agents && def.optional && def.finishing && def.remembered);
        assert_eq!(def.pool, PoolKey::new("agent"));
        let def = PhaseDef::new("run", "wf", "agent");
        assert!(!def.runs_agents && !def.optional && !def.finishing && !def.remembered);
    }

    #[test]
    fn a_phase_takes_three_send_backs_unless_it_says_otherwise() {
        let def = PhaseDef::new("run", "wf", "agent");
        assert_eq!(def.max_send_backs, DEFAULT_MAX_SEND_BACKS);
        assert_eq!(DEFAULT_MAX_SEND_BACKS, 3);
        assert_eq!(def.clone().with_max_send_backs(1).max_send_backs, 1);
        let mut json = serde_json::to_value(def).unwrap();
        assert!(json
            .as_object_mut()
            .unwrap()
            .remove("max_send_backs")
            .is_some());
        let read: PhaseDef = serde_json::from_value(json).unwrap();
        assert_eq!(read.max_send_backs, DEFAULT_MAX_SEND_BACKS);
    }

    #[test]
    fn a_stored_phase_def_without_finishing_reads_as_not_finishing() {
        let def: PhaseDef = serde_json::from_value(serde_json::json!({
            "name": "run",
            "workflow": "wf",
            "pool": "agent",
            "runs_agents": false,
            "optional": false,
        }))
        .unwrap();
        assert!(!def.finishing);
    }

    #[test]
    fn a_stored_phase_def_without_remembered_reads_as_not_remembered() {
        let mut json = serde_json::to_value(PhaseDef::new("run", "wf", "agent")).unwrap();
        assert!(json.as_object_mut().unwrap().remove("remembered").is_some());
        let def: PhaseDef = serde_json::from_value(json).unwrap();
        assert!(!def.remembered);
    }

    #[test]
    fn a_phase_keeps_its_places_at_gates_unless_marked() {
        let def = PhaseDef::new("finish", "wf", "merge");
        assert!(!def.yields_at_gates);
        let mut json = serde_json::to_value(def.yielding_at_gates()).unwrap();
        let def: PhaseDef = serde_json::from_value(json.clone()).unwrap();
        assert!(def.yields_at_gates);

        // Stored before the field existed.
        assert!(json
            .as_object_mut()
            .unwrap()
            .remove("yields_at_gates")
            .is_some());
        let def: PhaseDef = serde_json::from_value(json).unwrap();
        assert!(!def.yields_at_gates);
    }

    #[test]
    fn a_phase_counts_as_a_start_unless_marked_preparatory() {
        let def = PhaseDef::new("check", "wf", "check");
        assert!(!def.preparatory);
        let mut json = serde_json::to_value(def.preparatory()).unwrap();
        let def: PhaseDef = serde_json::from_value(json.clone()).unwrap();
        assert!(def.preparatory);

        // Stored before the field existed.
        assert!(json
            .as_object_mut()
            .unwrap()
            .remove("preparatory")
            .is_some());
        let def: PhaseDef = serde_json::from_value(json).unwrap();
        assert!(!def.preparatory);
    }

    #[test]
    fn before_unstarted_names_the_preparatory_phases() {
        assert_eq!(
            phases().before_unstarted(),
            Placement::BeforeUnstarted {
                preparatory: vec![]
            }
        );
        let marked = Phases::new(vec![
            PhaseDef::new("check", "w", "p").preparatory(),
            PhaseDef::new("prepare", "w", "p").preparatory(),
            PhaseDef::new("run", "w", "p"),
        ])
        .unwrap();
        assert_eq!(
            marked.before_unstarted(),
            Placement::BeforeUnstarted {
                preparatory: names(&["check", "prepare"])
            }
        );
    }

    #[test]
    fn phases_are_validated() {
        assert!(matches!(
            Phases::new(vec![]),
            Err(QueueError::InvalidPhases(_))
        ));
        assert!(matches!(
            Phases::new(vec![
                PhaseDef::new("a", "w", "p"),
                PhaseDef::new("a", "w", "p")
            ]),
            Err(QueueError::InvalidPhases(_))
        ));
        assert!(matches!(
            Phases::new(vec![PhaseDef::new("a", "", "p")]),
            Err(QueueError::InvalidPhases(_))
        ));
        assert!(matches!(
            Phases::new(vec![PhaseDef::new("", "w", "p")]),
            Err(QueueError::InvalidPhases(_))
        ));
    }

    #[test]
    fn get_finds_a_phase_by_name() {
        let p = phases();
        assert_eq!(
            p.get(&"run".into()).map(|d| d.workflow.as_str()),
            Some("ticket-to-pr")
        );
        assert!(p.get(&"deploy".into()).is_none());
        assert_eq!(p.as_slice().len(), 3);
    }

    #[test]
    fn plan_skips_only_optional_phases() {
        let p = phases();
        assert_eq!(p.plan(&[]).unwrap(), names(&["check", "run", "finish"]));
        assert_eq!(
            p.plan(&names(&["check"])).unwrap(),
            names(&["run", "finish"])
        );
        assert!(matches!(
            p.plan(&names(&["run"])),
            Err(QueueError::InvalidPhases(_))
        ));
        assert!(matches!(
            p.plan(&names(&["deploy"])),
            Err(QueueError::UnknownPhase(_))
        ));
    }

    #[test]
    fn plan_refuses_to_skip_everything() {
        let p = Phases::new(vec![PhaseDef::new("only", "w", "p").optional()]).unwrap();
        assert!(matches!(
            p.plan(&names(&["only"])),
            Err(QueueError::InvalidPhases(_))
        ));
    }

    #[test]
    fn check_plan_wants_known_ordered_complete_plans() {
        let p = phases();
        assert!(p.check_plan(&names(&["check", "run", "finish"])).is_ok());
        assert!(p.check_plan(&names(&["run", "finish"])).is_ok());
        assert!(matches!(
            p.check_plan(&[]),
            Err(QueueError::InvalidPhases(_))
        ));
        assert!(matches!(
            p.check_plan(&names(&["run", "deploy"])),
            Err(QueueError::UnknownPhase(_))
        ));
        assert!(matches!(
            p.check_plan(&names(&["finish", "run"])),
            Err(QueueError::InvalidPhases(_))
        ));
        assert!(matches!(
            p.check_plan(&names(&["run", "run", "finish"])),
            Err(QueueError::InvalidPhases(_))
        ));
        assert!(matches!(
            p.check_plan(&names(&["check", "finish"])),
            Err(QueueError::InvalidPhases(_))
        ));
    }
}
