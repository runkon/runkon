//! The [`QueueHost`] trait: what the queue asks of the application that embeds it.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use runkon_pool::PoolKey;
use serde::{Deserialize, Serialize};

use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::item::{ItemRef, QueueItem};
use crate::phase::{PhaseDef, Phases};
use crate::wait::BlockerStatus;

/// What an item is, in the host's words, for people.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemLabel {
    /// A short title.
    pub title: String,
    /// The host's reference for it (an issue key, a URL), if any.
    pub reference: Option<String>,
}

/// The run a phase starts: the workflow and its inputs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhaseLaunch {
    /// The workflow to run.
    pub workflow: String,
    /// Its inputs.
    pub inputs: HashMap<String, String>,
}

/// The host's answer to an admission check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "admission", rename_all = "snake_case")]
pub enum Admission {
    /// The agent may claim the item.
    Admitted,
    /// Not now.
    Held {
        /// When to ask again, if the host knows.
        until: Option<DateTime<Utc>>,
        /// Why, in the host's words (a usage limit, a budget).
        reason: String,
    },
}

/// What the queue needs from the application that embeds it. `P` is the host's item data.
///
/// The trait uses runkon-queue, runkon-pool and runkon-flow types only, so the queue never
/// sees a host type. A host's own failures are returned as [`QueueError::Host`] (see
/// [`QueueError::host`] and [`QueueError::host_source`]).
///
/// The queue (and the runner built on it) calls these methods outside any store call, never
/// holding a store lock across them, so a host may read and write its own state, and the
/// queue's store, from them.
pub trait QueueHost<P>: Send + Sync {
    /// What `item` is, for people: in notifications, waits and listings.
    ///
    /// Called often and expected to be cheap, with no I/O; it can't fail.
    fn describe(&self, item: &QueueItem<P>) -> ItemLabel;

    /// The host's phases, in order. The queue builds item plans from them and looks up
    /// each phase's workflow and pool. Expected to return the same phases for the life of
    /// the host.
    fn phases(&self) -> &Phases;

    /// The workflow and inputs `item` runs in `phase`, called just before the queue starts
    /// the phase's run, after [`prepare`](Self::prepare).
    ///
    /// The default runs the phase's workflow with no inputs.
    fn launch(&self, item: &QueueItem<P>, phase: &PhaseDef) -> Result<PhaseLaunch, QueueError> {
        let _ = item;
        Ok(PhaseLaunch {
            workflow: phase.workflow.clone(),
            inputs: HashMap::new(),
        })
    }

    /// Whether `blocker`, one of `item`'s [`depends_on`](QueueItem::depends_on), is done.
    ///
    /// The queue asks only about [`ItemRef::External`] refs; it resolves
    /// [`ItemRef::Item`] itself. [`BlockerStatus::Unknown`] counts as not done, so the item
    /// keeps waiting. The default answers `Unknown` for everything.
    fn blocker(&self, item: &QueueItem<P>, blocker: &ItemRef) -> Result<BlockerStatus, QueueError> {
        let _ = (item, blocker);
        Ok(BlockerStatus::Unknown)
    }

    /// Whether an agent may claim `item` now to start a phase in `pool`, which runs
    /// agents (a usage limit, a budget).
    ///
    /// Called by [`claim_with_admission`](crate::claim_with_admission) before the store
    /// claim, only for an agent claimant and a phase that
    /// [runs agents](PhaseDef::runs_agents); a refusal changes nothing in the store. The
    /// default admits everything.
    fn admit(
        &self,
        item: &QueueItem<P>,
        pool: &PoolKey,
        now: DateTime<Utc>,
    ) -> Result<Admission, QueueError> {
        let _ = (item, pool, now);
        Ok(Admission::Admitted)
    }

    /// Deliver `event` (to people, a log, a webhook).
    ///
    /// Called with the events a transition or a store call returned, after the write they
    /// report has been stored, at most once per event and in the order they happened. A failure is reported to the caller
    /// but undoes nothing. The default drops the event.
    fn notify(&self, event: &QueueEvent) -> Result<(), QueueError> {
        let _ = event;
        Ok(())
    }

    /// Set up before `item` starts a run in `phase` (check out a branch, create a
    /// worktree), and return extra inputs for the run, merged over
    /// [`launch`](Self::launch)'s.
    ///
    /// Called once per run start, while the item's claim is held. It may be called again
    /// for the same phase when the phase runs again, so it should be idempotent. An error
    /// stops the start. The default does nothing.
    fn prepare(
        &self,
        item: &QueueItem<P>,
        phase: &PhaseDef,
    ) -> Result<HashMap<String, String>, QueueError> {
        let _ = (item, phase);
        Ok(HashMap::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::item;

    struct Minimal(Phases);

    impl QueueHost<()> for Minimal {
        fn describe(&self, item: &QueueItem<()>) -> ItemLabel {
            ItemLabel {
                title: format!("item {}", item.id),
                reference: None,
            }
        }

        fn phases(&self) -> &Phases {
            &self.0
        }
    }

    fn host() -> Minimal {
        Minimal(Phases::new(vec![PhaseDef::new("run", "wf", "agent")]).unwrap())
    }

    #[test]
    fn defaults_launch_the_phase_workflow_and_admit_everything() {
        let host = host();
        let it = item();
        let def = host.phases().as_slice()[0].clone();
        let launch = host.launch(&it, &def).unwrap();
        assert_eq!(launch.workflow, "wf");
        assert!(launch.inputs.is_empty());
        assert_eq!(
            host.admit(&it, &def.pool, crate::test_util::t0()).unwrap(),
            Admission::Admitted
        );
        assert!(host.prepare(&it, &def).unwrap().is_empty());
        assert!(host.notify(&QueueEvent::Empty).is_ok());
        assert_eq!(
            host.blocker(&it, &ItemRef::external("pr", "1")).unwrap(),
            BlockerStatus::Unknown
        );
        assert!(host.describe(&it).title.starts_with("item "));
    }

    #[test]
    fn a_host_is_usable_as_a_trait_object() {
        let host = host();
        let dyn_host: &dyn QueueHost<()> = &host;
        assert_eq!(dyn_host.phases().as_slice().len(), 1);
    }
}
