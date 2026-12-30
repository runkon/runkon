//! The [`QueueHost`] trait: what the queue asks of the application that embeds it.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use runkon_flow::types::{GatePlace, WorkflowExecConfig, WorkflowRun};
use runkon_pool::{Place, PoolKey};
use serde::{Deserialize, Serialize};

use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::item::{ItemRef, QueueItem};
use crate::phase::{PhaseDef, PhaseName, Phases};
use crate::send_back::SendBackReason;
use crate::wait::BlockerStatus;

/// The lowest priority the runner gives a waiter from the host's
/// [`pool_priority`](QueueHost::pool_priority): an answer below it is raised to it.
///
/// The values below are kept for runs whose gate was answered and that wait for the place
/// they gave back: they wait with `i64::MIN` plus their item's position, so they go ahead of
/// every waiter the host ranks, one ranked at `i64::MIN` included. A pool orders its waiters
/// by priority and then by how long they waited, with nothing above priority, so this floor
/// is what keeps them first.
pub const HOST_PRIORITY_MIN: i64 = i64::MIN / 2;

/// `priority`, a host's [`pool_priority`](QueueHost::pool_priority) answer, raised to
/// [`HOST_PRIORITY_MIN`] when below it.
pub(crate) fn floor_priority(priority: i64) -> i64 {
    priority.max(HOST_PRIORITY_MIN)
}

/// What an item is, in the host's words, for people.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct ItemLabel {
    /// A short title.
    pub title: String,
    /// The host's reference for it (an issue key, a URL), if any.
    pub reference: Option<String>,
}

/// The run a phase starts: the workflow and its inputs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct PhaseLaunch {
    /// The workflow to run.
    pub workflow: String,
    /// Its inputs.
    pub inputs: HashMap<String, String>,
}

runkon_pool::__schema_twin! {
    /// The host's answer to an admission check.
    ///
    /// A client must accept an `admission` it doesn't know.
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
}

runkon_pool::__schema_twin! {
    /// The host's answer to [`QueueHost::may_start`]: whether the runner may start an item's
    /// phase now.
    ///
    /// A client must accept a `gate` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "gate", rename_all = "snake_case")]
    #[non_exhaustive]
    pub enum StartGate {
        /// The item may start once its pool has a place for it.
        Go,
        /// Skip this item this poll, with no claim, no attempt and no effect on other items
        /// or the pool. It keeps its place in the queue's order, and is asked about again
        /// next poll.
        NotYet {
            /// Why, in the host's words. [`Runner::start_holds`](crate::Runner::start_holds)
            /// reports it, for [`WaitFacts::host_hold`](crate::WaitFacts::host_hold).
            reason: String,
        },
    }
}

runkon_pool::__schema_twin! {
    /// The host's answer to [`QueueHost::run_ended`] and [`QueueHost::run_missing`]: what the
    /// runner does with an item whose phase's run ended or is missing.
    ///
    /// A client must accept a `verdict` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "verdict", rename_all = "snake_case")]
    #[non_exhaustive]
    pub enum RunVerdict {
        /// What the runner does on its own: move the item on when the run completed, fail
        /// the phase (and run it again up to the item's `max_attempts`) when it failed, was
        /// cancelled or is missing, and park the item as
        /// [`ParkReason::NeedsPerson`](crate::ParkReason::NeedsPerson) with the kind
        /// `stopped` when it stopped.
        Default,
        /// Move the item to its next phase, or finish it, whatever the run's status.
        Advance {
            /// Text for people about the ending, such as what a check looked at or assumed.
            /// Stored with the result when the phase is
            /// [remembered](PhaseDef::remembered()) and the run completed, and ignored
            /// otherwise, or when `remember` is false. The queue never acts on it.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            note: Option<String>,
            /// Whether a [remembered](PhaseDef::remembered()) phase keeps this ending.
            /// `true` when absent from JSON.
            ///
            /// `false` is for a completed run that gave no answer worth keeping, such as a
            /// check that ended without a verdict. The item moves on, but nothing is stored
            /// and `note` is dropped, so the same input runs the phase next time. A result
            /// stored earlier stays as it was, and is still reused while its fingerprint
            /// matches.
            ///
            /// It changes nothing in a phase that isn't remembered, or for a run that didn't
            /// complete: neither stores anything.
            #[serde(default = "default_true", skip_serializing_if = "is_true")]
            remember: bool,
        },
        /// Park the item for a person, as
        /// [`ParkReason::NeedsPerson`](crate::ParkReason::NeedsPerson) with `reason` as its
        /// `message`. The phase keeps its run and no attempt is recorded.
        Park {
            /// The host's label for the request, such as `already_fixed` or `hold_merge`, so
            /// it can offer the right action without parsing `reason`.
            kind: String,
            /// What the person is told.
            reason: String,
        },
        /// Park the item as failed, as [`ParkReason::Failed`](crate::ParkReason::Failed),
        /// with no retry. The phase keeps its run and no attempt is recorded.
        Fail {
            /// What went wrong.
            error: String,
        },
        /// The run will come back (a resume the host will do): keep the item in this phase
        /// with its claim and place, start no other run, count no attempt, and ask again at
        /// every poll while the run stays ended.
        Wait,
        /// Send the item back to the earlier phase `phase`, where it waits with no run and
        /// is never parked on the way. The item gets a [`SendBack`](crate::SendBack) record
        /// of `reason`, with the phase it came from, this run and the time, on its
        /// [`send_backs`](crate::QueueItem::send_backs), which the host hands to the phase's
        /// next run. The item's place and claim are given back, no attempt is counted, the
        /// earlier phase starts with fresh attempts, the item keeps its position, and the
        /// phases that run again reuse no [remembered](PhaseDef::remembered()) result on
        /// this pass. Nothing is stored for this run's ending. A
        /// [`QueueEvent::ItemSentBack`] reports it.
        ///
        /// `phase` must be one of the item's phases and come before the current one, and
        /// `reason`'s kind and text must not be empty. Otherwise the item is parked as
        /// [`ParkReason::Failed`](crate::ParkReason::Failed) with the error
        /// ([`QueueError::InvalidSendBack`]'s text). Past the phase's
        /// [`max_send_backs`](PhaseDef::max_send_backs) the item is parked for a person
        /// instead, as [`ParkReason::NeedsPerson`](crate::ParkReason::NeedsPerson) with
        /// `reason`'s kind and text. See [`send_back`](crate::send_back).
        SendBack {
            /// The earlier phase the item goes back to.
            phase: PhaseName,
            /// Why, which the record keeps.
            reason: SendBackReason,
        },
    }
}

impl RunVerdict {
    /// An [`Advance`](Self::Advance) with no note, which a remembered phase keeps.
    pub fn advance() -> Self {
        Self::Advance {
            note: None,
            remember: true,
        }
    }

    /// An [`Advance`](Self::Advance) with `note`, which a remembered phase keeps.
    pub fn advance_with_note(note: impl Into<String>) -> Self {
        Self::Advance {
            note: Some(note.into()),
            remember: true,
        }
    }

    /// An [`Advance`](Self::Advance) that isn't remembered: the item moves on, and a
    /// remembered phase stores nothing.
    pub fn advance_unremembered() -> Self {
        Self::Advance {
            note: None,
            remember: false,
        }
    }

    /// A [`SendBack`](Self::SendBack) to `phase` of `kind` with `text`, no details, going on
    /// from the work that is there. Build a [`SendBackReason`] for details or a fresh start.
    pub fn send_back(
        phase: impl Into<PhaseName>,
        kind: impl Into<String>,
        text: impl Into<String>,
    ) -> Self {
        Self::SendBack {
            phase: phase.into(),
            reason: SendBackReason::new(kind, text),
        }
    }
}

fn default_true() -> bool {
    true
}

/// Takes a reference because serde's `skip_serializing_if` passes one.
fn is_true(value: &bool) -> bool {
    *value
}

runkon_pool::__schema_twin! {
    /// The host's answer to [`QueueHost::start_failed`]: what the runner does with an item
    /// whose phase's run could not be started.
    ///
    /// A client must accept a `verdict` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "verdict", rename_all = "snake_case")]
    #[non_exhaustive]
    pub enum StartVerdict {
        /// What the runner does on its own: count the failure, try again, and park the item
        /// once the count reaches its `max_attempts`.
        ///
        /// With no run created, the failure is an attempt of the item like any other. Failed
        /// starts of a created run have a count of their own
        /// ([`StartTries::failed`](crate::StartTries::failed)), apart from the item's
        /// attempts; at the limit the item is parked as
        /// [`ParkReason::Failed`](crate::ParkReason::Failed).
        Default,
        /// Park the item as failed now, as [`ParkReason::Failed`](crate::ParkReason::Failed).
        /// No attempt is recorded.
        Fail {
            /// What went wrong.
            error: String,
        },
        /// Park the item for a person now, as
        /// [`ParkReason::NeedsPerson`](crate::ParkReason::NeedsPerson) with `reason` as its
        /// `message`. No attempt is recorded.
        Park {
            /// The host's label for the request, so it can offer the right action without
            /// parsing `reason`.
            kind: String,
            /// What the person is told.
            reason: String,
        },
        /// Go on without the phase: move the item to its next phase, or finish it. Nothing
        /// is stored for a [remembered](PhaseDef::remembered()) phase.
        Skip {
            /// Text for people about why the item goes on. Logged, and carried by
            /// [`QueueEvent::PhaseSkipped`]; not stored.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            note: Option<String>,
        },
    }
}

runkon_pool::__schema_twin! {
    /// How the runner starts a phase's run: what a host passes to the engine.
    ///
    /// [`apply`](Self::apply) sets the engine's fields on the run's
    /// [`WorkflowExecConfig`], so a host's [`QueueHost::start_run`] is: build the run's
    /// execution state, call `start.apply(&mut state.exec_config)`, and run it with
    /// `FlowEngine::run` in a new process or thread.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct RunStart {
        /// The workflow and inputs (the host's [`launch`](QueueHost::launch) with
        /// [`prepare`](QueueHost::prepare)'s inputs merged over them).
        pub launch: PhaseLaunch,
        /// The item's place, which the run takes over when it starts
        /// ([`WorkflowExecConfig::start_place`]): set for a phase that
        /// [runs agents](PhaseDef::runs_agents), so the run holds the item's place.
        pub start_place: Option<Place>,
        /// The pool the run's agent steps use ([`WorkflowExecConfig::agent_pool`]): the
        /// item's [pool](QueueHost::pool) for a phase that runs agents (`check` for a check).
        /// For any other phase it is [`NO_AGENT_POOL`](runkon_flow::types::NO_AGENT_POOL), an
        /// empty key that names no pool: the agent steps take no place beyond the one the
        /// item holds. The runner never passes `None`, which means the engine's agent pool.
        pub agent_pool: Option<PoolKey>,
        /// The priority the run's pool waits rank by
        /// ([`WorkflowExecConfig::pool_priority`]): the host's
        /// [`pool_priority`](QueueHost::pool_priority) for the item and the phase it starts
        /// (the item's position by default).
        pub pool_priority: i64,
        /// The item's place, which the run gives back while it waits at a gate for a person
        /// ([`WorkflowExecConfig::gate_place`]): set for a phase that
        /// [yields at gates](PhaseDef::yields_at_gates), unless the host
        /// [exempts](QueueHost::keeps_place_at_gates) the item.
        #[serde(default)]
        pub gate_place: Option<GatePlace>,
    }
}

impl RunStart {
    /// Set `start_place`, `agent_pool`, `pool_priority` and `gate_place` on `config`.
    pub fn apply(&self, config: &mut WorkflowExecConfig) {
        config.start_place = self.start_place.clone();
        config.agent_pool = self.agent_pool.clone();
        config.pool_priority = self.pool_priority;
        config.gate_place = self.gate_place.clone();
    }
}

runkon_pool::__schema_twin! {
    /// Why the runner resumes a run.
    ///
    /// A client must accept a `reason` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "reason", rename_all = "snake_case")]
    pub enum ResumeReason {
        /// The run suspended on a full pool, and the runner granted it a place there; the
        /// run takes it at its waiting step.
        Granted {
            /// The pool.
            pool: PoolKey,
        },
        /// The run's engine died (its lease ran out while it was running); the run was
        /// marked `needs_resume`.
        Died,
        /// A person retried the item's phase choosing to resume its run, from `step` or from
        /// the step that stopped it.
        Retried {
            /// The step to resume from; `None` re-runs the step that stopped the run.
            step: Option<String>,
        },
        /// A person resumed the paused run (`RunOps::resume`, which cleared its pause
        /// request); it goes on from the step it paused before.
        Unpaused,
    }
}

runkon_pool::__schema_twin! {
    /// How the runner resumes a run: what a host passes to the engine.
    ///
    /// The runner always names the **root** of a run tree: resume it with
    /// `FlowEngine::resume`, which resumes the suspended or dead descendant.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct RunResume {
        /// Why.
        pub reason: ResumeReason,
        /// The priority the run's pool waits rank by: the host's
        /// [`pool_priority`](QueueHost::pool_priority) for its item and the phase the item is
        /// in (the item's position by default). A run whose gate was answered resumes with
        /// its item's position, without asking the host. A run of no item resumes with the
        /// priority it waited with, or 0 after its engine died.
        pub pool_priority: i64,
        /// The pool the run's agent steps use, as in [`RunStart::agent_pool`]: the item's
        /// pool for a phase that runs agents, and
        /// [`NO_AGENT_POOL`](runkon_flow::types::NO_AGENT_POOL) for any other phase. `None`
        /// for a run that belongs to no item: its agent steps use the engine's agent pool.
        pub agent_pool: Option<PoolKey>,
        /// A place the run takes over when it resumes: the item's place, when a person
        /// retried a phase that runs agents by resuming its run.
        pub start_place: Option<Place>,
        /// The item's place, which the run gives back while it waits at a gate for a person,
        /// as in [`RunStart::gate_place`].
        #[serde(default)]
        pub gate_place: Option<GatePlace>,
    }
}

impl RunResume {
    /// A resume with no start place. `gate_place` is that of the run's item
    /// ([`QueueItem::gate_place`]).
    pub(crate) fn new(
        reason: ResumeReason,
        pool_priority: i64,
        agent_pool: Option<PoolKey>,
        gate_place: Option<GatePlace>,
    ) -> Self {
        Self {
            reason,
            pool_priority,
            agent_pool,
            start_place: None,
            gate_place,
        }
    }

    /// Set `start_place`, `agent_pool`, `pool_priority` and `gate_place` on `config`.
    pub fn apply(&self, config: &mut WorkflowExecConfig) {
        config.start_place = self.start_place.clone();
        config.agent_pool = self.agent_pool.clone();
        config.pool_priority = self.pool_priority;
        config.gate_place = self.gate_place.clone();
    }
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
    /// When the item was [sent back](RunVerdict::SendBack) to this phase, its
    /// [`send_backs`](QueueItem::send_backs) (or
    /// [`send_backs_to(phase)`](QueueItem::send_backs_to)) say why; pass them to the run, so
    /// it doesn't end the same way again.
    ///
    /// An error stops the start, as one from [`prepare`](Self::prepare) does. What `prepare`
    /// says about a slow call and a lost runner lease holds here too. The default runs the
    /// phase's workflow with no inputs.
    fn launch(&self, item: &QueueItem<P>, phase: &PhaseDef) -> Result<PhaseLaunch, QueueError> {
        let _ = item;
        Ok(PhaseLaunch {
            workflow: phase.workflow.clone(),
            inputs: HashMap::new(),
        })
    }

    /// The pool `item` takes its place in for `phase`, such as one merge at a time per
    /// repository and branch (`merge:{repo}/{base}`). The default is the phase's own
    /// [`pool`](PhaseDef::pool).
    ///
    /// Return a concrete key that a [`PoolSpec`](runkon_pool::PoolSpec) sizes (by a pattern
    /// such as `merge:*`, say), never a pattern. Pools are independent: a full pool, or an
    /// [`admit`](Self::admit) refusal in it, holds back only the items this answers it for,
    /// not others in the same phase.
    ///
    /// **The answer must be stable while the item is in the phase.** A place already held
    /// is renewed and released under the key it was taken with, whatever this answers
    /// later, and an item still in line moves to the new pool's line. But a run that is
    /// already going may be resumed with the new key as its agent pool.
    ///
    /// The runner asks at every poll about each item that is otherwise ready to start,
    /// before [`may_start`](Self::may_start), and before it resumes a suspended or dead run
    /// of a phase that [runs agents](PhaseDef::runs_agents).
    /// [`claim_with_admission`](crate::claim_with_admission) asks too. So the method must
    /// be quick, since a slow answer delays every item, and repeatable.
    ///
    /// An error is logged, holds only this item (or its run) until the next poll and counts
    /// no attempt. An item it keeps from starting shows in
    /// [`Runner::start_holds`](crate::Runner::start_holds).
    ///
    /// A host that overrides this and shows its queue through `runkon-ops` gives
    /// `runkon_ops::OpsHost::pool` the same answer: that process has no `QueueHost`, and
    /// shows the phase's own pool for an item the runner hasn't lined up yet otherwise.
    fn pool(&self, item: &QueueItem<P>, phase: &PhaseDef) -> Result<PoolKey, QueueError> {
        let _ = item;
        Ok(phase.pool.clone())
    }

    /// Whether `item` keeps its place while its run waits at a gate for a person, although
    /// `phase` [gives it back](PhaseDef::yields_at_gates): for a run whose workflow can't
    /// handle what other items did meanwhile, such as a base branch that moved.
    ///
    /// The runner asks, about such phases only, as it starts the phase's run, and again when a
    /// person's retry resumes one. The answer is stored with the item and holds for that run,
    /// also under another runner. An error is logged and counts as `true`. The default answers
    /// `false`.
    fn keeps_place_at_gates(
        &self,
        item: &QueueItem<P>,
        phase: &PhaseDef,
    ) -> Result<bool, QueueError> {
        let _ = (item, phase);
        Ok(false)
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

    /// Whether the runner may start `item`'s `phase` at `now`, for a reason that concerns
    /// this item only (another item for the same repository is merging, say). To hold a
    /// whole pool, use [`admit`](Self::admit).
    ///
    /// On [`StartGate::NotYet`] the runner leaves the item out of its pool's line, gives
    /// back any claim and place an interrupted start left it, counts no attempt, and goes
    /// on to later items in the same poll.
    ///
    /// The runner asks at every poll about every item that is otherwise ready to start,
    /// whether or not its pool has room, and again just before it claims the item (before
    /// [`admit`](Self::admit) and [`prepare`](Self::prepare)), so a rule that depends on
    /// what else has started sees the starts made earlier in the same poll. The method must
    /// therefore be quick, since a slow answer delays every item, and repeatable.
    ///
    /// It isn't asked about an item that is parked, blocked, held by an `after` hold that
    /// applies to the phase (a hold on a later phase doesn't keep the item from its earlier
    /// ones, so the item is asked about those), claimed by someone else or held by a pause, nor before a suspended or dead run resumes, nor by
    /// [`claim_with_admission`](crate::claim_with_admission).
    ///
    /// An error is logged and counts as [`StartGate::NotYet`], with the error as the
    /// reason. The default answers [`StartGate::Go`].
    fn may_start(
        &self,
        item: &QueueItem<P>,
        phase: &PhaseDef,
        now: DateTime<Utc>,
    ) -> Result<StartGate, QueueError> {
        let _ = (item, phase, now);
        Ok(StartGate::Go)
    }

    /// The priority `item`'s pool waiters rank by in `phase`: lower goes first, and waiters
    /// of the same priority go in the order they started to wait. The default is the item's
    /// [position](QueueItem::position), so waiters follow the queue's order.
    ///
    /// The runner asks about every pool waiter it creates for a queue item:
    ///
    /// - the item's own wait for a place to start `phase`, as it lines the item up;
    /// - the run it starts, whose answer is [`RunStart::pool_priority`], and a run it resumes,
    ///   whose answer is [`RunResume::pool_priority`], with the phase the item is in. The
    ///   run's own waits for a place (an agent step's, say) rank by it;
    /// - at every poll, each waiter of the item (its own, or a suspended run of its phase's),
    ///   with the phase the item is in. Where the answer differs from the waiter's priority,
    ///   the runner changes it ([`PoolStore::set_priority`](runkon_pool::PoolStore::set_priority)),
    ///   so the next free place follows the host's current answer.
    ///
    /// `waiting_since` is when the waiter started to wait, given at the per-poll re-rank
    /// only, so a host can move up a wait that has gone on long. It is `None` when nothing
    /// waits yet: as the item lines up, and as a run starts or resumes. `now` is the poll's
    /// time.
    ///
    /// It isn't asked about a run whose gate was answered and that waits for the place it
    /// gave back at the gate ([`PhaseDef::yields_at_gates`]), nor about the item's wait for
    /// that place: they keep a priority below [`HOST_PRIORITY_MIN`], ahead of every answer.
    /// An answer below `HOST_PRIORITY_MIN`, `i64::MIN` included, is raised to it. Waiters
    /// of runs started outside the queue aren't the runner's, and it never asks about them.
    /// A holder is never preempted: a priority only orders the waiters.
    ///
    /// The runner asks often (for every waiter at every poll), so the method must be cheap,
    /// with no I/O, and it can't fail, as [`describe`](Self::describe).
    fn pool_priority(
        &self,
        item: &QueueItem<P>,
        phase: &PhaseDef,
        waiting_since: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> i64 {
        let _ = (phase, waiting_since, now);
        item.position
    }

    /// The host's lasting name for what `item` works on, such as a ticket or document id.
    ///
    /// The endings of [remembered](PhaseDef::remembered()) phases are stored by it, so they
    /// outlive the item: removed and queued again under the same subject, the work reuses
    /// them. It must give the same answer for the same work, and can't fail. The default is
    /// the item's id, so an ending is reused by that item only.
    fn subject(&self, item: &QueueItem<P>) -> String {
        item.id.to_string()
    }

    /// A fingerprint of everything `item`'s `phase` reads that the host can name (a hash of
    /// the ticket's text and fields, say), or `None` to remember and reuse nothing. Asked
    /// only about [remembered](PhaseDef::remembered()) phases.
    ///
    /// The runner asks at every poll about each item ready to start the phase, after
    /// [`may_start`](Self::may_start) lets it go, and again just before it claims the item.
    /// A stored [`RememberedResult`](crate::RememberedResult) with the same fingerprint is
    /// reused with no run, unless a person's retry put the item in the phase. Otherwise the
    /// phase runs, and its ending is stored under the fingerprint taken at the start, so an
    /// input that changes during the run is checked again. It also asks at every poll about
    /// each item parked on a remembered answer, and puts the item back in the phase when
    /// the fingerprint differs. So the method must be quick, since a slow answer delays
    /// every item, and repeatable.
    ///
    /// Leave out what the phase itself writes (a label the check adds): otherwise each run
    /// changes its own input, and a parked item runs the phase again and again. State that
    /// changes on its own, such as a blocker or a branch existing, belongs in
    /// [`blocker`](Self::blocker), [`may_start`](Self::may_start) or
    /// [`admit`](Self::admit), not here.
    ///
    /// On `None`, the phase runs and its ending isn't stored, and a parked item stays
    /// parked. An error is logged: before a start it holds the item for this poll, as an
    /// error from `may_start` does, and a parked item stays parked. The default is `None`.
    fn fingerprint(
        &self,
        item: &QueueItem<P>,
        phase: &PhaseDef,
    ) -> Result<Option<String>, QueueError> {
        let _ = (item, phase);
        Ok(None)
    }

    /// Whether an agent may claim `item` now to start a phase in `pool`, which runs
    /// agents (a usage limit, a budget). `pool` is the item's [`pool`](Self::pool) for the
    /// phase, or the one its run waits in.
    ///
    /// Called by the runner and by [`claim_with_admission`](crate::claim_with_admission)
    /// before the store claim, only for an agent claimant and a phase that
    /// [runs agents](PhaseDef::runs_agents); a refusal changes nothing in the store. The
    /// runner also asks before it resumes an item's run in such a pool, and a refusal holds
    /// that pool only. The default admits everything.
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

    /// Create the run `item` runs in `phase`, from `launch`, and return its id. Called by
    /// the runner while it holds the item's claim and place, before the item records the
    /// run as started.
    ///
    /// The item's [`send_backs`](QueueItem::send_backs) are every time it was
    /// [sent back](RunVerdict::SendBack), oldest first; they stay on the item through a
    /// failed start, a failed run that runs again, and a restart of the runner.
    ///
    /// Create the run record only (`RunStore::create_run`, `pending`): no process yet. The
    /// runner records the run on the item, then calls [`start_run`](Self::start_run). So a
    /// crash between the two leaves a pending run that the runner starts again, never a
    /// second run for one phase.
    ///
    /// When the runner lost its lease by the time this returns, it doesn't record the run and
    /// cancels it, if it is still `pending` and unleased; the new runner creates its own.
    ///
    /// An error stops the start, as one from [`prepare`](Self::prepare) does. **Return
    /// [`QueueError::Transient`] only when no run was created:** the runner calls this method
    /// again at the next poll, and knows nothing of a run whose id it wasn't given.
    fn create_run(
        &self,
        item: &QueueItem<P>,
        phase: &PhaseDef,
        launch: &PhaseLaunch,
    ) -> Result<String, QueueError>;

    /// Start the run `run_id` (made by [`create_run`](Self::create_run)) in a new process
    /// or thread, and return without waiting for it. Call
    /// [`RunStart::apply`] on the run's `WorkflowExecConfig` so it takes over the item's
    /// place and uses its agent pool.
    ///
    /// The runner calls it again for a run still `pending` and unleased after its
    /// `start_grace`, so it must be idempotent per run id: starting a run that a process
    /// already runs must do nothing (the engine refuses a run another engine owns).
    ///
    /// An error, or a run still pending and unleased after `start_grace`, is one failed start
    /// (an error and the grace after it are one, not two). The runner asks
    /// [`start_failed`](Self::start_failed) about it. On [`QueueError::Transient`] it neither
    /// asks nor counts, and starts the run again after each `start_grace`, for as long as this
    /// answers so: a host that wants a limit stops answering `Transient`.
    fn start_run(
        &self,
        item: &QueueItem<P>,
        phase: &PhaseDef,
        run_id: &str,
        start: &RunStart,
    ) -> Result<(), QueueError>;

    /// Resume the run `run_id`, the root of its run tree, with `FlowEngine::resume` in a
    /// new process or thread, and return without waiting for it. Call
    /// [`RunResume::apply`] on its `WorkflowExecConfig`.
    ///
    /// The runner calls it for a run that suspended on a full pool once it has granted the
    /// place ([`ResumeReason::Granted`]), for a run whose engine died
    /// ([`ResumeReason::Died`]), including runs started outside the queue, and for a
    /// person's retry that resumes a run ([`ResumeReason::Retried`]), and for a paused run a
    /// person resumed ([`ResumeReason::Unpaused`]). Right before each, it
    /// checks that it still holds its own lease, and calls nothing when it doesn't.
    fn resume_run(&self, run_id: &str, resume: &RunResume) -> Result<(), QueueError>;

    /// What to do with `item` now that `run`, its run in `phase`, has ended. The runner
    /// asks before it acts on a run that is `completed`, `failed`, `cancelled` or `stopped`,
    /// so check the run's status before answering anything but [`RunVerdict::Default`].
    ///
    /// For a run the store no longer has, it asks [`run_missing`](Self::run_missing)
    /// instead. It doesn't ask about a run it gave up resuming
    /// ([`ParkReason::RunDied`](crate::ParkReason::RunDied)). Nor does it ask during its
    /// `start_grace` after a person's retry resumed a failed or stopped run, while the run
    /// still shows its old ending.
    ///
    /// It asks at every poll while the answer is [`RunVerdict::Wait`], and again when
    /// storing the outcome failed, so the method must be repeatable. It runs on the
    /// runner's poll, so it must be quick.
    ///
    /// In a [remembered](PhaseDef::remembered()) phase, the runner stores the ending of a
    /// `completed` run when the answer moves the item on or parks it
    /// ([`RunVerdict::Default`], [`RunVerdict::Advance`] or [`RunVerdict::Park`]). The
    /// exception is an [`RunVerdict::Advance`] with `remember: false`
    /// ([`RunVerdict::advance_unremembered`]), which stores nothing and leaves an earlier
    /// result as it was. On a failed, cancelled or stopped run the answer still acts on the
    /// item, but nothing is stored, and the park isn't checked again when the fingerprint
    /// changes.
    ///
    /// [`RunVerdict::SendBack`] sends the item back to an earlier phase, and stores
    /// nothing for this ending.
    ///
    /// An error is logged and counts as [`RunVerdict::Wait`]: the runner neither retries
    /// nor advances the item, and asks again at the next poll. The default returns
    /// [`RunVerdict::Default`].
    fn run_ended(
        &self,
        item: &QueueItem<P>,
        phase: &PhaseDef,
        run: &WorkflowRun,
    ) -> Result<RunVerdict, QueueError> {
        let _ = (item, phase, run);
        Ok(RunVerdict::Default)
    }

    /// What to do with `item` now that the store no longer has `run_id`, its run in
    /// `phase`. There is no run to look at, so the runner asks this instead of
    /// [`run_ended`](Self::run_ended).
    ///
    /// [`RunVerdict::Default`] counts a failed attempt and runs the phase again, up to the
    /// item's `max_attempts`. A host whose phase has side effects may answer
    /// [`RunVerdict::Park`] or [`RunVerdict::Fail`] instead: both park the item at once,
    /// record no attempt, and never offer to resume the run. [`RunVerdict::Advance`] moves
    /// the item on, and [`RunVerdict::SendBack`] sends it back to an earlier phase. Nothing
    /// is stored for a [remembered](PhaseDef::remembered()) phase, so an advance's `note`
    /// and `remember` are ignored.
    ///
    /// On [`RunVerdict::Wait`] the item keeps its claim, and any place it holds, until the
    /// host answers otherwise: nothing times it out. The runner asks at every poll while
    /// the run is missing and the item stays in its phase, so the method must be quick and
    /// repeatable.
    ///
    /// An error is logged and counts as [`RunVerdict::Wait`]. The default returns
    /// [`RunVerdict::Default`].
    fn run_missing(
        &self,
        item: &QueueItem<P>,
        phase: &PhaseDef,
        run_id: &str,
    ) -> Result<RunVerdict, QueueError> {
        let _ = (item, phase, run_id);
        Ok(RunVerdict::Default)
    }

    /// What to do with `item` now that its run in `phase` could not be started because of
    /// `error`.
    ///
    /// The runner asks when [`prepare`](Self::prepare), [`launch`](Self::launch) or
    /// [`create_run`](Self::create_run) returned an error, when
    /// [`start_run`](Self::start_run) did, and when a run it started is still `pending` with
    /// no engine after its `start_grace` ([`QueueError::StartTimedOut`]). It never asks about
    /// a [`QueueError::Transient`] error, which isn't counted either, nor about an error from
    /// [`resume_run`](Self::resume_run).
    ///
    /// When the item leaves a run that was created, the runner cancels the run first, so it
    /// can't start later. Should an engine have taken the run after all, the answer is
    /// dropped and the item stays with its run.
    ///
    /// It runs on the runner's poll, so it must be quick, and repeatable, since the runner
    /// asks again when it couldn't act on the answer. An error is logged and counts as
    /// [`StartVerdict::Default`], which is also what the default returns.
    fn start_failed(
        &self,
        item: &QueueItem<P>,
        phase: &PhaseDef,
        error: &QueueError,
    ) -> Result<StartVerdict, QueueError> {
        let _ = (item, phase, error);
        Ok(StartVerdict::Default)
    }

    /// Whether the run `run_id`, which belongs to no queue item, may resume in `pool`,
    /// which runs agents (a usage limit, a budget). A run that belongs to an item is asked
    /// about through [`admit`](Self::admit). The default admits everything.
    fn admit_run(
        &self,
        run_id: &str,
        pool: &PoolKey,
        now: DateTime<Utc>,
    ) -> Result<Admission, QueueError> {
        let _ = (run_id, pool, now);
        Ok(Admission::Admitted)
    }

    /// Set up before `item` starts a run in `phase` (check out a branch, create a
    /// worktree), and return extra inputs for the run, merged over
    /// [`launch`](Self::launch)'s.
    ///
    /// Called once per run start, while the item's claim is held. It may be called again
    /// for the same phase when the phase runs again, so it should be idempotent. The
    /// default does nothing.
    ///
    /// It may take longer than the runner's
    /// [`runner_lease`](crate::RunnerConfig::runner_lease): the runner renews its lease while
    /// the call runs. But it runs on the runner's poll, so it delays every other item, and a
    /// stop waits for it. A call that hangs keeps the lease, and so every other runner out,
    /// for as long as it hangs: give whatever can hang, such as a fetch, a timeout.
    ///
    /// Should the runner lose its lease anyway (the machine slept, say), it starts no run
    /// when this returns, whatever the answer, and the new runner calls this again for the
    /// same item, possibly while the first call still runs. So it must cope with that too.
    ///
    /// An error stops the start, and the runner asks [`start_failed`](Self::start_failed)
    /// what to do; by default it counts a failed attempt. On [`QueueError::Transient`] (see
    /// [`QueueError::transient`]) it doesn't ask: it gives the claim and place back, counts no
    /// attempt, goes on to the next item in line, and tries this one again next poll. There
    /// is no backoff and no limit; a host that wants to wait answers [`StartGate::NotYet`]
    /// from [`may_start`](Self::may_start).
    ///
    /// As for [`launch`](Self::launch), the item's [`send_backs`](QueueItem::send_backs) say
    /// why it runs this phase again, when it was sent back to it.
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
    use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
    use runkon_flow::traits::persistence::{NewRun, RunStore};
    use runkon_flow::types::NO_AGENT_POOL;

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

        fn create_run(
            &self,
            _item: &QueueItem<()>,
            _phase: &PhaseDef,
            _launch: &PhaseLaunch,
        ) -> Result<String, QueueError> {
            Ok("run-1".into())
        }

        fn start_run(
            &self,
            _item: &QueueItem<()>,
            _phase: &PhaseDef,
            _run_id: &str,
            _start: &RunStart,
        ) -> Result<(), QueueError> {
            Ok(())
        }

        fn resume_run(&self, _run_id: &str, _resume: &RunResume) -> Result<(), QueueError> {
            Ok(())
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
        assert_eq!(
            host.may_start(&it, &def, crate::test_util::t0()).unwrap(),
            StartGate::Go
        );
        assert_eq!(host.pool(&it, &def).unwrap(), def.pool);
        let t0 = crate::test_util::t0();
        assert_eq!(host.pool_priority(&it, &def, None, t0), it.position);
        assert_eq!(host.pool_priority(&it, &def, Some(t0), t0), it.position);
        assert_eq!(host.subject(&it), it.id.to_string());
        assert_eq!(host.fingerprint(&it, &def).unwrap(), None);
        assert!(host.prepare(&it, &def).unwrap().is_empty());
        assert!(host.notify(&QueueEvent::Empty).is_ok());
        assert_eq!(
            host.blocker(&it, &ItemRef::external("pr", "1")).unwrap(),
            BlockerStatus::Unknown
        );
        assert!(host.describe(&it).title.starts_with("item "));
        assert_eq!(
            host.admit_run("r", &def.pool, crate::test_util::t0())
                .unwrap(),
            Admission::Admitted
        );
        let run = InMemoryWorkflowPersistence::new()
            .create_run(
                NewRun {
                    workflow_name: "wf".into(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "queue".into(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                crate::test_util::t0(),
            )
            .unwrap();
        assert_eq!(
            host.run_ended(&it, &def, &run).unwrap(),
            RunVerdict::Default
        );
        assert_eq!(
            host.run_missing(&it, &def, "gone").unwrap(),
            RunVerdict::Default
        );
        assert_eq!(
            host.start_failed(&it, &def, &QueueError::host("no such workflow"))
                .unwrap(),
            StartVerdict::Default
        );
    }

    #[test]
    fn start_verdicts_round_trip_through_json() {
        for (verdict, json) in [
            (
                StartVerdict::Default,
                serde_json::json!({ "verdict": "default" }),
            ),
            (
                StartVerdict::Fail { error: "e".into() },
                serde_json::json!({ "verdict": "fail", "error": "e" }),
            ),
            (
                StartVerdict::Park {
                    kind: "k".into(),
                    reason: "r".into(),
                },
                serde_json::json!({ "verdict": "park", "kind": "k", "reason": "r" }),
            ),
            (
                StartVerdict::Skip { note: None },
                serde_json::json!({ "verdict": "skip" }),
            ),
            (
                StartVerdict::Skip {
                    note: Some("n".into()),
                },
                serde_json::json!({ "verdict": "skip", "note": "n" }),
            ),
        ] {
            assert_eq!(serde_json::to_value(&verdict).unwrap(), json);
            assert_eq!(
                serde_json::from_value::<StartVerdict>(json).unwrap(),
                verdict
            );
        }
    }

    #[test]
    fn an_advance_verdict_reads_back_with_and_without_a_note() {
        let json = serde_json::json!({ "verdict": "advance" });
        let verdict: RunVerdict = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(verdict, RunVerdict::advance());
        assert_eq!(serde_json::to_value(&verdict).unwrap(), json);

        let noted = RunVerdict::advance_with_note("read the body");
        let json = serde_json::to_value(&noted).unwrap();
        assert_eq!(json["note"], "read the body");
        assert_eq!(serde_json::from_value::<RunVerdict>(json).unwrap(), noted);
    }

    #[test]
    fn a_send_back_verdict_round_trips_through_json() {
        let verdict = RunVerdict::send_back("prepare", "base_moved", "the base moved");
        let json = serde_json::json!({
            "verdict": "send_back",
            "phase": "prepare",
            "reason": { "kind": "base_moved", "text": "the base moved", "start": "continue" },
        });
        assert_eq!(serde_json::to_value(&verdict).unwrap(), json);
        assert_eq!(serde_json::from_value::<RunVerdict>(json).unwrap(), verdict);
    }

    #[test]
    fn an_advance_verdict_writes_remember_only_when_false() {
        let unkept = RunVerdict::advance_unremembered();
        let json = serde_json::json!({ "verdict": "advance", "remember": false });
        assert_eq!(serde_json::to_value(&unkept).unwrap(), json);
        assert_eq!(serde_json::from_value::<RunVerdict>(json).unwrap(), unkept);

        let json = serde_json::json!({ "verdict": "advance", "remember": true });
        assert_eq!(
            serde_json::from_value::<RunVerdict>(json).unwrap(),
            RunVerdict::advance()
        );
    }

    #[test]
    fn run_start_and_resume_set_the_engine_fields() {
        let place = Place {
            pool: PoolKey::new("agent"),
            holder: runkon_pool::Holder::queue_item("i", "run"),
            token: "t".into(),
            generation: 1,
            lease_until: crate::test_util::t0(),
            granted_at: crate::test_util::t0(),
            external: false,
        };
        let gate_place = GatePlace {
            pool: PoolKey::new("merge"),
            holder: runkon_pool::Holder::queue_item("i", "finish"),
            priority: 1,
        };
        let start = RunStart {
            launch: PhaseLaunch {
                workflow: "wf".into(),
                inputs: HashMap::new(),
            },
            start_place: Some(place.clone()),
            agent_pool: Some(PoolKey::new("check")),
            pool_priority: 7,
            gate_place: Some(gate_place.clone()),
        };
        let mut config = WorkflowExecConfig::default();
        start.apply(&mut config);
        assert_eq!(config.start_place, Some(place));
        assert_eq!(config.agent_pool, Some(PoolKey::new("check")));
        assert_eq!(config.pool_priority, 7);
        assert_eq!(config.gate_place, Some(gate_place.clone()));

        let resume = RunResume {
            reason: ResumeReason::Died,
            pool_priority: 3,
            agent_pool: None,
            start_place: None,
            gate_place: None,
        };
        resume.apply(&mut config);
        assert_eq!(config.start_place, None);
        assert_eq!(config.agent_pool, None);
        assert_eq!(config.pool_priority, 3);
        assert_eq!(config.gate_place, None);

        let resume = RunResume {
            agent_pool: Some(PoolKey::new(NO_AGENT_POOL)),
            gate_place: Some(gate_place.clone()),
            ..resume
        };
        resume.apply(&mut config);
        assert_eq!(config.agent_pool, Some(PoolKey::new(NO_AGENT_POOL)));
        assert_eq!(config.gate_place, Some(gate_place));

        let start = RunStart {
            agent_pool: Some(PoolKey::new(NO_AGENT_POOL)),
            ..start
        };
        let mut config = WorkflowExecConfig::default();
        start.apply(&mut config);
        assert_eq!(config.agent_pool, Some(PoolKey::new(NO_AGENT_POOL)));
    }

    #[test]
    fn a_start_written_before_places_had_a_grant_time_still_reads() {
        let start = RunStart {
            launch: PhaseLaunch {
                workflow: "wf".into(),
                inputs: HashMap::new(),
            },
            start_place: Some(Place {
                pool: PoolKey::new("agent"),
                holder: runkon_pool::Holder::queue_item("i", "run"),
                token: "t".into(),
                generation: 1,
                lease_until: crate::test_util::t0(),
                granted_at: crate::test_util::t0(),
                external: false,
            }),
            agent_pool: None,
            pool_priority: 0,
            gate_place: None,
        };
        let mut json = serde_json::to_value(&start).unwrap();
        let removed = json["start_place"]
            .as_object_mut()
            .unwrap()
            .remove("granted_at");
        assert!(removed.is_some());
        let read: RunStart = serde_json::from_value(json).unwrap();
        let expected = start.start_place.map(|place| Place {
            granted_at: chrono::DateTime::UNIX_EPOCH,
            ..place
        });
        assert_eq!(read.start_place, expected);
    }

    #[test]
    fn host_priorities_below_the_floor_are_raised_to_it() {
        assert_eq!(floor_priority(i64::MIN), HOST_PRIORITY_MIN);
        assert_eq!(floor_priority(HOST_PRIORITY_MIN - 1), HOST_PRIORITY_MIN);
        assert_eq!(floor_priority(HOST_PRIORITY_MIN), HOST_PRIORITY_MIN);
        assert_eq!(floor_priority(-5), -5);
        assert_eq!(floor_priority(i64::MAX), i64::MAX);
    }

    #[test]
    fn a_host_is_usable_as_a_trait_object() {
        let host = host();
        let dyn_host: &dyn QueueHost<()> = &host;
        assert_eq!(dyn_host.phases().as_slice().len(), 1);
    }
}
