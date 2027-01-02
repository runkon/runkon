//! Step 2 of a poll: put ready items in line, then grant free places in queue order.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::types::WaitingOn;
use runkon_pool::{Holder, Place, PoolKey, PoolStatus};
use serde::de::DeserializeOwned;

use super::start::{AfterFailure, FailedStart};
use super::{
    flow_err, item_of_root, live_phase, pool_err, with_causes, Next, PollReport, Runner, StartHold,
};
use crate::after::{after_status, find_after_target, AfterStatus};
use crate::claim::{check_admission, Claim, ClaimEnd, ClaimOutcome, ClaimRefusal};
use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::host::{QueueHost, ResumeReason, RunResume, RunStart, StartGate};
use crate::item::{ItemId, ItemRef, QueueItem, StoredItem};
use crate::phase::PhaseDef;
use crate::state::{PhaseState, PhaseStep};
use crate::wait::BlockerStatus;

/// The root of each of `runs`, from `known` or else `lookup`. A run's parent never
/// changes, so a root found once is kept while the run is still asked for; runs not asked
/// for are dropped, and a failed lookup is tried again next time.
fn waiter_roots<'a>(
    mut known: HashMap<String, String>,
    runs: impl Iterator<Item = &'a str>,
    mut lookup: impl FnMut(&str) -> Option<String>,
) -> HashMap<String, String> {
    let mut roots = HashMap::new();
    for run in runs {
        // A run that waits in several pools is asked for more than once.
        if roots.contains_key(run) {
            continue;
        }
        if let Some(root) = known.remove(run).or_else(|| lookup(run)) {
            roots.insert(run.to_string(), root);
        }
    }
    roots
}

/// The open items as read again during a poll's grants, for runs of items that started a run
/// after the poll's items were read. One read serves every run that was in line before it: a
/// run is recorded on its item before it starts, so before it can wait for a place.
#[derive(Default)]
struct Reread {
    items: Vec<StoredItem>,
    /// The runs seen in a pool's line.
    in_line: HashSet<String>,
    /// Those of `in_line` when `items` was last read.
    covered: HashSet<String>,
}

impl Reread {
    /// Note the runs among `holders`, each seen in a pool's line.
    fn saw<'a>(&mut self, holders: impl Iterator<Item = &'a Holder>) {
        self.in_line
            .extend(holders.filter_map(|holder| match holder {
                Holder::Run { run_id, .. } => Some(run_id.clone()),
                Holder::QueueItem { .. } | Holder::Process { .. } => None,
            }));
    }

    /// The open items, read with `list` unless the last read covers `run_id`.
    fn items_for(
        &mut self,
        run_id: &str,
        list: impl FnOnce() -> Result<Vec<StoredItem>, QueueError>,
    ) -> Result<&[StoredItem], QueueError> {
        if !self.covered.contains(run_id) {
            self.items = list()?;
            self.covered.clone_from(&self.in_line);
        }
        Ok(&self.items)
    }
}

/// How a phase's run gets going: a new run, or a person's resume of an earlier one.
enum Launch {
    Start(RunStart),
    /// With the run's id.
    Resume(String, RunResume),
}

/// How the per-poll re-rank ranks one item's waiters, worked out once per poll.
enum Ranking<P> {
    /// Ask the host, about the item as decoded and the phase it is in.
    Host(Box<QueueItem<P>>, PhaseDef),
    /// The item's payload can't be read: its position.
    Position,
    /// The item is in no phase the runner knows: its waiters keep their priority.
    Leave,
}

/// How [`Runner::launch_phase`] ended, short of a failure.
enum Launched {
    /// The phase's run, by id, is recorded and started.
    Started(String),
    /// The host's `prepare`, `launch` or `create_run` failed with this transient error:
    /// nothing was created.
    NotYet(QueueError),
    /// One of them failed with any other error: no run was created for the item, given as
    /// last stored.
    CannotStart(Box<StoredItem>, QueueError),
    /// The phase's run, by id, is recorded on the item, given as stored with it, but the
    /// host's `start_run` failed.
    StartFailed(Box<StoredItem>, String, QueueError),
    /// The runner lost its lease, or couldn't confirm it: nothing was recorded or started,
    /// and the item's claim and place are left to the runner that has the lease.
    NotRunner(QueueError),
}

impl<P, H> Runner<P, H>
where
    P: DeserializeOwned,
    H: QueueHost<P>,
{
    /// Put ready items in line, then grant each pool's free places to the holders next in
    /// line. Each failure is logged.
    pub(super) fn grant(&self, now: DateTime<Utc>, report: &mut PollReport) {
        let Some((mut items, statuses)) = self.snapshot(now) else {
            return;
        };
        // First, so an item whose input changed lines up in this poll, and no later check
        // sees it parked.
        self.recheck_parked(&mut items, now);
        // Then end the being-fixed marks that ran out: an item the recheck moved back in its
        // phase has no park left. Grant runs while paused, so this does too; it starts
        // nothing.
        self.end_run_out_marks(&mut items, now);
        let by_id: HashMap<ItemId, &StoredItem> = items.iter().map(|i| (i.id, i)).collect();

        // Items that already hold their phase's place (a start interrupted before the run
        // was recorded) start without waiting for a free place.
        let mut held_starts: Vec<(StoredItem, PhaseDef, Place)> = Vec::new();
        let mut holds = HashMap::new();
        for item in &items {
            if self.lease_lost() {
                return;
            }
            match self.line_up(item.clone(), &by_id, &statuses, &mut holds, now) {
                Ok(Some(start)) => held_starts.push(start),
                Ok(None) => {}
                Err(e) => tracing::warn!(
                    "runner: could not put item {} (phase {}) in line: {e}",
                    item.id,
                    item.next_phase().map_or("none", |p| p.as_str())
                ),
            }
        }
        // Replaced whole, so a reader never sees a half-built list.
        self.memory().start_holds = holds;
        // Before any grant, so an item that hasn't started never slips in ahead of a run whose
        // gate was answered.
        for item in &items {
            if self.lease_lost() {
                return;
            }
            if let Err(e) = self.line_up_answered(item, &statuses, now, report) {
                tracing::warn!(
                    "runner: could not see to the place item {} gives back at gates: {}",
                    item.id,
                    with_causes(&e)
                );
            }
        }
        for (item, def, place) in held_starts {
            if self.lease_lost() {
                return;
            }
            let pool = place.pool.clone();
            let line = (&pool, item.position);
            if let Err(e) = self.start_phase(&item, &def, line, Some(place), now, report) {
                tracing::warn!(
                    "runner: could not start item {}'s phase {}: {e}",
                    item.id,
                    def.name
                );
            }
        }

        if self.lease_lost() {
            return;
        }
        // While paused, the suspended runs the pause holds leave their pools' lines, so they
        // block neither finishing work nor runs already going that take a free place. A pause
        // that lets started runs go on holds none.
        if self
            .active_pause(now)
            .is_some_and(|pause| !pause.allow.started_runs())
        {
            if let Err(e) = self.drop_held_runs(&items, &statuses, now) {
                tracing::warn!("runner: could not take paused runs out of line: {e}");
            }
        }

        // Lining up and the held starts changed the pools: read them again.
        let Some(mut statuses) = self.pool_statuses(now) else {
            return;
        };
        // Waiters follow the host's ranking (the queue's order by default): a waiter whose
        // priority differs from the host's answer now is set to it, then the pools are read
        // again so grants use it.
        if self.reconcile_priorities(&items, &by_id, &statuses, now) {
            let Some(again) = self.pool_statuses(now) else {
                return;
            };
            statuses = again;
        }
        let mut reread = Reread::default();
        reread.saw(statuses.iter().flat_map(|s| &s.waiters).map(|w| &w.holder));
        for status in statuses {
            if self.lease_lost() {
                return;
            }
            let taken = u32::try_from(status.places.len()).unwrap_or(u32::MAX);
            // A pool with no limit is never full.
            let full = status.size.is_full(taken);
            if full || status.waiters.is_empty() {
                continue;
            }
            if self.hold_active(&status.pool, now) {
                continue;
            }
            if let Err(e) = self.grant_pool(&status, &items, &mut reread, now, report) {
                tracing::warn!(
                    "runner: could not grant places in pool {}: {e}",
                    status.pool
                );
            }
        }
    }

    /// Take every suspended run the pause holds out of its pool's line. They line up again
    /// (`rejoin_orphans`) once the pause no longer holds them.
    fn drop_held_runs(
        &self,
        items: &[StoredItem],
        statuses: &[PoolStatus],
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        for status in statuses {
            for waiter in &status.waiters {
                let Holder::Run { run_id, .. } = &waiter.holder else {
                    continue;
                };
                let item = item_of_root(items, &self.root_of(run_id)?);
                if self.pause_holds_run(item, now)? {
                    self.leave_line(&status.pool, &waiter.holder)?;
                }
            }
        }
        Ok(())
    }

    /// Take `holder` out of the line of each of `pools`.
    fn leave_lines(&self, pools: &[&PoolKey], holder: &Holder) -> Result<(), QueueError> {
        pools
            .iter()
            .try_for_each(|pool| self.leave_line(pool, holder))
    }

    /// Pause the tree under `root` now when its root has a pause request, and say so: the
    /// tree is then not resumed, paused yet or not (a run of it an engine holds pauses
    /// itself), and goes on when a person resumes it.
    pub(super) fn pause_tree_asked(
        &self,
        root: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, QueueError> {
        runkon_flow::pause::pause_instead_of_resume(
            self.stores.runs.as_ref(),
            Some(self.stores.pools.as_ref()),
            root,
            now,
        )
        .map_err(flow_err)
    }

    /// Take `holder` out of `pool`'s line.
    fn leave_line(&self, pool: &PoolKey, holder: &Holder) -> Result<(), QueueError> {
        self.stores
            .pools
            .cancel_wait(pool, holder)
            .map_err(pool_err)?;
        Ok(())
    }

    /// Set the priority of every waiter that belongs to a queue item (the item's own
    /// waiter, or a suspended run of its phase) to the host's
    /// [`pool_priority`](QueueHost::pool_priority) for the item, the phase it is in and how
    /// long the waiter has waited, where they differ, so pool grants follow the host's
    /// current answer (by default the item's position, so a
    /// [`reposition`](crate::QueueStore::reposition)). An item in line for the place its run
    /// gave back at a gate keeps its gate priority, ahead of every answer
    /// ([`QueueItem::line_priority`](crate::QueueItem)), and the host isn't asked about it.
    /// Waiters of no queue item, processes outside any run among them, are left alone.
    /// Returns whether any priority changed; each failure is logged.
    fn reconcile_priorities(
        &self,
        items: &[StoredItem],
        by_id: &HashMap<ItemId, &StoredItem>,
        statuses: &[PoolStatus],
        now: DateTime<Utc>,
    ) -> bool {
        let by_run: HashMap<&str, &StoredItem> = items
            .iter()
            .filter_map(|item| Some((item.phase_run()?, item)))
            .collect();
        let waiting_runs =
            statuses
                .iter()
                .flat_map(|s| &s.waiters)
                .filter_map(|w| match &w.holder {
                    Holder::Run { run_id, .. } => Some(run_id.as_str()),
                    Holder::QueueItem { .. } | Holder::Process { .. } => None,
                });
        // Taken out so the memory isn't locked during the run store's reads.
        let known = std::mem::take(&mut self.memory().waiter_roots);
        let roots = waiter_roots(known, waiting_runs, |run_id| {
            self.root_of(run_id)
                .map_err(|e| tracing::warn!("runner: could not find run {run_id}'s root: {e}"))
                .ok()
        });
        // Each item is decoded, and its phase looked up, once per poll.
        let mut rankings: HashMap<ItemId, Ranking<P>> = HashMap::new();
        let mut changed = false;
        for status in statuses {
            for waiter in &status.waiters {
                let item = match &waiter.holder {
                    Holder::QueueItem { item_id, .. } => {
                        item_id.parse::<ItemId>().ok().and_then(|id| by_id.get(&id))
                    }
                    Holder::Run { run_id, .. } => {
                        roots.get(run_id).and_then(|root| by_run.get(root.as_str()))
                    }
                    // A process outside any run belongs to no item: its priority is its own.
                    Holder::Process { .. } => None,
                };
                let Some(item) = item else {
                    continue;
                };
                let priority = if item.gate_pool() == Some(&status.pool) {
                    match &waiter.holder {
                        // In line for the place its run gave back at a gate: not the host's.
                        Holder::QueueItem { .. } => item.line_priority(&status.pool),
                        // The engine waits for a gate place as the item, so this shouldn't
                        // happen; the host isn't asked about the gate pool either way.
                        Holder::Run { .. } => item.position,
                        // A process has no item, so it never gets here.
                        Holder::Process { .. } => continue,
                    }
                } else {
                    let ranking = rankings
                        .entry(item.id)
                        .or_insert_with(|| self.ranking(item));
                    match ranking {
                        Ranking::Host(decoded, def) => {
                            self.decoded_priority(decoded, def, Some(waiter.waiting_since), now)
                        }
                        Ranking::Position => item.position,
                        Ranking::Leave => continue,
                    }
                };
                if priority == waiter.priority {
                    continue;
                }
                match self
                    .stores
                    .pools
                    .set_priority(&status.pool, &waiter.holder, priority, now)
                {
                    Ok(updated) => changed |= updated,
                    Err(e) => tracing::warn!(
                        "runner: could not set the priority of {} {} (item {}) in pool {} to \
                         {priority}: {e}",
                        waiter.holder.kind(),
                        waiter.holder.id(),
                        item.id,
                        status.pool,
                    ),
                }
            }
        }
        self.memory().waiter_roots = roots;
        changed
    }

    /// How [`reconcile_priorities`](Self::reconcile_priorities) ranks `item`'s waiters this
    /// poll. Each failure is logged.
    fn ranking(&self, item: &StoredItem) -> Ranking<P> {
        let def = match self.phase_def_of(item) {
            Ok(Some(def)) => def,
            Ok(None) => {
                tracing::debug!(
                    "runner: item {} is in no phase; its waiters keep their priority",
                    item.id
                );
                return Ranking::Leave;
            }
            Err(e) => {
                tracing::warn!(
                    "runner: could not find item {}'s phase to rank its waiters; they keep \
                     their priority: {}",
                    item.id,
                    with_causes(&e)
                );
                return Ranking::Leave;
            }
        };
        match self.decode_for_ranking(item, &def) {
            Some(decoded) => Ranking::Host(Box::new(decoded), def),
            None => Ranking::Position,
        }
    }

    /// Bring a pending item, or one whose phase is done, into its next phase; then put an
    /// item waiting to start a phase in its pool's line when nothing holds it back, or take
    /// it out of line when something does (the pause among them). An item whose pool the host
    /// changed moves to the new line. An item the host holds, or can't name a pool for, is
    /// added to `holds`, and one whose phase has a remembered result that still holds ends
    /// the phase with it. Returns the item, its phase and its place when it already holds the
    /// place.
    fn line_up(
        &self,
        item: StoredItem,
        by_id: &HashMap<ItemId, &StoredItem>,
        statuses: &[PoolStatus],
        holds: &mut HashMap<ItemId, StartHold>,
        now: DateTime<Utc>,
    ) -> Result<Option<(StoredItem, PhaseDef, Place)>, QueueError> {
        if item.is_done() || item.is_parked() {
            return Ok(None);
        }
        let item = match &item.phase {
            PhaseState::Pending
            | PhaseState::InPhase {
                step: PhaseStep::Done,
                ..
            } => match self.update_item(&item, now, |it| it.advance(now))? {
                Some(item) => item,
                None => return Ok(None),
            },
            _ => item,
        };
        let PhaseState::InPhase {
            name,
            step: PhaseStep::Waiting,
            ..
        } = &item.phase
        else {
            return Ok(None);
        };
        let def = self.phase_def(name)?;
        let holder = Holder::queue_item(item.id.to_string(), name.as_str());

        let claimed_by_other = item
            .claim
            .as_ref()
            .is_some_and(|c| c.claimant != self.claimant() && c.lease_until >= now);
        // Join and leave a line only on a change: each is a write on a database backend.
        let waiting_in: Vec<&PoolKey> = statuses
            .iter()
            .filter(|s| s.waiters.iter().any(|w| w.holder.same_as(&holder)))
            .map(|s| &s.pool)
            .collect();
        if claimed_by_other || !self.ready(&item, by_id, now)? || self.pause_holds(&def, now) {
            self.leave_lines(&waiting_in, &holder)?;
            return Ok(None);
        }
        let (pool, place) = match self.pool_and_place(&item, &def, statuses) {
            Ok(found) => found,
            Err(e) => {
                let reason = with_causes(&e);
                tracing::warn!(
                    "runner: could not ask the host for item {}'s pool in phase {}: {reason}",
                    item.id,
                    def.name
                );
                holds.insert(
                    item.id,
                    StartHold {
                        item: item.id,
                        phase: def.name.clone(),
                        reason,
                    },
                );
                self.leave_lines(&waiting_in, &holder)?;
                // Its place, if any, can't be known from here: it runs out.
                self.give_back_start(&item, None, now)?;
                return Ok(None);
            }
        };
        let on_hold = |hold| {
            holds.insert(item.id, hold);
        };
        if self
            .check_start(&item, &def, place.as_ref(), on_hold, now)?
            .is_none()
        {
            self.leave_lines(&waiting_in, &holder)?;
            return Ok(None);
        }
        let (here, elsewhere): (Vec<&PoolKey>, Vec<&PoolKey>) =
            waiting_in.into_iter().partition(|waits| **waits == pool);
        self.leave_lines(&elsewhere, &holder)?;
        if let Some(place) = place {
            return Ok(Some((item, def, place)));
        }
        if !here.is_empty() {
            return Ok(None);
        }
        let priority = self.host_priority(&item, &def, None, now);
        if self
            .stores
            .pools
            .join(&pool, &holder, priority, None, now)
            .map_err(pool_err)?
        {
            self.notify(vec![QueueEvent::PoolWaiting {
                pool,
                holder,
                item: Some(item.id),
            }]);
        }
        Ok(None)
    }

    /// Ask the host whether `item` may start the phase `def`: the hold when it may not, or
    /// when it couldn't answer (logged).
    pub(super) fn host_hold(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        now: DateTime<Utc>,
    ) -> Option<StartHold> {
        // A payload that can't be read isn't the host's hold: the start reports it.
        let decoded = self.decode(item).ok()?;
        let reason = match self.host.may_start(&decoded, def, now) {
            Ok(StartGate::Go) => return None,
            Ok(StartGate::NotYet { reason }) => {
                let known = self
                    .memory()
                    .start_holds
                    .get(&item.id)
                    .is_some_and(|hold| hold.phase == def.name && hold.reason == reason);
                // Said once per hold, not at every poll.
                if known {
                    tracing::debug!(
                        "runner: the host still holds item {}'s phase {}: {reason}",
                        item.id,
                        def.name
                    );
                } else {
                    tracing::info!(
                        "runner: the host holds item {}'s phase {}: {reason}",
                        item.id,
                        def.name
                    );
                }
                reason
            }
            Err(e) => {
                tracing::warn!(
                    "runner: could not ask the host whether item {}'s phase {} may start: {}",
                    item.id,
                    def.name,
                    with_causes(&e)
                );
                with_causes(&e)
            }
        };
        Some(StartHold {
            item: item.id,
            phase: def.name.clone(),
            reason,
        })
    }

    /// Give back what an interrupted start left on `item`, which the host now holds or
    /// whose phase needs no run: the runner's own claim, not as an attempt (left alone, its
    /// lease would run out and count as one), then `place`. In that order, so that should
    /// the release fail, the next poll finds the place and tries again.
    pub(super) fn give_back_start(
        &self,
        item: &StoredItem,
        place: Option<&Place>,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        let claimant = self.claimant();
        let own = item.claim.as_ref().filter(|c| c.claimant == claimant);
        self.end_claim(own, ClaimEnd::Succeeded, now)?;
        self.release_place(place)
    }

    /// Whether nothing holds `item` back: every blocker done, and no `after` hold that
    /// applies to the phase it starts ([`QueueItem::after_applies`]). `by_id` has the open
    /// items, so a blocker missing from it is done or has left the queue. An `after` hold
    /// whose other item is done is released (applying its retry option), whether it applies
    /// yet or not, and one that ended parks the item, keeping a copy of the other item's
    /// park reason, once it applies; either way the item is looked at again next poll. A
    /// hold on a later phase that holds or ended doesn't keep the item from this one.
    fn ready(
        &self,
        item: &StoredItem,
        by_id: &HashMap<ItemId, &StoredItem>,
        now: DateTime<Utc>,
    ) -> Result<bool, QueueError> {
        for blocker in &item.depends_on {
            let done = match blocker {
                // An item that is done or left the queue isn't in `by_id`: it no longer blocks.
                ItemRef::Item(id) => by_id.get(id).is_none_or(|other| other.is_done()),
                ItemRef::External { .. } => matches!(
                    self.host.blocker(&self.decode(item)?, blocker)?,
                    BlockerStatus::Done
                ),
            };
            if !done {
                return Ok(false);
            }
        }
        let Some(after) = &item.after else {
            return Ok(true);
        };
        // Not among the open items: done, which releases the hold, or gone, which ends it.
        let other = find_after_target(by_id.get(&after.item).copied(), || {
            self.stores.queue.get(&after.item)
        })?;
        let other = other.as_deref();
        let applies = item.after_applies();
        match after_status(after, other, now) {
            AfterStatus::Holding | AfterStatus::Ended(_) if !applies => return Ok(true),
            AfterStatus::Holding => {}
            AfterStatus::Released => {
                self.update_item(item, now, |it| it.release_after(now))?;
            }
            AfterStatus::Ended(end) => {
                let reason = other.and_then(|o| o.park.as_ref()).map(|p| &p.reason);
                self.update_item(item, now, |it| it.end_after(end, reason.cloned(), now))?;
            }
        }
        Ok(false)
    }

    /// Grant `status`'s free places to the holders next in line, in order, stopping at the
    /// first one that can't be granted so no later holder overtakes it. An item passed over
    /// (the host holds it, its start failed for now, or it left the phase) leaves its place
    /// to the next in line, so the line is read again; each holder is tried once per poll.
    ///
    /// A process outside any run ([`Holder::Process`]) is never granted, dropped or ended
    /// here: it takes its place itself with `acquire`. The pass stops at it, so nobody
    /// behind it in this pool is granted, and the free place is left for the process.
    fn grant_pool(
        &self,
        status: &PoolStatus,
        items: &[StoredItem],
        reread: &mut Reread,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<(), QueueError> {
        let mut tried: Vec<Holder> = Vec::new();
        loop {
            let holders = self
                .stores
                .pools
                .grantable(&status.pool, now)
                .map_err(pool_err)?;
            reread.saw(holders.iter());
            let mut passed_over = false;
            for holder in holders {
                if self.lease_lost() {
                    return Ok(());
                }
                if tried.iter().any(|t| t.same_as(&holder)) {
                    continue;
                }
                let priority = status
                    .waiters
                    .iter()
                    .find(|w| w.holder.same_as(&holder))
                    .map_or(0, |w| w.priority);
                let next = match &holder {
                    Holder::Run { run_id, .. } => {
                        let waiter = (&status.pool, &holder, priority);
                        self.grant_run(waiter, run_id, items, reread, now, report)?
                    }
                    Holder::QueueItem { item_id, phase } => {
                        let waiter = (&status.pool, &holder, priority);
                        self.grant_item(waiter, item_id, phase, now, report)?
                    }
                    // Its own `acquire` takes the place; nobody overtakes it.
                    Holder::Process { .. } => Next::StopPool,
                };
                match next {
                    Next::Continue => {}
                    Next::PassedOver => passed_over = true,
                    Next::StopPool => return Ok(()),
                }
                tried.push(holder);
            }
            // Another round needs a holder passed over in this one, so the loop ends.
            if !passed_over {
                return Ok(());
            }
        }
    }

    /// Grant a suspended run its place and resume its root through the host.
    fn grant_run(
        &self,
        (pool, holder, priority): (&PoolKey, &Holder, i64),
        run_id: &str,
        items: &[StoredItem],
        reread: &mut Reread,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<Next, QueueError> {
        let run = self.get_run(run_id)?;
        let waits_here = run.as_ref().is_some_and(|run| {
            run.status == WorkflowRunStatus::Waiting
                && matches!(&run.waiting_on, Some(WaitingOn::Resource { run_id: w, pool: p, .. })
                    if w == run_id && p == pool)
        });
        if !waits_here {
            // Cancelled, resumed by someone else, or gone: it no longer waits here.
            self.leave_line(pool, holder)?;
            return Ok(Next::Continue);
        }
        let root = self.root_of(run_id)?;
        // A tree a person asked to pause isn't resumed on a grant: it leaves the line and is
        // paused now, and goes on when a person resumes it.
        if self.pause_tree_asked(&root, now)? {
            self.leave_line(pool, holder)?;
            return Ok(Next::Continue);
        }
        // A run started since `items` was read may have suspended already. Resumed as a run of
        // no item, it would go on without what its item says, such as its gate place.
        let item = match item_of_root(items, &root) {
            Some(item) => Some(item),
            None => {
                let list = || self.stores.queue.list_open();
                item_of_root(reread.items_for(run_id, list)?, &root)
            }
        };
        if self.pause_holds_run(item, now)? {
            // Out of line until the pause clears, so it doesn't block the holders behind it.
            self.leave_line(pool, holder)?;
            return Ok(Next::Continue);
        }
        let agent_pool = match self.run_agent_pool(item) {
            Ok(agent_pool) => agent_pool,
            Err(e) => {
                tracing::warn!(
                    "runner: could not find the agent pool of run {root}, which waits for pool \
                     {pool}: {}",
                    with_causes(&e)
                );
                // Out of line, so it doesn't block the holders behind it: `rejoin_orphans`
                // puts it back once the host answers.
                self.leave_line(pool, holder)?;
                return Ok(Next::PassedOver);
            }
        };
        let runs_agents = agent_pool.as_ref() == Some(pool) || self.is_agent_pool(pool);
        if runs_agents && !self.admit_resume(item, run_id, pool, now)? {
            return Ok(Next::StopPool);
        }
        let def = match item {
            Some(item) => self.phase_def_of(item)?,
            None => None,
        };
        // The host ranks a run of an item; a run of no item keeps the priority it waited with.
        let pool_priority = match item.zip(def.as_ref()) {
            Some((item, def)) => self.host_priority(item, def, None, now),
            None => priority,
        };
        let resume = RunResume::new(
            ResumeReason::Granted { pool: pool.clone() },
            pool_priority,
            Self::passed_agent_pool(def.as_ref(), agent_pool),
            item.and_then(StoredItem::gate_place),
        );
        let waiter = (pool, holder, priority);
        let item = item.map(|i| i.id);
        self.grant_and_resume(waiter, &root, item, &resume, now, report)
    }

    /// Take `holder`'s place in `pool`, unless it has it already, and resume the run `root`
    /// with it through the host. When that fails, the holder goes back in line. A runner that
    /// lost its lease does neither: the error says so.
    pub(super) fn grant_and_resume(
        &self,
        (pool, holder, priority): (&PoolKey, &Holder, i64),
        root: &str,
        item: Option<ItemId>,
        resume: &RunResume,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<Next, QueueError> {
        self.check_lease()?;
        let pools = &self.stores.pools;
        let Some(place) = pools
            .acquire(pool, holder, priority, self.config.place_lease, now)
            .map_err(pool_err)?
        else {
            return Ok(Next::StopPool);
        };
        self.mark_started(root, now);
        if let Err(e) = self.host.resume_run(root, resume) {
            tracing::warn!(
                "runner: could not resume run {root} for pool {pool}: {}",
                with_causes(&e)
            );
            self.check_lease()?;
            // Back in line. Should the join fail, `rejoin_orphans` (for a run's place) or
            // `line_up_answered` (for an item's) does it next poll.
            self.release_place(Some(&place))?;
            pools
                .join(pool, holder, priority, None, now)
                .map_err(pool_err)?;
            return Ok(Next::Continue);
        }
        report.resumed.push(root.to_string());
        self.notify(vec![
            QueueEvent::PoolGranted {
                pool: pool.clone(),
                holder: holder.clone(),
                item,
            },
            QueueEvent::RunResumed {
                run_id: root.to_string(),
                reason: resume.reason.clone(),
                item,
            },
        ]);
        Ok(Next::Continue)
    }

    /// Start the phase of the item next in line, when it still waits to, or see to its run
    /// when that waits for the place it gave back at a gate. `priority` is the one it waits
    /// with in `pool`'s line.
    fn grant_item(
        &self,
        (pool, holder, priority): (&PoolKey, &Holder, i64),
        item_id: &str,
        phase: &str,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<Next, QueueError> {
        let item = match item_id.parse::<ItemId>() {
            Ok(id) => self.stores.queue.get(&id)?,
            Err(_) => None,
        };
        if let Some(item) = &item {
            if live_phase(item).is_some() && item.gate_pool() == Some(pool) {
                return self.grant_answered(item, pool, now, report);
            }
        }
        let waiting = item.as_ref().filter(|item| {
            !item.is_parked()
                && matches!(&item.phase, PhaseState::InPhase {
                    name,
                    step: PhaseStep::Waiting,
                    ..
                } if name.as_str() == phase)
        });
        let Some(item) = waiting else {
            self.leave_line(pool, holder)?;
            return Ok(Next::Continue);
        };
        let def = self.phase_def(&phase.into())?;
        if self.pause_holds(&def, now) {
            self.leave_line(pool, holder)?;
            return Ok(Next::Continue);
        }
        self.start_phase(item, &def, (pool, priority), None, now, report)
    }

    /// Claim `item` (through the host's admission check), take its place in `pool` (or use
    /// the place `held` names), and start its phase's run. `line` is the pool and the
    /// priority the item waits with there, which it takes the place with (unused when it
    /// already holds `held`). The host is asked first whether it
    /// may start, and whether a remembered result holds: it was asked when the item lined up,
    /// but items started since may have changed the answer.
    fn start_phase(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        (pool, priority): (&PoolKey, i64),
        held: Option<Place>,
        now: DateTime<Utc>,
        report: &mut PollReport,
    ) -> Result<Next, QueueError> {
        let holder = Holder::queue_item(item.id.to_string(), def.name.as_str());
        let on_hold = |hold| {
            self.memory().start_holds.insert(item.id, hold);
        };
        let Some(fingerprint) = self.check_start(item, def, held.as_ref(), on_hold, now)? else {
            if held.is_none() {
                self.leave_line(pool, &holder)?;
            }
            return Ok(Next::PassedOver);
        };
        self.learn_agent_pool(def, pool);
        let refused = if def.runs_agents {
            check_admission::<P, H>(self.host.as_ref(), item, pool, now)?
        } else {
            None
        };
        let outcome = match refused {
            Some(refused) => refused.outcome,
            None => self.take_claim(item.id, now)?,
        };
        let claim = match outcome {
            ClaimOutcome::Granted(claim) => claim,
            ClaimOutcome::Refused(ClaimRefusal::NotAdmitted { until, reason }) => {
                self.set_hold(pool, until, reason);
                return Ok(Next::StopPool);
            }
            ClaimOutcome::Refused(refusal) => {
                tracing::info!("runner: item {} can't be claimed: {refusal:?}", item.id);
                self.leave_line(pool, &holder)?;
                return Ok(Next::Continue);
            }
        };
        let granted_now = held.is_none();
        let place = match held {
            Some(place) => place,
            None => match self
                .stores
                .pools
                .acquire(pool, &holder, priority, self.config.place_lease, now)
                .map_err(pool_err)?
            {
                Some(place) => place,
                None => {
                    // Someone ranks ahead after all: give the claim back, not as an attempt.
                    self.end_claim(Some(&claim), ClaimEnd::Succeeded, now)?;
                    return Ok(Next::StopPool);
                }
            },
        };
        if granted_now {
            self.notify(vec![QueueEvent::PoolGranted {
                pool: pool.clone(),
                holder,
                item: Some(item.id),
            }]);
        }

        match self.launch_phase(&claim, def, &place, fingerprint, now) {
            Ok(Launched::Started(run_id)) => report.started.push(run_id),
            Ok(Launched::NotYet(e)) => {
                tracing::warn!(
                    "runner: could not start item {}'s phase {} for now; trying again next \
                     poll: {}",
                    item.id,
                    def.name,
                    with_causes(&e)
                );
                // The claim first, as in `give_back_start`. Not an attempt.
                self.end_claim(Some(&claim), ClaimEnd::Succeeded, now)?;
                self.release_place(Some(&place))?;
                return Ok(Next::PassedOver);
            }
            Ok(Launched::CannotStart(stored, error)) => {
                let start = FailedStart {
                    item: &stored,
                    def,
                    place: Some(&place),
                    created: None,
                };
                if let AfterFailure::Left = self.cannot_start(start, &error, now)? {
                    return Ok(Next::PassedOver);
                }
            }
            Ok(Launched::StartFailed(stored, run_id, error)) => {
                let start = FailedStart {
                    item: &stored,
                    def,
                    place: Some(&place),
                    created: Some(&run_id),
                };
                match self.run_not_started(start, &run_id, &error, now, now)? {
                    AfterFailure::Left => return Ok(Next::PassedOver),
                    // The item stays with its run.
                    _ => report.started.push(run_id),
                }
            }
            // Nothing is given back: the claim and place are the new runner's now.
            Ok(Launched::NotRunner(e)) => return Err(e),
            Err(e) => {
                tracing::warn!(
                    "runner: could not start item {}'s phase {}: {e}",
                    item.id,
                    def.name
                );
                self.check_lease()?;
                self.fail_phase(&item.id, Some(&claim), Some(&place), e.to_string(), now)?;
            }
        }
        Ok(Next::Continue)
    }

    /// Create (or, for a person's resume, pick) the phase's run, record it on the item,
    /// then start it through the host. Whether the run gives `place` back at gates is asked now
    /// and stored with it. `fingerprint`, taken just before the claim, is kept
    /// with a new run; a resumed run keeps the one its start saw. A host's failure to start is
    /// returned as a [`Launched`], for the caller to act on. Any other error (a store's
    /// before the item records the run, or a failed resume) undoes the start: the caller
    /// releases the place and fails the claim.
    ///
    /// The host's calls may be slow, so the runner's lease is checked after `prepare` and
    /// `launch`, and again right before the run is recorded, whether they failed or not.
    fn launch_phase(
        &self,
        claim: &Claim,
        def: &PhaseDef,
        place: &Place,
        fingerprint: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<Launched, QueueError> {
        let stored = self
            .stores
            .queue
            .get(&claim.item)?
            .ok_or(QueueError::NotFound(claim.item))?;
        let item = self.decode(&stored)?;
        let resume_from = match &stored.phase {
            PhaseState::InPhase { resume, .. } => resume.clone(),
            _ => None,
        };
        let start_place = def.runs_agents.then(|| place.clone());
        let agent_pool = Self::passed_agent_pool(Some(def), Some(place.pool.clone()));
        let pool_priority = self.decoded_priority(&item, def, None, now);

        // Only the host's errors end up in `prepared` and `planned`.
        let prepared = self
            .host
            .prepare(&item, def)
            .and_then(|extra| match resume_from {
                Some(from) => Ok(Launch::Resume(
                    from.run_id,
                    RunResume {
                        start_place,
                        ..RunResume::new(
                            ResumeReason::Retried { step: from.step },
                            pool_priority,
                            agent_pool,
                            None,
                        )
                    },
                )),
                None => {
                    let mut launch = self.host.launch(&item, def)?;
                    launch.inputs.extend(extra);
                    Ok(Launch::Start(RunStart {
                        launch,
                        start_place,
                        agent_pool,
                        pool_priority,
                        gate_place: None,
                    }))
                }
            });
        if let Err(e) = self.check_lease_after(claim.item, &def.name, &prepared) {
            return Ok(Launched::NotRunner(e));
        }
        let planned = prepared.and_then(|start| {
            let run_id = match &start {
                Launch::Start(start) => self.host.create_run(&item, def, &start.launch)?,
                Launch::Resume(run_id, _) => run_id.clone(),
            };
            Ok((run_id, start))
        });
        let yields = planned.is_ok() && self.yields_place(&item, def);
        let gate_pool = yields.then(|| place.pool.clone());
        if let Err(e) = self.check_lease_after(claim.item, &def.name, &planned) {
            if let Ok((run_id, Launch::Start(_))) = &planned {
                self.cancel_unrecorded(&claim.item, run_id, now);
            }
            return Ok(Launched::NotRunner(e));
        }
        let (run_id, mut start) = match planned {
            Ok(planned) => planned,
            Err(e @ QueueError::Transient { .. }) => return Ok(Launched::NotYet(e)),
            Err(e) => return Ok(Launched::CannotStart(Box::new(stored), e)),
        };
        let new_run = matches!(start, Launch::Start(_));

        // Record the run before any process exists, so a crash from here on leaves a run
        // the runner finds again, never a second run for the phase.
        let recorded = self.update_item(&stored, now, |it| {
            let events = it.phase_started(run_id.clone(), now)?;
            if new_run {
                it.record_fingerprint(fingerprint.clone())?;
            }
            it.record_gate_pool(gate_pool.clone())?;
            Ok(events)
        })?;
        let Some(recorded) = recorded else {
            return Err(QueueError::backend(format!(
                "item {} changed while its phase {} started",
                claim.item, def.name
            )));
        };
        if self
            .stores
            .queue
            .attach_run(claim, &run_id, now)?
            .is_stale()
        {
            tracing::warn!(
                "runner: item {}'s claim ended before run {run_id} was attached",
                claim.item
            );
        }

        let gate_place = recorded.gate_place();
        match &mut start {
            Launch::Start(start) => start.gate_place = gate_place,
            Launch::Resume(_, resume) => resume.gate_place = gate_place,
        }

        self.mark_started(&run_id, now);
        match start {
            Launch::Start(start) => {
                if let Err(e) = self.host.start_run(&item, def, &run_id, &start) {
                    return Ok(Launched::StartFailed(Box::new(recorded), run_id, e));
                }
            }
            Launch::Resume(_, resume) => {
                self.host
                    .resume_run(&run_id, &resume)
                    .map_err(|e| QueueError::host(format!("resuming run {run_id} failed: {e}")))?;
                self.mark_reopening(&run_id, now);
                self.notify(vec![QueueEvent::RunResumed {
                    run_id: run_id.clone(),
                    reason: resume.reason.clone(),
                    item: Some(claim.item),
                }]);
            }
        }
        Ok(Launched::Started(run_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reread_reads_again_only_for_a_run_that_lined_up_since() {
        let run = |id: &str| Holder::run(id, "step");
        let mut reads = 0;
        let mut list = || {
            reads += 1;
            Ok(Vec::new())
        };
        let mut reread = Reread::default();
        reread.saw([run("a"), run("b")].iter());
        for id in ["a", "b", "a"] {
            reread.items_for(id, &mut list).expect("read");
        }
        reread.saw([run("c")].iter());
        for id in ["c", "a", "c"] {
            reread.items_for(id, &mut list).expect("read");
        }
        assert_eq!(reads, 2);
    }

    #[test]
    fn waiter_roots_looks_up_only_unknown_runs_and_drops_the_rest() {
        let mut looked_up = Vec::new();
        let mut lookup = |run: &str| {
            looked_up.push(run.to_string());
            (run != "broken").then(|| format!("root-of-{run}"))
        };
        let first = waiter_roots(
            HashMap::new(),
            ["a", "b", "a", "broken"].into_iter(),
            &mut lookup,
        );
        let second = waiter_roots(first, ["a", "a", "broken"].into_iter(), &mut lookup);
        assert_eq!(looked_up, ["a", "b", "broken", "broken"]);
        assert_eq!(
            second,
            HashMap::from([("a".to_string(), "root-of-a".to_string())])
        );
    }
}
