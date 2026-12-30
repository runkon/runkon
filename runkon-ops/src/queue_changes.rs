//! [`QueueOps`]' changes: add, move, remove, retry, hold and mark items, and pause, stop and
//! ask the runner. Each checks what runkon checks and what the host's [`OpsHost::may`] adds,
//! stores the host's own edit from [`OpsHost::change`] in the same write as runkon's change
//! of an item, and tries again when another process wrote the item in between.

use std::collections::HashSet;
use std::str::FromStr;

use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use runkon_flow::types::WorkflowRun;
use runkon_queue::{
    AfterHold, AfterTarget, Claim, ClaimEnd, Fenced, ItemId, ItemRevision, Park, Pause, PauseAllow,
    PhaseName, PhaseState, Placement, QueueError, QueueEvent, QueueItem, RemoveOutcome,
    RetryOption, RunnerRecord, SendBackReason, StoredItem,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::{IdKind, OpError, Refusal, RefusalCode};
use crate::host::{ItemAction, OpsHost, QueueAction};
use crate::queue::{
    as_json, decode, item_refusal, not_found, parse_item_id, ItemView, QueueOps, QueueReads,
};

/// How often an operation reads, decides and writes before it gives up with
/// `changed_meanwhile`.
const MAX_TRIES: usize = 5;

impl<P, H> QueueOps<P, H>
where
    P: Serialize + DeserializeOwned,
    H: OpsHost<P>,
{
    /// Add an item for each of `requests`, in the order given, as one block at `place`.
    ///
    /// [`OpsHost::new_item`] makes each item, and a refusal of any of them adds none. The
    /// store then adds them in one step. An item whose id or
    /// [unique key](runkon_queue::NewItem::unique_key) is already queued isn't added again:
    /// its entry is that item, with [`already_queued`](AddedItem::already_queued).
    ///
    /// Refusals: the host's; `anchor_not_found`; `invalid_placement`. Errors:
    /// [`OpError::Failed`] for a store's error, or an item the host made that the store
    /// refuses (an empty phase plan, say).
    pub fn add(
        &self,
        requests: Vec<H::AddRequest>,
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Added<H::ItemDetail>, OpError> {
        let mut new = Vec::with_capacity(requests.len());
        for request in requests {
            let item = self.host.new_item(request)?;
            new.push(
                item.encode()
                    .map_err(OpError::during("add: encoding the new item"))?,
            );
        }
        let made: Vec<ItemId> = new.iter().map(|item| item.id).collect();
        let stored = self
            .stores
            .queue
            .enqueue_at(new, place.clone(), now)
            .map_err(|error| placement_refusal(error, &place))?;
        let views = self.views(&stored, now)?;
        let at = truncate(now);
        let items = stored
            .iter()
            .zip(made)
            .zip(views)
            .map(|((stored, made), item)| AddedItem {
                item,
                already_queued: stored.id != made || stored.created_at != at,
            })
            .collect();
        Ok(Added {
            items,
            runner_live: self.runner_live(now)?,
        })
    }
}

impl<P, H> QueueOps<P, H>
where
    P: Serialize + DeserializeOwned,
    H: OpsHost<P>,
{
    /// Move `items` as one block, in the order given, to `place`. Every other item keeps its
    /// order. Order decides which item starts next; an item that started keeps its claim, its
    /// run and its place in a pool.
    ///
    /// The items are read for the host's [`may`](OpsHost::may), and then moved in one step.
    /// That step isn't fenced by what was read, so the host's answer may be about a copy a
    /// moment old.
    ///
    /// Refusals: `invalid_item_id` and `item_not_found`, naming every such item; the host's;
    /// `anchor_not_found`; `invalid_placement` (no items, one given twice, or the anchor among
    /// them).
    pub fn move_items<S: AsRef<str>>(
        &self,
        items: &[S],
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Moved, OpError> {
        let given = parse_ids(items)?;
        let stored = self.read_all(&given)?;
        self.may_all(&stored, &ItemAction::Move)?;
        let ids: Vec<ItemId> = given.iter().map(|(id, _)| *id).collect();
        let order = self
            .stores
            .queue
            .reposition(&ids, place.clone(), now)
            .map_err(|error| placement_refusal(error, &place))?;
        Ok(Moved {
            order: order.iter().map(|item| item.id).collect(),
            runner_live: self.runner_live(now)?,
        })
    }

    /// Remove `items` from the queue, all of them or none.
    ///
    /// It refuses an item whose run hasn't ended, naming the item and its run
    /// (`item_in_flight`):
    ///
    /// - a run of the item that isn't over, whether or not its engine is alive: the runner
    ///   resumes a run whose engine died;
    /// - a claim that holds, with no run yet or a resume chosen: the runner is starting it;
    /// - a claim that holds, granted after its run ended: the runner is opening that run
    ///   again. So is a claim on a run whose end time can't be read.
    ///
    /// A claim that holds on a run that ended after the claim was granted is one the runner
    /// hasn't noticed yet. The operation ends that claim, the one it read and no newer one,
    /// and tries again. A pool place the item held then runs out with its lease.
    ///
    /// The store removes the items only when none of them changed or was claimed since they
    /// were read, so a runner that claims an item meanwhile keeps it, and nothing is removed:
    /// the next try refuses. An item given twice is removed once.
    ///
    /// Refusals: `invalid_item_id` and `item_not_found`, naming every such item;
    /// `item_in_flight`; the host's; `changed_meanwhile`.
    pub fn remove<S: AsRef<str>>(
        &self,
        items: &[S],
        now: DateTime<Utc>,
    ) -> Result<Removed<H::ItemDetail>, OpError> {
        let mut seen = HashSet::new();
        let given: Vec<(ItemId, &str)> = parse_ids(items)?
            .into_iter()
            .filter(|(id, _)| seen.insert(*id))
            .collect();
        let names: Vec<&str> = given.iter().map(|(_, text)| *text).collect();
        let removed = retrying(&names, || {
            let stored = self.read_all(&given)?;
            let mut in_flight = Vec::new();
            let mut unnoticed = Vec::new();
            for (item, (_, text)) in stored.iter().zip(&given) {
                match self.flight(item, now)? {
                    Flight::Ended => {}
                    Flight::Going { run } => in_flight.push((*text, run)),
                    Flight::Unnoticed(claim) => unnoticed.push(claim),
                }
            }
            if !in_flight.is_empty() {
                return Err(in_flight_refusal(&in_flight).into());
            }
            self.may_all(&stored, &ItemAction::Remove)?;
            if !unnoticed.is_empty() {
                for claim in &unnoticed {
                    // Fenced by the claim read, so a newer one is left alone. Applied or not,
                    // the next try reads the item again.
                    match self.stores.queue.end_claim(claim, ClaimEnd::Succeeded, now) {
                        Ok(_) | Err(QueueError::NotFound(_)) => {}
                        Err(error) => {
                            let what = format!("remove: ending the claim on item {}", claim.item);
                            return Err(OpError::during(what)(error));
                        }
                    }
                }
                return Ok(Try::Again);
            }
            let revisions: Vec<ItemRevision> = stored.iter().map(ItemRevision::of).collect();
            match self
                .stores
                .queue
                .remove_unchanged(&revisions, now)
                .map_err(OpError::during("remove: removing the items"))?
            {
                RemoveOutcome::Removed => Ok(Try::Done(stored)),
                RemoveOutcome::Blocked(_) => Ok(Try::Again),
            }
        })?;
        let items = removed
            .iter()
            .map(|item| self.view_without_wait(item))
            .collect::<Result<_, _>>()?;
        Ok(Removed {
            items,
            runner_live: self.runner_live(now)?,
        })
    }

    /// Retry the parked `item` with `option`, or with the park's recommended option when
    /// `None`. The retry clears the park, the item's `after` hold and its attempts.
    ///
    /// The park offers the options [`OpsHost::retry_options`] answers, or the stored ones,
    /// the same its view's park and wait show.
    ///
    /// Refusals: `invalid_item_id`; `item_not_found`; `item_not_parked`;
    /// `option_not_offered`, whose message lists the options the park offers; the host's;
    /// `changed_meanwhile`.
    pub fn retry(
        &self,
        item: &str,
        option: Option<RetryOption>,
        now: DateTime<Utc>,
    ) -> Result<ItemChanged<H::ItemDetail>, OpError> {
        let (stored, ()) = self.change_item(item, now, |stored| {
            let (offered, chosen) = self.prepare_retry(stored, item, option.as_ref())?;
            stored
                .retry(chosen.clone(), now)
                .map_err(|error| retry_refusal(error, &offered, &chosen, item))?;
            Ok((ItemAction::Retry { option: chosen }, ()))
        })?;
        self.changed(&stored, now)
    }

    /// Hold `item` until `request.other` is done.
    ///
    /// An item that isn't parked then carries on where it is. A parked one is retried once
    /// `other` is done, with `request.option` or the park's recommended one: its park and
    /// attempts are cleared now, and the option applies at the release. The option is only
    /// for a parked item.
    ///
    /// With `request.phase`, the item runs its earlier phases as usual and waits only before
    /// that phase. A parked item given a phase is retried now, with the option, and keeps a
    /// plain hold on that phase.
    ///
    /// With `request.accept_done`, an `other` that is already done is accepted: the hold is
    /// set, and the runner's next poll releases it as when `other` finishes meanwhile (for a
    /// parked item, with the retry's `queue.item_retried` event). Without it, a done `other`
    /// is refused.
    ///
    /// `other` is read in the same try, but the write is fenced by `item` only: `other`
    /// finishing meanwhile releases the hold at the runner's next poll.
    ///
    /// Refusals: `invalid_item_id`; `item_not_found`; `item_done`; `invalid_after` (the
    /// item itself, a done item without `accept_done` or one not in the queue, a cycle, a
    /// phase the item doesn't have, and a phase it is running or gated in, or is past);
    /// `item_not_parked` for an option on an item that isn't parked; `option_not_offered`;
    /// the host's; `changed_meanwhile`.
    pub fn set_after(
        &self,
        item: &str,
        request: &SetAfter,
        now: DateTime<Utc>,
    ) -> Result<ItemChanged<H::ItemDetail>, OpError> {
        let SetAfter {
            other,
            option,
            phase,
            accept_done,
        } = request;
        let other = other.as_str();
        let other_id = parse_item_id(other)?;
        let hold = request.hold(other_id);
        let queue = &self.stores.queue;
        let lookup = |id: &ItemId| -> Result<Option<AfterTarget>, QueueError> {
            Ok(queue.get(id)?.map(|stored| AfterTarget::of(&stored)))
        };
        let (stored, ()) = self.change_item(item, now, |stored| {
            if stored.is_done() {
                return Err(done(item));
            }
            let then = match stored.park.clone() {
                None => {
                    if option.is_some() {
                        return Err(item_refusal(
                            RefusalCode::ItemNotParked,
                            format!("item {item} isn't parked, so it takes no retry option"),
                            item,
                        ));
                    }
                    stored
                        .set_after_hold(hold.clone(), lookup, now)
                        .map_err(|error| after_refusal(error, item, other))?;
                    None
                }
                Some(_) => {
                    let (offered, chosen) = self.prepare_retry(stored, item, option.as_ref())?;
                    stored
                        .retry_after_hold(chosen.clone(), hold.clone(), lookup, now)
                        .map_err(|error| match error {
                            QueueError::InvalidTransition { .. } => {
                                retry_refusal(error, &offered, &chosen, item)
                            }
                            other_error => after_refusal(other_error, item, other),
                        })?;
                    Some(chosen)
                }
            };
            let action = ItemAction::SetAfter {
                other: other_id,
                then,
                phase: phase.clone(),
                accept_done: *accept_done,
            };
            Ok((action, ()))
        })?;
        self.changed(&stored, now)
    }

    /// Release `item` from its `after` hold now, as if the other item were done: the retry
    /// option chosen with the hold, if any, applies.
    ///
    /// Refusals: `invalid_item_id`; `item_not_found`; `item_parked`; `item_done`;
    /// `no_after_hold`; the host's; `changed_meanwhile`.
    pub fn release_after(
        &self,
        item: &str,
        now: DateTime<Utc>,
    ) -> Result<ItemChanged<H::ItemDetail>, OpError> {
        let (stored, ()) = self.change_item(item, now, |stored| {
            if stored.is_parked() {
                return Err(item_refusal(
                    RefusalCode::ItemParked,
                    format!("item {item} is parked: retry it instead"),
                    item,
                ));
            }
            if stored.is_done() {
                return Err(done(item));
            }
            if stored.after.is_none() {
                return Err(item_refusal(
                    RefusalCode::NoAfterHold,
                    format!("item {item} waits for no other item"),
                    item,
                ));
            }
            stored
                .release_after(now)
                .map_err(OpError::during(format!("release_after: item {item}")))?;
            Ok((ItemAction::ReleaseAfter, ()))
        })?;
        self.changed(&stored, now)
    }

    /// Mark the parked `item` as being fixed until `request.until`, by `by`, replacing an
    /// earlier mark. While the mark counts, the items waiting for it keep waiting.
    ///
    /// `by` is who is fixing it. An HTTP layer passes the caller it authorized, never a name
    /// from the request.
    ///
    /// Refusals: `invalid_item_id`; `item_not_found`; `item_not_parked`; `invalid_until`
    /// for an `until` not after now; the host's; `changed_meanwhile`.
    pub fn mark_being_fixed(
        &self,
        item: &str,
        request: &MarkBeingFixed,
        by: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<ItemChanged<H::ItemDetail>, OpError> {
        let (stored, ()) = self.change_item(item, now, |stored| {
            parked(stored, item)?;
            if request.until <= now {
                return Err(item_refusal(
                    RefusalCode::InvalidUntil,
                    format!("until {} is not after now ({now})", request.until),
                    item,
                ));
            }
            stored
                .mark_being_fixed(request.note.clone(), by.clone(), request.until, now)
                .map_err(OpError::during(format!("mark_being_fixed: item {item}")))?;
            let action = ItemAction::MarkBeingFixed {
                by: by.clone(),
                note: request.note.clone(),
                until: request.until,
            };
            Ok((action, ()))
        })?;
        self.changed(&stored, now)
    }

    /// Clear the parked `item`'s being-fixed mark. With no mark, nothing is written, and
    /// [`cleared`](BeingFixedCleared::cleared) is `false`.
    ///
    /// Refusals: `invalid_item_id`; `item_not_found`; `item_not_parked`; the host's;
    /// `changed_meanwhile`.
    pub fn clear_being_fixed(
        &self,
        item: &str,
        now: DateTime<Utc>,
    ) -> Result<BeingFixedCleared<H::ItemDetail>, OpError> {
        let (stored, cleared) = self.change_item(item, now, |stored| {
            parked(stored, item)?;
            Ok((ItemAction::ClearBeingFixed, stored.clear_being_fixed()))
        })?;
        let ItemChanged { item, runner_live } = self.changed(&stored, now)?;
        Ok(BeingFixedCleared {
            item,
            cleared,
            runner_live,
        })
    }

    /// Mark `item`'s base as conflicting in `files`: merging the new base into its work
    /// conflicts, and the host's merge resolves it at the item's turn, with no person.
    /// Replaces an earlier mark. The item keeps its place, phase, claim and turn; while it
    /// waits to start a phase, its view's wait is
    /// [`Wait::BaseConflict`](runkon_queue::Wait::BaseConflict), and
    /// [`needs_person`](crate::RunOps::needs_person) doesn't list it.
    ///
    /// This is the host's own call, not a person's, so it doesn't ask [`OpsHost::may`], and
    /// no HTTP route makes it. When the host's merge fails to resolve the conflict, the host
    /// parks the item with the files in the reason and clears the mark
    /// ([`clear_base_conflict`](Self::clear_base_conflict)).
    ///
    /// Refusals: `invalid_item_id`; `item_not_found`; `item_done`; `item_parked`;
    /// `changed_meanwhile`.
    pub fn set_base_conflict(
        &self,
        item: &str,
        files: Vec<String>,
        now: DateTime<Utc>,
    ) -> Result<ItemChanged<H::ItemDetail>, OpError> {
        let (stored, ()) = self.write_item(item, now, |stored| {
            if stored.is_done() {
                return Err(done(item));
            }
            if stored.is_parked() {
                return Err(item_refusal(
                    RefusalCode::ItemParked,
                    format!("item {item} is parked, so it waits for a person already"),
                    item,
                ));
            }
            stored
                .set_base_conflict(files.clone(), now)
                .map_err(OpError::during(format!("set_base_conflict: item {item}")))?;
            Ok((None, ()))
        })?;
        self.changed(&stored, now)
    }

    /// Clear `item`'s base-conflict mark, in any state. With no mark, nothing is written,
    /// and [`cleared`](BaseConflictCleared::cleared) is `false`.
    ///
    /// The host's own call, as [`set_base_conflict`](Self::set_base_conflict) is: it
    /// doesn't ask [`OpsHost::may`].
    ///
    /// Refusals: `invalid_item_id`; `item_not_found`; `changed_meanwhile`.
    pub fn clear_base_conflict(
        &self,
        item: &str,
        now: DateTime<Utc>,
    ) -> Result<BaseConflictCleared<H::ItemDetail>, OpError> {
        let (stored, cleared) =
            self.write_item(item, now, |stored| Ok((None, stored.clear_base_conflict())))?;
        let ItemChanged { item, runner_live } = self.changed(&stored, now)?;
        Ok(BaseConflictCleared {
            item,
            cleared,
            runner_live,
        })
    }

    /// Send `item`, which waits for its phase, back to the earlier phase `to`, for `reason`
    /// ([`QueueItem::send_back`]): it waits there with no run, fresh attempts and its place
    /// in the queue, and keeps a record of `reason` that the host hands to the phase's next
    /// run. Past `to`'s [`max_send_backs`](runkon_queue::PhaseDef::max_send_backs) it is
    /// parked for a person instead, with `reason`'s kind and text.
    ///
    /// This is the host's own call, as [`set_base_conflict`](Self::set_base_conflict) is: it
    /// doesn't ask [`OpsHost::may`], and no HTTP route makes it. Nothing here delivers
    /// events: [`SentBack::events`] has the
    /// [`QueueEvent::ItemSentBack`] (or the park's event) for the host to deliver.
    ///
    /// Refusals: `invalid_item_id`; `item_not_found`; `item_done`; `item_parked`;
    /// `invalid_send_back` (an empty kind or text, a phase that isn't one of the item's or
    /// doesn't come before the one it waits in, or an item that isn't waiting for a phase or
    /// is claimed); `changed_meanwhile`.
    pub fn send_back(
        &self,
        item: &str,
        to: &PhaseName,
        reason: SendBackReason,
        now: DateTime<Utc>,
    ) -> Result<SentBack<H::ItemDetail>, OpError> {
        let (stored, events) = self.write_item(item, now, |stored| {
            if stored.is_done() {
                return Err(done(item));
            }
            if stored.is_parked() {
                return Err(item_refusal(
                    RefusalCode::ItemParked,
                    format!("item {item} is parked: retry it instead"),
                    item,
                ));
            }
            let events = stored
                .send_back(&self.phases, to, reason.clone(), now)
                .map_err(|error| send_back_refusal(error, item))?;
            Ok((None, events))
        })?;
        let ItemChanged { item, runner_live } = self.changed(&stored, now)?;
        Ok(SentBack {
            item,
            events,
            runner_live,
        })
    }

    /// Pause the runner: it keeps the queue's books, but starts nothing new, except what
    /// `request.allow` permits, until [`resume`](Self::resume) or `request.until`. Replaces
    /// an earlier pause. It is stored apart from the runner, so it holds also for a runner
    /// that starts later.
    ///
    /// runkon checks the pause first, then [`OpsHost::may_change_queue`] is asked, and
    /// [`OpsHost::queue_changed`] is told once the pause is stored.
    ///
    /// Refusals: `invalid_pause`, for an empty reason or an `until` not after now; the
    /// host's.
    pub fn pause(&self, request: &PauseRequest, now: DateTime<Utc>) -> Result<Paused, OpError> {
        let mut pause = Pause::new(request.reason.clone(), now).allowing(request.allow);
        if let Some(until) = request.until {
            pause = pause.until(until);
        }
        // As the store keeps it, and checks it.
        pause.since = truncate(pause.since);
        pause.until = pause.until.map(truncate);
        pause.check(truncate(now)).map_err(pause_refusal)?;
        let action = QueueAction::Pause {
            request: request.clone(),
        };
        self.may_change(&action)?;
        self.stores
            .runner
            .set_paused(Some(pause.clone()), now)
            .map_err(pause_refusal)?;
        self.host.queue_changed(&action);
        Ok(Paused {
            pause,
            runner_live: self.runner_live(now)?,
        })
    }

    /// Clear the pause. With no pause stored, nothing is written.
    ///
    /// Refusals: only the host's ([`OpsHost::may_change_queue`]). [`OpsHost::queue_changed`]
    /// is told when a pause was cleared.
    pub fn resume(&self, now: DateTime<Utc>) -> Result<Resumed, OpError> {
        let action = QueueAction::Resume;
        self.may_change(&action)?;
        let before = self
            .stores
            .runner
            .set_paused(None, now)
            .map_err(OpError::during("resume: clearing the pause"))?;
        if before.is_some() {
            self.host.queue_changed(&action);
        }
        Ok(Resumed {
            cleared: before.filter(|pause| pause.is_active(now)),
            runner_live: self.runner_live(now)?,
        })
    }

    /// Ask the live runner to stop at its next poll. Runs go on. With no runner live,
    /// nothing changes.
    ///
    /// Refusals: only the host's ([`OpsHost::may_change_queue`]). [`OpsHost::queue_changed`]
    /// is told when the stop was stored for a live runner.
    pub fn stop_runner(&self, now: DateTime<Utc>) -> Result<StopAsked, OpError> {
        let action = QueueAction::StopRunner;
        self.may_change(&action)?;
        let runner_live = self
            .stores
            .runner
            .request_stop(now)
            .map_err(OpError::during("stop_runner: asking the runner to stop"))?;
        if runner_live {
            self.host.queue_changed(&action);
        }
        Ok(StopAsked { runner_live })
    }

    /// Withdraw a stop asked for, before the runner was told of it.
    ///
    /// [`withdrawn`](StopCancelled::withdrawn) is `false`, and nothing changes, when no
    /// runner is live or no stop was asked for. [`OpsHost::queue_changed`] is told when the
    /// stop was withdrawn.
    ///
    /// Refusals: `stop_already_delivered`, when the live runner was told already and is
    /// stopping (start another once it has); the host's ([`OpsHost::may_change_queue`]),
    /// asked after runkon's check.
    pub fn cancel_stop(&self, now: DateTime<Utc>) -> Result<StopCancelled, OpError> {
        let runner = &self.stores.runner;
        let record = runner
            .runner()
            .map_err(OpError::during("cancel_stop: reading the runner record"))?;
        if delivered(record.as_ref(), now) {
            return Err(stop_delivered());
        }
        let action = QueueAction::CancelStop;
        self.may_change(&action)?;
        let withdrawn = runner
            .cancel_stop(now)
            .map_err(OpError::during("cancel_stop: withdrawing the stop"))?;
        let record = runner
            .runner()
            .map_err(OpError::during("cancel_stop: reading the runner record"))?;
        let live = record.as_ref().filter(|record| record.is_live(now));
        // The runner was told in between.
        if !withdrawn && delivered(record.as_ref(), now) {
            return Err(stop_delivered());
        }
        if withdrawn {
            self.host.queue_changed(&action);
        }
        Ok(StopCancelled {
            withdrawn,
            runner_live: live.is_some(),
        })
    }

    /// Ask the live runner to drop the holds it keeps on pools for its admission check, and
    /// ask the host again at its next poll. With no runner live, nothing changes.
    ///
    /// Refusals: only the host's ([`OpsHost::may_change_queue`]). [`OpsHost::queue_changed`]
    /// is told when the request was stored for a live runner.
    pub fn drop_holds(&self, now: DateTime<Utc>) -> Result<HoldsDropped, OpError> {
        let action = QueueAction::DropHolds;
        self.may_change(&action)?;
        let runner_live = self
            .stores
            .runner
            .drop_holds(now)
            .map_err(OpError::during("drop_holds: asking the runner"))?;
        if runner_live {
            self.host.queue_changed(&action);
        }
        Ok(HoldsDropped { runner_live })
    }

    /// Whether a runner is live at `now`.
    fn runner_live(&self, now: DateTime<Utc>) -> Result<bool, OpError> {
        let record = self
            .stores
            .runner
            .runner()
            .map_err(OpError::during("reading the runner record"))?;
        Ok(record.is_some_and(|record| record.is_live(now)))
    }

    /// For a retry of the parked `stored` with `option` (or the recommended one): the
    /// options it offers now ([`offered`](QueueOps::offered)) and the one chosen from them,
    /// or `item_not_parked` / `option_not_offered`.
    ///
    /// The host's options are put in `stored`'s park, the copy the retry checks the choice
    /// against and clears, so the store's transition check doesn't use the stored ones.
    fn prepare_retry(
        &self,
        stored: &mut StoredItem,
        item: &str,
        option: Option<&RetryOption>,
    ) -> Result<(Vec<RetryOption>, RetryOption), OpError> {
        let decoded: QueueItem<P> = decode(stored)?;
        let offered = self.offered(&decoded, parked(stored, item)?);
        let chosen = chosen_option(&offered, option, item)?;
        if let Some(park) = stored.park.as_mut() {
            park.options = offered.clone();
        }
        Ok((offered, chosen))
    }

    /// The host's answer about the queue-wide `action`.
    fn may_change(&self, action: &QueueAction) -> Result<(), OpError> {
        self.host.may_change_queue(action).map_err(OpError::Refused)
    }

    /// The host's answer about `action` on `stored`.
    fn may(&self, stored: &StoredItem, action: &ItemAction) -> Result<(), OpError> {
        let item: QueueItem<P> = decode(stored)?;
        self.host.may(&item, action).map_err(OpError::Refused)
    }

    /// The host's answer about `action` on each of `stored`; the first refusal ends it.
    fn may_all(&self, stored: &[StoredItem], action: &ItemAction) -> Result<(), OpError> {
        stored.iter().try_for_each(|item| self.may(item, action))
    }

    /// Every item of `given`, read now, or `item_not_found` naming every one that isn't
    /// stored.
    fn read_all(&self, given: &[(ItemId, &str)]) -> Result<Vec<StoredItem>, OpError> {
        let mut stored = Vec::with_capacity(given.len());
        let mut missing = Vec::new();
        for (id, text) in given {
            match self
                .stores
                .queue
                .get(id)
                .map_err(OpError::during(format!("reading item {text}")))?
            {
                Some(item) => stored.push(item),
                None => missing.push(*text),
            }
        }
        if missing.is_empty() {
            Ok(stored)
        } else {
            Err(not_found(&missing).into())
        }
    }

    /// Read `item`, let `decide` check it and change a copy, ask the host whether it may, let
    /// the host change the copy too ([`OpsHost::change`]), and write the copy fenced by the
    /// revision read, in one write. A stale write starts the next try, which reads, checks and
    /// asks everything again. A copy that `decide` left as it was isn't written, and the host
    /// isn't asked to change it.
    ///
    /// Returns the item as stored after the write, and what `decide` returned with the action.
    fn change_item<T>(
        &self,
        item: &str,
        now: DateTime<Utc>,
        mut decide: impl FnMut(&mut StoredItem) -> Result<(ItemAction, T), OpError>,
    ) -> Result<(StoredItem, T), OpError> {
        self.write_item(item, now, |stored| {
            decide(stored).map(|(action, value)| (Some(action), value))
        })
    }

    /// [`change_item`](Self::change_item), for a person's action (`Some`), which the host
    /// is asked about, or for the host's own call (`None`), which it isn't.
    fn write_item<T>(
        &self,
        item: &str,
        now: DateTime<Utc>,
        mut decide: impl FnMut(&mut StoredItem) -> Result<(Option<ItemAction>, T), OpError>,
    ) -> Result<(StoredItem, T), OpError> {
        let id = parse_item_id(item)?;
        retrying(&[item], || {
            let read = self.stored(&id, item)?;
            let mut changed = read.clone();
            let (action, value) = decide(&mut changed)?;
            if let Some(action) = &action {
                self.may(&read, action)?;
            }
            if changed == read {
                return Ok(Try::Done((read, value)));
            }
            if let Some(action) = &action {
                changed = self.host_change(action, &read, changed, item)?;
            }
            match self.stores.queue.update(&changed, now) {
                Ok(Fenced::Applied(stored)) => Ok(Try::Done((stored, value))),
                Ok(Fenced::Stale) => Ok(Try::Again),
                Err(QueueError::NotFound(_)) => Err(not_found(&[item]).into()),
                Err(error) => Err(OpError::during(format!("updating item {item}"))(error)),
            }
        })
    }

    /// `changed`, runkon's change of `read` for `action`, with the host's own edit
    /// ([`OpsHost::change`]). Fails when the host changed what belongs to the store or the
    /// item's identity.
    fn host_change(
        &self,
        action: &ItemAction,
        read: &StoredItem,
        changed: StoredItem,
        item: &str,
    ) -> Result<StoredItem, OpError> {
        let before: QueueItem<P> = decode(read)?;
        let mut after: QueueItem<P> = decode(&changed)?;
        let what = format!("item {item}: encoding the host's change");
        // The payload as it reads back before the host's edit, to tell whether it edited it.
        let unedited =
            serde_json::to_value(&after.payload).map_err(OpError::during(what.as_str()))?;
        self.host.change(action, &before, &mut after)?;
        let touched = if after.id != changed.id {
            Some("id")
        } else if after.revision != changed.revision {
            Some("revision")
        } else if after.created_at != changed.created_at {
            Some("creation time")
        } else if after.claim != changed.claim || after.claim_generation != changed.claim_generation
        {
            Some("claim")
        } else {
            None
        };
        if let Some(field) = touched {
            return Err(OpError::failed(format!(
                "the host's change of item {item} changed its {field}; only the payload, \
                 phase, park, hold and marks may change"
            )));
        }
        let edited = after.encode().map_err(OpError::during(what))?;
        // A payload the host didn't edit keeps its JSON as stored, also when it doesn't read
        // back the same.
        if edited.payload == unedited {
            Ok(QueueItem {
                payload: changed.payload,
                ..edited
            })
        } else {
            Ok(edited)
        }
    }

    /// The result of a change to `stored`: its view, with what it waits for now.
    fn changed(
        &self,
        stored: &StoredItem,
        now: DateTime<Utc>,
    ) -> Result<ItemChanged<H::ItemDetail>, OpError> {
        let mut views = self.views(std::slice::from_ref(stored), now)?;
        // One item in, one view out.
        let item = views.pop().ok_or_else(|| {
            OpError::failed(format!("no view of item {} after its change", stored.id))
        })?;
        Ok(ItemChanged {
            item,
            runner_live: self.runner_live(now)?,
        })
    }

    /// Whether `item`'s run has ended, for [`remove`](Self::remove).
    fn flight(&self, item: &StoredItem, now: DateTime<Utc>) -> Result<Flight, OpError> {
        let (phase_run, resume) = match &item.phase {
            PhaseState::InPhase { run_id, resume, .. } => (run_id.clone(), resume.is_some()),
            PhaseState::Pending | PhaseState::Done { .. } => (None, false),
        };
        let run_id = phase_run.or_else(|| {
            let park = item.park.as_ref()?;
            park.reason.run_id().map(str::to_string)
        });
        let run = match &run_id {
            Some(id) => self
                .stores
                .runs
                .get_run(id)
                .map_err(OpError::during(format!(
                    "reading run {id} of item {}",
                    item.id
                )))?,
            None => None,
        };
        // Whether or not its engine is alive: the runner resumes one that died.
        if run.as_ref().is_some_and(|run| !run.status.is_terminal()) {
            return Ok(Flight::Going { run: run_id });
        }
        // As the store compares, in whole microseconds.
        let Some(claim) = item
            .claim
            .as_ref()
            .filter(|_| item.has_live_claim(truncate(now)))
        else {
            return Ok(Flight::Ended);
        };
        let ended = run
            .as_ref()
            .filter(|_| !resume)
            .and_then(|run| run.ended_at.as_deref())
            .and_then(WorkflowRun::parse_stored_time);
        match ended {
            // The run ended under this claim, and the runner hasn't noticed yet.
            Some(ended) if ended >= claim.since => Ok(Flight::Unnoticed(claim.clone())),
            // Starting or resuming, or opening an ended run again.
            _ => Ok(Flight::Going { run: run_id }),
        }
    }
}

/// Whether an item's run has ended.
enum Flight {
    /// It has, or the item has none, and nobody holds a claim on it.
    Ended,
    /// It hasn't, or the runner is starting or resuming it. `run` is the run, if it has one.
    Going { run: Option<String> },
    /// It has, under this claim, which the runner hasn't ended yet.
    Unnoticed(Claim),
}

/// One try's outcome.
enum Try<T> {
    Done(T),
    /// Someone wrote in between: try again.
    Again,
}

/// Run `attempt` until it is done, at most [`MAX_TRIES`] times, then refuse with
/// `changed_meanwhile` about `items`.
fn retrying<T>(
    items: &[&str],
    mut attempt: impl FnMut() -> Result<Try<T>, OpError>,
) -> Result<T, OpError> {
    for _ in 0..MAX_TRIES {
        if let Try::Done(value) = attempt()? {
            return Ok(value);
        }
    }
    let message = format!(
        "{} changed each of the {MAX_TRIES} times this tried; read it again and decide again",
        match items {
            [one] => format!("item {one}"),
            many => format!("the items {}", many.join(", ")),
        }
    );
    let refusal = Refusal::new(RefusalCode::ChangedMeanwhile, message)
        .about_all(IdKind::Item, items.iter().copied());
    Err(refusal.into())
}

/// Every text of `items` as an [`ItemId`], each with its text, or `invalid_item_id` naming
/// every one that isn't.
fn parse_ids<S: AsRef<str>>(items: &[S]) -> Result<Vec<(ItemId, &str)>, OpError> {
    let mut ids = Vec::with_capacity(items.len());
    let mut bad = Vec::new();
    for item in items {
        let text = item.as_ref();
        match ItemId::from_str(text) {
            Ok(id) => ids.push((id, text)),
            Err(_) => bad.push(text),
        }
    }
    if bad.is_empty() {
        return Ok(ids);
    }
    let listed: Vec<String> = bad.iter().map(|text| format!("{text:?}")).collect();
    let message = format!(
        "invalid item id {}: not the id of a queue item",
        listed.join(", ")
    );
    let refusal = Refusal::new(RefusalCode::InvalidItemId, message)
        .about_all(IdKind::Item, bad.iter().copied());
    Err(refusal.into())
}

/// `item_in_flight`, naming each item and its run.
fn in_flight_refusal(items: &[(&str, Option<String>)]) -> Refusal {
    let described: Vec<String> = items
        .iter()
        .map(|(item, run)| match run {
            Some(run) => format!("item {item} (run {run})"),
            None => format!("item {item} (being started)"),
        })
        .collect();
    let message = format!(
        "the run hasn't ended, so nothing was removed: {}",
        described.join(", ")
    );
    let refusal = Refusal::new(RefusalCode::ItemInFlight, message)
        .about_all(IdKind::Item, items.iter().map(|(item, _)| *item));
    refusal.about_all(IdKind::Run, items.iter().filter_map(|(_, run)| run.clone()))
}

/// What a store's error from retrying with `chosen`, of the `offered` options, is to the
/// caller: `option_not_offered` for a transition the store refuses.
fn retry_refusal(
    error: QueueError,
    offered: &[RetryOption],
    chosen: &RetryOption,
    item: &str,
) -> OpError {
    match error {
        QueueError::InvalidTransition { .. } => not_offered(offered, chosen, item),
        other => OpError::during(format!("retry: item {item}"))(other),
    }
}

/// What an error from checking or storing a pause is to the caller: `invalid_pause` for a
/// pause runkon refuses.
fn pause_refusal(error: QueueError) -> OpError {
    match error {
        QueueError::InvalidPause(why) => {
            Refusal::new(RefusalCode::InvalidPause, format!("invalid pause: {why}")).into()
        }
        other => OpError::during("pause: storing the pause")(other),
    }
}

/// Whether `record` is a live runner that was told to stop already.
fn delivered(record: Option<&RunnerRecord>, now: DateTime<Utc>) -> bool {
    record
        .is_some_and(|record| record.is_live(now) && record.stop_requested && record.stop_delivered)
}

/// `stop_already_delivered`.
fn stop_delivered() -> OpError {
    Refusal::new(
        RefusalCode::StopAlreadyDelivered,
        "the runner was already told to stop, and is stopping",
    )
    .into()
}

/// What a store's error from a placement is to the caller.
fn placement_refusal(error: QueueError, place: &Placement) -> OpError {
    match error {
        QueueError::NotFound(id) if place.anchor() == Some(id) => Refusal::new(
            RefusalCode::AnchorNotFound,
            format!("no queue item has the id {id}, to place the items next to"),
        )
        .about(IdKind::Item, id.to_string())
        .into(),
        QueueError::NotFound(id) => not_found(&[&id.to_string()]).into(),
        QueueError::InvalidPlacement(why) => Refusal::new(
            RefusalCode::InvalidPlacement,
            format!("invalid placement: {why}"),
        )
        .into(),
        other => OpError::during("placing the items")(other),
    }
}

/// What a store's error from setting an `after` hold is to the caller.
fn after_refusal(error: QueueError, item: &str, other: &str) -> OpError {
    match error {
        QueueError::InvalidAfter(why) => {
            Refusal::new(RefusalCode::InvalidAfter, format!("invalid after: {why}"))
                .about(IdKind::Item, item)
                .about(IdKind::Item, other)
                .into()
        }
        other_error => {
            OpError::during(format!("set_after: item {item} after {other}"))(other_error)
        }
    }
}

/// What an item's error from a send-back is to the caller.
fn send_back_refusal(error: QueueError, item: &str) -> OpError {
    match error {
        QueueError::InvalidSendBack { reason, .. } => item_refusal(
            RefusalCode::InvalidSendBack,
            format!("item {item} can't be sent back: {reason}"),
            item,
        ),
        other => OpError::during(format!("send_back: item {item}"))(other),
    }
}

/// `stored`'s park, or `item_not_parked`.
fn parked<'a>(stored: &'a StoredItem, item: &str) -> Result<&'a Park, OpError> {
    stored.park.as_ref().ok_or_else(|| {
        let state = if stored.is_done() {
            "done"
        } else {
            "not parked"
        };
        item_refusal(
            RefusalCode::ItemNotParked,
            format!("item {item} is {state}, so it has nothing to retry or mark"),
            item,
        )
    })
}

/// `item_done`.
fn done(item: &str) -> OpError {
    item_refusal(RefusalCode::ItemDone, format!("item {item} is done"), item)
}

/// The option to retry with: `option`, or the recommended one, the first of `offered`, which
/// must be one of `offered`.
fn chosen_option(
    offered: &[RetryOption],
    option: Option<&RetryOption>,
    item: &str,
) -> Result<RetryOption, OpError> {
    let chosen = match option {
        Some(option) => option.clone(),
        None => match offered.first() {
            Some(recommended) => recommended.clone(),
            None => return Err(not_offered(offered, &RetryOption::StartOver, item)),
        },
    };
    if offered.iter().any(|one| admits(one, &chosen)) {
        Ok(chosen)
    } else {
        Err(not_offered(offered, &chosen, item))
    }
}

/// Whether choosing `chosen` takes the offered option: the same option, or for
/// [`RetryOption::ResumeFrom`] the same run from any step. As `runkon-queue` decides.
fn admits(offered: &RetryOption, chosen: &RetryOption) -> bool {
    match (offered, chosen) {
        (RetryOption::ResumeFrom { run_id: a, .. }, RetryOption::ResumeFrom { run_id: b, .. }) => {
            a == b
        }
        _ => offered == chosen,
    }
}

/// `option_not_offered`, listing the `offered` options.
fn not_offered(offered: &[RetryOption], chosen: &RetryOption, item: &str) -> OpError {
    let offered: Vec<String> = offered.iter().map(option_text).collect();
    let offered = if offered.is_empty() {
        "none".to_string()
    } else {
        offered.join(", ")
    };
    item_refusal(
        RefusalCode::OptionNotOffered,
        format!(
            "item {item} can't be retried with {}; its park offers: {offered}",
            option_text(chosen)
        ),
        item,
    )
}

/// `option` in words, as its JSON names it.
fn option_text(option: &RetryOption) -> String {
    match option {
        RetryOption::ResumeFrom { run_id, .. } => format!("resume_from (run {run_id})"),
        RetryOption::RunPhaseAgain => "run_phase_again".to_string(),
        RetryOption::StartOver => "start_over".to_string(),
        RetryOption::CloseAsDone => "close_as_done".to_string(),
    }
}

/// `t` in whole microseconds, as the stores keep times.
fn truncate(t: DateTime<Utc>) -> DateTime<Utc> {
    // Only fails near the limits of the representable times; keep the time as given then.
    t.duration_trunc(TimeDelta::microseconds(1)).unwrap_or(t)
}

// ---------------------------------------------------------------------------------------
// Requests

/// The body of a move: the items, in the order they are to be in, and where they go.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct MoveItems {
    /// The items' ids.
    pub items: Vec<String>,
    /// Where they go.
    pub place: Placement,
}

/// The body of a removal: the items, all of which go, or none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct RemoveItems {
    /// The items' ids.
    pub items: Vec<String>,
}

runkon_pool::__schema_twin! {
    /// The body of a retry.
    #[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct RetryItem {
        /// One of the options the park offers, or `None` for the recommended one, the first.
        #[serde(default)]
        pub option: Option<RetryOption>,
    }
}

runkon_pool::__schema_twin! {
    omitted("phase");
    /// The body of an `after` hold.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct SetAfter {
        /// The id of the item to wait for.
        pub other: String,
        /// For a parked item, the retry option applied once `other` is done, or `None` for
        /// the recommended one. Not for an item that isn't parked. With `phase`, it is
        /// applied now.
        #[serde(default)]
        pub option: Option<RetryOption>,
        /// The phase to hold: the item runs its earlier phases as usual and waits before this
        /// one. `None` holds whichever phase it starts next.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub phase: Option<PhaseName>,
        /// Accept an `other` that is already done: the hold is released at the runner's next
        /// poll. Without it, a done `other` is refused.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        pub accept_done: bool,
    }
}

impl SetAfter {
    /// A hold on `other`, on whichever phase the item starts next, with no option.
    pub fn on(other: impl Into<String>) -> Self {
        Self {
            other: other.into(),
            option: None,
            phase: None,
            accept_done: false,
        }
    }

    /// With the retry option `option`, for a parked item.
    pub fn with_option(mut self, option: RetryOption) -> Self {
        self.option = Some(option);
        self
    }

    /// Holding only the phase `phase`.
    pub fn at_phase(mut self, phase: impl Into<PhaseName>) -> Self {
        self.phase = Some(phase.into());
        self
    }

    /// Accepting an `other` that is already done.
    pub fn accepting_done(mut self) -> Self {
        self.accept_done = true;
        self
    }

    /// The hold this asks for, on the item `other` as the caller parsed its id.
    pub fn hold(&self, other: ItemId) -> AfterHold {
        AfterHold {
            item: other,
            phase: self.phase.clone(),
            accept_done: self.accept_done,
        }
    }
}

/// What [`QueueOps::mark_being_fixed`] marks. Who is fixing it isn't part of it: that is the
/// caller.
///
/// Unknown fields are refused when it is deserialized, so a request can't name someone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct MarkBeingFixed {
    /// What is being done.
    pub note: String,
    /// When the mark runs out.
    pub until: DateTime<Utc>,
}

/// What [`QueueOps::pause`] sets.
///
/// Unknown fields are refused when it is deserialized: a misspelled `until` would otherwise
/// pause until someone resumes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct PauseRequest {
    /// Why, for the people who see the queue.
    pub reason: String,
    /// When it lifts by itself, or `None` to hold until resumed.
    #[serde(default)]
    pub until: Option<DateTime<Utc>>,
    /// What may still go on.
    #[serde(default)]
    pub allow: PauseAllow,
}

// ---------------------------------------------------------------------------------------
// Results

/// What [`QueueOps::add`] did. `D` is the host's [`ItemDetail`](OpsHost::ItemDetail).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Added<D> {
    /// One per request, in the order given.
    pub items: Vec<AddedItem<D>>,
    /// Whether a runner is live to start them. With none, nothing starts until one runs.
    pub runner_live: bool,
}

/// One request's item, from [`QueueOps::add`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct AddedItem<D> {
    /// The item, as stored after the change.
    pub item: ItemView<D>,
    /// Whether it was in the queue already, with the same id or unique key, so nothing was
    /// added for this request.
    pub already_queued: bool,
}

/// What [`QueueOps::move_items`] did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Moved {
    /// Every item's id, done ones too, in the queue's new order.
    pub order: Vec<ItemId>,
    /// Whether a runner is live, which order matters to.
    pub runner_live: bool,
}

/// What [`QueueOps::remove`] did.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Removed<D> {
    /// The items removed, as they were, each with no `wait`.
    pub items: Vec<ItemView<D>>,
    /// Whether a runner is live.
    pub runner_live: bool,
}

/// What a change to one item did: [`QueueOps::retry`], [`set_after`](QueueOps::set_after),
/// [`release_after`](QueueOps::release_after),
/// [`mark_being_fixed`](QueueOps::mark_being_fixed) and
/// [`set_base_conflict`](QueueOps::set_base_conflict).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ItemChanged<D> {
    /// The item, as stored after the change, with what it waits for now.
    pub item: ItemView<D>,
    /// Whether a runner is live to act on it. With none, nothing starts until one runs.
    pub runner_live: bool,
}

/// Declares a "mark cleared" result: the item, whether it had a mark, whether a runner is live.
/// One shape for every mark kind, so the types and their schemas can't drift apart.
macro_rules! cleared_mark {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[non_exhaustive]
        pub struct $name<D> {
            /// The item, as stored after the change.
            pub item: ItemView<D>,
            /// Whether it had a mark to clear.
            pub cleared: bool,
            /// Whether a runner is live.
            pub runner_live: bool,
        }
    };
}

cleared_mark! {
    /// What [`QueueOps::clear_being_fixed`] did.
    BeingFixedCleared
}

cleared_mark! {
    /// What [`QueueOps::clear_base_conflict`] did.
    BaseConflictCleared
}

/// What [`QueueOps::send_back`] did.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SentBack<D> {
    /// The item, as stored after the send-back, with what it waits for now.
    pub item: ItemView<D>,
    /// What the send-back made, for the host to deliver:
    /// [`QueueEvent::ItemSentBack`], or [`QueueEvent::ItemParked`] past the phase's limit.
    pub events: Vec<QueueEvent>,
    /// Whether a runner is live to start the item's phase.
    pub runner_live: bool,
}

/// What [`QueueOps::pause`] did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Paused {
    /// The pause in force, as stored.
    pub pause: Pause,
    /// Whether a runner is live to hold back. A runner that starts later is paused too.
    pub runner_live: bool,
}

runkon_pool::__schema_twin! {
    /// What [`QueueOps::resume`] did.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[non_exhaustive]
    pub struct Resumed {
        /// The pause cleared, or `None` when none held.
        pub cleared: Option<Pause>,
        /// Whether a runner is live to start work again.
        pub runner_live: bool,
    }
}

/// What [`QueueOps::stop_runner`] did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct StopAsked {
    /// Whether a runner was live to ask. With none, nothing changed.
    pub runner_live: bool,
}

/// What [`QueueOps::cancel_stop`] did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct StopCancelled {
    /// Whether a stop was withdrawn. `false` when none was asked for, or no runner is live.
    pub withdrawn: bool,
    /// Whether a runner is live.
    pub runner_live: bool,
}

/// What [`QueueOps::drop_holds`] did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct HoldsDropped {
    /// Whether a runner was live to ask. With none, nothing changed: a runner starts with no
    /// holds.
    pub runner_live: bool,
}

/// `into_json` for a result: `$items` turns the host's detail into JSON, and every field of
/// `$keep` stays as it is.
macro_rules! into_json {
    ($result:ident, $field:ident: $items:expr, [$($keep:ident),+]) => {
        impl<D: Serialize> $result<D> {
            fn into_json(self) -> Result<$result<serde_json::Value>, OpError> {
                Ok($result {
                    $field: $items(self.$field)?,
                    $($keep: self.$keep,)+
                })
            }
        }
    };
}

fn each_as_json<D: Serialize>(
    items: Vec<ItemView<D>>,
) -> Result<Vec<ItemView<serde_json::Value>>, OpError> {
    items.into_iter().map(as_json).collect()
}

fn added_as_json<D: Serialize>(
    items: Vec<AddedItem<D>>,
) -> Result<Vec<AddedItem<serde_json::Value>>, OpError> {
    items
        .into_iter()
        .map(|added| {
            Ok(AddedItem {
                item: as_json(added.item)?,
                already_queued: added.already_queued,
            })
        })
        .collect()
}

into_json!(Added, items: added_as_json, [runner_live]);
into_json!(Removed, items: each_as_json, [runner_live]);
into_json!(ItemChanged, item: as_json, [runner_live]);
into_json!(BeingFixedCleared, item: as_json, [cleared, runner_live]);

// ---------------------------------------------------------------------------------------
// Without the host's types

/// The changes of [`QueueOps`] with the host's add requests and detail as JSON, so a caller
/// that isn't generic over the host can keep them, as an HTTP router does.
///
/// [`QueueOps`] implements it. Each method is [`QueueOps`]' own of the same name.
pub trait QueueChanges: QueueReads {
    /// As [`QueueOps::add`], with each request read as the host's
    /// [`AddRequest`](OpsHost::AddRequest) first. Refusals: also `invalid_request` for one
    /// that isn't, with its index in the message, and then nothing is added. Errors: also
    /// [`OpError::Failed`] when a detail doesn't serialize.
    fn add(
        &self,
        requests: Vec<serde_json::Value>,
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Added<serde_json::Value>, OpError>;

    /// As [`QueueOps::move_items`].
    fn move_items(
        &self,
        items: &[String],
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Moved, OpError>;

    /// As [`QueueOps::remove`].
    fn remove(
        &self,
        items: &[String],
        now: DateTime<Utc>,
    ) -> Result<Removed<serde_json::Value>, OpError>;

    /// As [`QueueOps::retry`].
    fn retry(
        &self,
        item: &str,
        option: Option<RetryOption>,
        now: DateTime<Utc>,
    ) -> Result<ItemChanged<serde_json::Value>, OpError>;

    /// As [`QueueOps::set_after`].
    fn set_after(
        &self,
        item: &str,
        request: &SetAfter,
        now: DateTime<Utc>,
    ) -> Result<ItemChanged<serde_json::Value>, OpError>;

    /// As [`QueueOps::release_after`].
    fn release_after(
        &self,
        item: &str,
        now: DateTime<Utc>,
    ) -> Result<ItemChanged<serde_json::Value>, OpError>;

    /// As [`QueueOps::mark_being_fixed`].
    fn mark_being_fixed(
        &self,
        item: &str,
        request: &MarkBeingFixed,
        by: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<ItemChanged<serde_json::Value>, OpError>;

    /// As [`QueueOps::clear_being_fixed`].
    fn clear_being_fixed(
        &self,
        item: &str,
        now: DateTime<Utc>,
    ) -> Result<BeingFixedCleared<serde_json::Value>, OpError>;

    /// As [`QueueOps::pause`].
    fn pause(&self, request: &PauseRequest, now: DateTime<Utc>) -> Result<Paused, OpError>;

    /// As [`QueueOps::resume`].
    fn resume(&self, now: DateTime<Utc>) -> Result<Resumed, OpError>;

    /// As [`QueueOps::stop_runner`].
    fn stop_runner(&self, now: DateTime<Utc>) -> Result<StopAsked, OpError>;

    /// As [`QueueOps::cancel_stop`].
    fn cancel_stop(&self, now: DateTime<Utc>) -> Result<StopCancelled, OpError>;

    /// As [`QueueOps::drop_holds`].
    fn drop_holds(&self, now: DateTime<Utc>) -> Result<HoldsDropped, OpError>;
}

impl<P, H> QueueChanges for QueueOps<P, H>
where
    P: Serialize + DeserializeOwned,
    H: OpsHost<P>,
{
    fn add(
        &self,
        requests: Vec<serde_json::Value>,
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Added<serde_json::Value>, OpError> {
        let requests = requests
            .into_iter()
            .enumerate()
            .map(|(at, request)| {
                serde_json::from_value::<H::AddRequest>(request).map_err(|error| {
                    let message = format!("item {at} isn't one this host adds: {error}");
                    OpError::from(Refusal::new(RefusalCode::InvalidRequest, message))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        QueueOps::add(self, requests, place, now)?.into_json()
    }

    fn move_items(
        &self,
        items: &[String],
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Moved, OpError> {
        QueueOps::move_items(self, items, place, now)
    }

    fn remove(
        &self,
        items: &[String],
        now: DateTime<Utc>,
    ) -> Result<Removed<serde_json::Value>, OpError> {
        QueueOps::remove(self, items, now)?.into_json()
    }

    fn retry(
        &self,
        item: &str,
        option: Option<RetryOption>,
        now: DateTime<Utc>,
    ) -> Result<ItemChanged<serde_json::Value>, OpError> {
        QueueOps::retry(self, item, option, now)?.into_json()
    }

    fn set_after(
        &self,
        item: &str,
        request: &SetAfter,
        now: DateTime<Utc>,
    ) -> Result<ItemChanged<serde_json::Value>, OpError> {
        QueueOps::set_after(self, item, request, now)?.into_json()
    }

    fn release_after(
        &self,
        item: &str,
        now: DateTime<Utc>,
    ) -> Result<ItemChanged<serde_json::Value>, OpError> {
        QueueOps::release_after(self, item, now)?.into_json()
    }

    fn mark_being_fixed(
        &self,
        item: &str,
        request: &MarkBeingFixed,
        by: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<ItemChanged<serde_json::Value>, OpError> {
        QueueOps::mark_being_fixed(self, item, request, by, now)?.into_json()
    }

    fn clear_being_fixed(
        &self,
        item: &str,
        now: DateTime<Utc>,
    ) -> Result<BeingFixedCleared<serde_json::Value>, OpError> {
        QueueOps::clear_being_fixed(self, item, now)?.into_json()
    }

    fn pause(&self, request: &PauseRequest, now: DateTime<Utc>) -> Result<Paused, OpError> {
        QueueOps::pause(self, request, now)
    }

    fn resume(&self, now: DateTime<Utc>) -> Result<Resumed, OpError> {
        QueueOps::resume(self, now)
    }

    fn stop_runner(&self, now: DateTime<Utc>) -> Result<StopAsked, OpError> {
        QueueOps::stop_runner(self, now)
    }

    fn cancel_stop(&self, now: DateTime<Utc>) -> Result<StopCancelled, OpError> {
        QueueOps::cancel_stop(self, now)
    }

    fn drop_holds(&self, now: DateTime<Utc>) -> Result<HoldsDropped, OpError> {
        QueueOps::drop_holds(self, now)
    }
}

/// The schemas of the results that carry the host's detail, written by hand as those of the
/// views are: each is named without the detail's type.
#[cfg(feature = "utoipa")]
mod schema {
    use std::borrow::Cow;

    use utoipa::openapi::schema::Schema;
    use utoipa::openapi::RefOr;
    use utoipa::{PartialSchema, ToSchema};

    use super::{Added, AddedItem, BaseConflictCleared, BeingFixedCleared, ItemChanged, Removed};
    use crate::queue::schema::{array, collect, object, reference, Schemas};
    use crate::queue::ItemView;

    impl<D: ToSchema> PartialSchema for Added<D> {
        fn schema() -> RefOr<Schema> {
            let fields = [
                ("items", array(reference::<AddedItem<D>>()), true),
                ("runner_live", bool::schema(), true),
            ];
            object(
                fields,
                "What adding did: per request, in the order given, its item.",
            )
        }
    }

    impl<D: ToSchema> ToSchema for Added<D> {
        fn name() -> Cow<'static, str> {
            Cow::Borrowed("Added")
        }

        fn schemas(schemas: &mut Schemas) {
            collect::<AddedItem<D>>(schemas);
        }
    }

    impl<D: ToSchema> PartialSchema for AddedItem<D> {
        fn schema() -> RefOr<Schema> {
            let fields = [
                ("item", reference::<ItemView<D>>(), true),
                ("already_queued", bool::schema(), true),
            ];
            object(
                fields,
                "One request's item, and whether it was in the queue already.",
            )
        }
    }

    impl<D: ToSchema> ToSchema for AddedItem<D> {
        fn name() -> Cow<'static, str> {
            Cow::Borrowed("AddedItem")
        }

        fn schemas(schemas: &mut Schemas) {
            collect::<ItemView<D>>(schemas);
        }
    }

    impl<D: ToSchema> PartialSchema for Removed<D> {
        fn schema() -> RefOr<Schema> {
            let fields = [
                ("items", array(reference::<ItemView<D>>()), true),
                ("runner_live", bool::schema(), true),
            ];
            object(fields, "The items removed, as they were.")
        }
    }

    impl<D: ToSchema> ToSchema for Removed<D> {
        fn name() -> Cow<'static, str> {
            Cow::Borrowed("Removed")
        }

        fn schemas(schemas: &mut Schemas) {
            collect::<ItemView<D>>(schemas);
        }
    }

    impl<D: ToSchema> PartialSchema for ItemChanged<D> {
        fn schema() -> RefOr<Schema> {
            let fields = [
                ("item", reference::<ItemView<D>>(), true),
                ("runner_live", bool::schema(), true),
            ];
            object(
                fields,
                "The item after the change, and whether a runner is live to act on it.",
            )
        }
    }

    impl<D: ToSchema> ToSchema for ItemChanged<D> {
        fn name() -> Cow<'static, str> {
            Cow::Borrowed("ItemChanged")
        }

        fn schemas(schemas: &mut Schemas) {
            collect::<ItemView<D>>(schemas);
        }
    }

    /// The schema of a "mark cleared" result, named for the mark it clears.
    macro_rules! cleared_mark_schema {
        ($name:ident, $what:literal) => {
            impl<D: ToSchema> PartialSchema for $name<D> {
                fn schema() -> RefOr<Schema> {
                    let fields = [
                        ("item", reference::<ItemView<D>>(), true),
                        ("cleared", bool::schema(), true),
                        ("runner_live", bool::schema(), true),
                    ];
                    object(
                        fields,
                        concat!(
                            "The item after its ",
                            $what,
                            " mark was cleared, and whether it had one."
                        ),
                    )
                }
            }

            impl<D: ToSchema> ToSchema for $name<D> {
                fn name() -> Cow<'static, str> {
                    Cow::Borrowed(stringify!($name))
                }

                fn schemas(schemas: &mut Schemas) {
                    collect::<ItemView<D>>(schemas);
                }
            }
        };
    }

    cleared_mark_schema!(BeingFixedCleared, "being-fixed");
    cleared_mark_schema!(BaseConflictCleared, "base-conflict");
}
