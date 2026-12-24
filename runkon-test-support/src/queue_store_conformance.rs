//! The conformance suite for runkon-queue's queue stores.

/// Conformance tests for a runkon-queue store: the backend contract that
/// `runkon_queue::store` documents, checked through `QueueStore` and `SchemaStore` alone.
///
/// ```ignore
/// mod in_memory {
///     use runkon_queue::InMemoryQueueStore;
///     runkon_test_support::queue_store_conformance!(InMemoryQueueStore::new);
/// }
///
/// mod sqlite {
///     runkon_test_support::queue_store_conformance!(
///         sqlite_store,
///         newer_schema: sqlite_newer_schema
///     );
/// }
/// ```
///
/// - `make_store` is a function or closure taking no arguments and returning a fresh,
///   empty store that implements `QueueStore` and `SchemaStore`, owns its data (`'static`)
///   and is already migrated.
/// - `newer_schema` (optional) is a function or closure taking no arguments that builds a
///   database whose stored queue schema version is newer than this build's, and returns
///   `(opened, raw)`: `opened` is the result of opening it the checked way (which must be
///   `QueueError::NewerSchema`), and `raw` a store on the same database opened before the
///   newer version was recorded, whose `migrate` must refuse. Only a backend with a
///   persisted schema supplies it.
///
/// The macro expands to a `queue_conformance` module of `#[test]` functions, so invoke it
/// once per module. It names types by absolute path (`::runkon_queue`, `::chrono`,
/// `::ulid`, `::serde_json`), so it expands only in a crate that depends on runkon-queue,
/// chrono, ulid and serde_json. Times come from a [`FakeClock`](crate::FakeClock) far from
/// the real one, which catches a backend that reads its own clock.
///
/// It covers: ordering by position then id, and appending after the highest position;
/// `list_open` returning exactly the items that aren't done, whole and in `list`'s order;
/// idempotent enqueue by id; concurrent claims granting exactly one; a second claimant
/// refused while the lease holds (at exactly `lease_until` too); claim generations and
/// ULID tokens; fencing of `renew_claim`, `attach_run` and `end_claim` by token and
/// generation, and a second `end_claim` being stale; expiry through `reap_expired_claims`
/// and through a later `claim`, each an attempt; reaped claims ordered by item id; renewing
/// an expired claim that hasn't been ended; the attempt cap parking the item with the
/// attempts, their runs and why each ended; `update` fenced by revision, keeping the
/// store's claim fields, and stale after an attempt; `update` storing the phase's
/// `PhaseMemo`; `after` holds over store reads, with a phase and with a done target
/// accepted or refused; the other item's reason kept by an ended
/// hold, nested too; removing twice; times from the caller,
/// truncated to microseconds; JSON payloads; item
/// and lease validation; idempotent migration and, with `newer_schema`, refusing a newer
/// schema; `reposition` before and after an anchor (in the middle and at either end), to
/// the front and the end (on a one-item queue, and a no-op for items already there), as a
/// block in the order given, keeping the rest's order and positions non-negative, with every
/// error changing nothing, a moved item's old copy stale while an untouched one still
/// applies, and a moved item's claim, park and `after` kept; `enqueue_at` with each
/// placement, idempotent for stored ids, and validated; `BeforeUnstarted` for both, ahead of
/// the first item that hasn't started (also when it is in the block) or last with none,
/// following each phase state, the claims and the preparatory phases it names, also with a
/// claim racing it; remembered results replaced by
/// `remember`, read by subject and phase, whole (an advance with or without
/// its note) and with times truncated, removed for every phase of a subject by `forget`,
/// and outliving the removal of their item; `remembered_many` giving each distinct subject
/// what `remembered` gives it, with no entry for one without a result, for an empty list and
/// for 40,000 subjects; `remove_unchanged` removing every item or none,
/// naming each changed, missing or claimed one, also with a claim racing it; unique keys
/// through `enqueue` (concurrent ones too), `enqueue_at` and `update`, free again once the
/// item is done or removed; a base-conflict mark set and cleared through `update`, read
/// back whole by `get`, `list` and `list_open`, kept by a reposition and a claim, and gone
/// with its item.
#[macro_export]
macro_rules! queue_store_conformance {
    (@module $make_store:expr; $($extra:item)*) => {
        mod queue_conformance {
            #[allow(unused_imports)]
            use super::*;

            use ::chrono::DurationRound as _;
            use ::runkon_queue::{
                after_status, AfterEnd, AfterHold, AfterStatus, AfterTarget, AttemptEnd, Claim,
                ClaimEnd,
                ClaimRefusal, Claimant, Claimed, ItemId, ItemRevision, NewItem, ParkReason,
                PhaseMemo, PhaseState, Placement, PoolKey, QueueError, QueueStore,
                RememberedOutcome, RememberedResult, RemoveBlock, RemoveBlocked,
                RemoveOutcome, RetryOption, SchemaStore, StoredItem,
            };
            use $crate::FakeClock;

            type Time = ::chrono::DateTime<::chrono::Utc>;

            fn lease() -> ::chrono::Duration {
                ::chrono::Duration::seconds(60)
            }

            fn micros(n: i64) -> ::chrono::Duration {
                ::chrono::Duration::microseconds(n)
            }

            fn trunc(t: Time) -> Time {
                t.duration_trunc(micros(1)).expect("a time far from the limits")
            }

            fn new_item() -> NewItem<::serde_json::Value> {
                NewItem::new(::serde_json::json!({ "n": 1 }), vec!["run".into()])
            }

            fn id(n: u128) -> ItemId {
                ItemId::from_ulid(::ulid::Ulid::from_parts(1_000, n))
            }

            fn enqueue(
                p: &dyn QueueStore,
                item: NewItem<::serde_json::Value>,
                now: Time,
            ) -> StoredItem {
                p.enqueue(item, now).expect("enqueue")
            }

            fn get(p: &dyn QueueStore, id: &ItemId) -> StoredItem {
                p.get(id).expect("get").expect("the item is stored")
            }

            fn claim(p: &dyn QueueStore, id: &ItemId, who: &str, now: Time) -> Claimed {
                p.claim(id, &Claimant::agent(who), lease(), now)
                    .expect("claim")
            }

            fn granted(p: &dyn QueueStore, id: &ItemId, who: &str, now: Time) -> Claim {
                claim(p, id, who, now)
                    .into_granted()
                    .expect("the claim is granted")
            }

            fn update(p: &dyn QueueStore, item: &StoredItem, now: Time) -> StoredItem {
                p.update(item, now)
                    .expect("update")
                    .applied()
                    .expect("the revision is current")
            }

            fn failed(why: &str) -> ClaimEnd {
                ClaimEnd::Failed { why: why.into() }
            }

            /// `list` orders by position, then id; an item with no position goes after the
            /// highest one.
            #[test]
            fn list_orders_by_position_then_id() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let first = enqueue(p, new_item().with_id(id(9)), now);
                let second = enqueue(p, new_item().with_id(id(8)), now);
                assert_eq!((first.position, second.position), (0, 1));
                // Two at the same position, enqueued in reverse id order.
                enqueue(p, new_item().with_id(id(3)).at_position(5), now);
                enqueue(p, new_item().with_id(id(2)).at_position(5), now);
                enqueue(p, new_item().with_id(id(1)).at_position(-1), now);
                let appended = enqueue(p, new_item().with_id(id(7)), now);
                assert_eq!(appended.position, 6);

                let order: Vec<ItemId> =
                    p.list().expect("list").into_iter().map(|i| i.id).collect();
                assert_eq!(order, vec![id(1), id(9), id(8), id(2), id(3), id(7)]);
            }

            /// `list_open` returns exactly the items that aren't done (pending, in a phase
            /// or parked), ordered as `list` orders them.
            #[test]
            fn list_open_returns_the_undone_items_in_list_order() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                // Out of id order, with ids 2 to 5 sharing a position.
                for (n, position) in [(6, 9), (5, 4), (4, 4), (3, 4), (2, 4), (1, 7), (7, 1)] {
                    enqueue(p, new_item().with_id(id(n)).at_position(position), now);
                }
                let park = |n: u128| {
                    let mut item = get(p, &id(n));
                    item.park(ParkReason::Held { note: "wait".into() }, now)
                        .expect("park");
                    update(p, &item, now)
                };
                // 4 is in its phase, 2 and 6 are parked, 3 (parked first) and 7 are done.
                let mut in_phase = get(p, &id(4));
                in_phase.advance(now).expect("advance");
                update(p, &in_phase, now);
                park(2);
                park(6);
                for mut done in [park(3), get(p, &id(7))] {
                    done.close_as_done(now).expect("close");
                    update(p, &done, now);
                }

                let open = p.list_open().expect("list_open");
                assert_eq!(ids_of(&open), vec![id(2), id(4), id(5), id(1), id(6)]);
                let mut undone = p.list().expect("list");
                assert_eq!(undone.len(), 7, "`list` keeps the done items");
                undone.retain(|item| !item.is_done());
                assert_eq!(open, undone);
            }

            /// `list_open` returns an item whole: its claim, attempts, park and `after`.
            #[test]
            fn list_open_returns_items_whole() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let other = enqueue(p, new_item(), now);
                let item = enqueue(p, new_item().with_max_attempts(3), now);
                let first = granted(p, &item.id, "a", now);
                assert!(p
                    .end_claim(&first, failed("x"), now)
                    .expect("end_claim")
                    .is_applied());
                granted(p, &item.id, "a", now);
                let mut edited = get(p, &item.id);
                edited
                    .set_after(
                        other.id,
                        |id| p.get(id).map(|item| item.as_ref().map(AfterTarget::of)),
                        now,
                    )
                    .expect("set_after");
                edited
                    .park(ParkReason::Held { note: "wait".into() }, now)
                    .expect("park");
                update(p, &edited, now);

                let stored = get(p, &item.id);
                assert!(stored.claim.is_some() && stored.park.is_some());
                assert_eq!(stored.attempts.len(), 1);
                let open = p.list_open().expect("list_open");
                assert_eq!(open, vec![get(p, &other.id), stored]);
            }

            /// `list_open` is empty for an empty store and for one whose every item is done.
            #[test]
            fn list_open_is_empty_when_nothing_is_open() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                assert!(p.list_open().expect("list_open").is_empty());

                for _ in 0..2 {
                    let mut item = enqueue(p, new_item(), now);
                    item.close_as_done(now).expect("close");
                    update(p, &item, now);
                }
                assert!(p.list_open().expect("list_open").is_empty());
                assert_eq!(p.list().expect("list").len(), 2);
            }

            /// Enqueuing an id already stored returns the stored item unchanged.
            #[test]
            fn enqueue_is_idempotent_by_id() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let first = enqueue(p, new_item().with_id(id(1)), clock.now());
                assert_eq!(first.revision, 1);
                assert_eq!(first.phase, PhaseState::Pending);

                let again = NewItem::new(::serde_json::json!("other"), vec!["x".into()])
                    .with_id(id(1))
                    .at_position(40);
                assert_eq!(enqueue(p, again, clock.advance(5)), first);
                assert_eq!(p.list().expect("list"), vec![first]);
            }

            /// Concurrent claims on one item by distinct agents grant exactly one.
            #[test]
            fn concurrent_claims_grant_exactly_one() {
                const THREADS: usize = 16;
                let store = ::std::sync::Arc::new(($make_store)());
                let now = FakeClock::new().now();
                let item_id = enqueue(&*store, new_item(), now).id;
                let barrier = ::std::sync::Arc::new(::std::sync::Barrier::new(THREADS));
                let handles: Vec<_> = (0..THREADS)
                    .map(|i| {
                        let store = ::std::sync::Arc::clone(&store);
                        let barrier = ::std::sync::Arc::clone(&barrier);
                        ::std::thread::spawn(move || {
                            barrier.wait();
                            store
                                .claim(&item_id, &Claimant::agent(format!("agent-{i}")), lease(), now)
                                .expect("claim")
                        })
                    })
                    .collect();
                let outcomes: Vec<Claimed> = handles
                    .into_iter()
                    .map(|h| h.join().expect("claim thread"))
                    .collect();
                let winners: Vec<&Claim> =
                    outcomes.iter().filter_map(Claimed::granted).collect();
                assert_eq!(winners.len(), 1, "exactly one claim is granted");
                for refused in outcomes.iter().filter_map(Claimed::refusal) {
                    assert!(
                        matches!(refused, ClaimRefusal::Held { by, .. } if *by == winners[0].claimant),
                        "{refused:?}"
                    );
                }
                assert_eq!(get(&*store, &item_id).claim.as_ref(), Some(winners[0]));
            }

            /// A second claimant is refused while the lease holds, at exactly
            /// `lease_until` too; the same claimant gets its claim back.
            #[test]
            fn a_second_claimant_is_refused_while_the_lease_holds() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let item = enqueue(p, new_item().with_max_attempts(3), clock.now());
                let held = granted(p, &item.id, "a", clock.now());

                let refused = claim(p, &item.id, "b", held.lease_until);
                assert_eq!(
                    refused.refusal(),
                    Some(&ClaimRefusal::Held {
                        by: Claimant::agent("a"),
                        lease_until: held.lease_until,
                    })
                );
                assert!(refused.expired.is_none(), "the lease holds at exactly lease_until");
                assert_eq!(granted(p, &item.id, "a", clock.advance(10)), held);
                assert!(get(p, &item.id).attempts.is_empty());
            }

            /// Each grant gets a fresh ULID token and the next generation.
            #[test]
            fn claim_generations_increment_and_tokens_are_ulids() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let item = enqueue(p, new_item(), clock.now());
                let first = granted(p, &item.id, "a", clock.now());
                assert_eq!(first.generation, 1);
                assert_eq!(first.item, item.id);
                assert!(::ulid::Ulid::from_string(&first.token).is_ok(), "{}", first.token);
                assert!(p
                    .end_claim(&first, ClaimEnd::Succeeded, clock.advance(1))
                    .expect("end_claim")
                    .is_applied());
                let second = granted(p, &item.id, "b", clock.advance(1));
                assert_eq!(second.generation, 2);
                assert_ne!(second.token, first.token);
                assert!(::ulid::Ulid::from_string(&second.token).is_ok());
                assert_eq!(get(p, &item.id).claim_generation, 2);
            }

            /// `renew_claim`, `attach_run` and `end_claim` apply only to the current
            /// claim's token and generation; a second `end_claim` is stale.
            #[test]
            fn claim_calls_are_fenced_by_token_and_generation() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let item = enqueue(p, new_item(), clock.now());
                let current = granted(p, &item.id, "a", clock.now());

                let wrong_token = Claim {
                    token: ::ulid::Ulid::new().to_string(),
                    ..current.clone()
                };
                let wrong_generation = Claim {
                    generation: current.generation + 1,
                    ..current.clone()
                };
                for stale in [&wrong_token, &wrong_generation] {
                    let now = clock.advance(1);
                    assert!(p.renew_claim(stale, lease(), now).expect("renew").is_stale());
                    assert!(p.attach_run(stale, "run-x", now).expect("attach").is_stale());
                    assert!(p
                        .end_claim(stale, ClaimEnd::Succeeded, now)
                        .expect("end_claim")
                        .is_stale());
                }
                assert_eq!(get(p, &item.id).claim.as_ref(), Some(&current));

                let now = clock.advance(5);
                let renewed = p
                    .renew_claim(&current, lease(), now)
                    .expect("renew")
                    .applied()
                    .expect("current");
                assert_eq!(renewed.lease_until, now + lease());
                let attached = p
                    .attach_run(&current, "run-1", now)
                    .expect("attach")
                    .applied()
                    .expect("current");
                assert_eq!(attached.run_id.as_deref(), Some("run-1"));
                assert_eq!(attached.lease_until, renewed.lease_until);

                let ended = p
                    .end_claim(&current, ClaimEnd::Succeeded, now)
                    .expect("end_claim")
                    .applied()
                    .expect("current");
                assert_eq!(ended.claim, attached);
                assert!(ended.attempt.is_none() && ended.parked.is_none());
                assert!(p
                    .end_claim(&current, ClaimEnd::Succeeded, now)
                    .expect("end_claim")
                    .is_stale());
                assert!(p.renew_claim(&current, lease(), now).expect("renew").is_stale());
                assert!(p.attach_run(&current, "run-2", now).expect("attach").is_stale());
                let stored = get(p, &item.id);
                assert_eq!(stored.claim, None);
                assert!(stored.attempts.is_empty(), "success is not an attempt");
            }

            /// `reap_expired_claims` ends claims whose lease ran out before `now` as
            /// expired attempts; a second call at the same `now` returns nothing.
            #[test]
            fn an_expired_claim_is_reaped_as_an_attempt() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let item = enqueue(p, new_item().with_max_attempts(2), clock.now());
                let held = granted(p, &item.id, "a", clock.now());
                assert!(p.attach_run(&held, "run-1", clock.now()).expect("attach").is_applied());

                assert!(p
                    .reap_expired_claims(held.lease_until)
                    .expect("reap")
                    .is_empty());
                let after_lease = held.lease_until + micros(1);
                let reaped = p.reap_expired_claims(after_lease).expect("reap");
                assert_eq!(reaped.len(), 1);
                let attempt = reaped[0].attempt.clone().expect("an attempt");
                assert_eq!(attempt.end, AttemptEnd::Expired);
                assert_eq!(attempt.run_id.as_deref(), Some("run-1"));
                assert_eq!(attempt.claimant, Claimant::agent("a"));
                assert!(reaped[0].parked.is_none(), "one attempt of two");
                assert!(p.reap_expired_claims(after_lease).expect("reap").is_empty());
                assert!(p.renew_claim(&held, lease(), after_lease).expect("renew").is_stale());

                let stored = get(p, &item.id);
                assert_eq!(stored.claim, None);
                assert_eq!(stored.attempts, vec![attempt]);
            }

            /// `reap_expired_claims` returns the claims it ends ordered by item id, not
            /// by position or claim order.
            #[test]
            fn reaped_claims_are_ordered_by_item_id() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let mut lease_end = now;
                for n in [2, 3, 1] {
                    enqueue(p, new_item().with_id(id(n)), now);
                    lease_end = granted(p, &id(n), "a", now).lease_until;
                }

                let order: Vec<ItemId> = p
                    .reap_expired_claims(lease_end + micros(1))
                    .expect("reap")
                    .into_iter()
                    .map(|ended| ended.claim.item)
                    .collect();
                assert_eq!(order, vec![id(1), id(2), id(3)]);
            }

            /// A claim whose lease ran out but that hasn't been ended can still be
            /// renewed.
            #[test]
            fn an_expired_claim_that_has_not_been_ended_can_be_renewed() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let item = enqueue(p, new_item(), clock.now());
                let held = granted(p, &item.id, "a", clock.now());

                let after_lease = held.lease_until + micros(1);
                let renewed = p
                    .renew_claim(&held, lease(), after_lease)
                    .expect("renew")
                    .applied()
                    .expect("not ended");
                assert_eq!(renewed.lease_until, after_lease + lease());
                assert!(p.reap_expired_claims(after_lease).expect("reap").is_empty());
                let stored = get(p, &item.id);
                assert_eq!(stored.claim, Some(renewed));
                assert!(stored.attempts.is_empty());
            }

            /// A claim whose lease ran out is ended as an expired attempt by the next
            /// claimant's `claim`, which is then granted.
            #[test]
            fn an_expired_claim_counts_when_another_claims() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let item = enqueue(p, new_item().with_max_attempts(2), clock.now());
                let held = granted(p, &item.id, "a", clock.now());

                let claimed = claim(p, &item.id, "b", held.lease_until + micros(1));
                let expired = claimed.expired.clone().expect("the old claim expired");
                assert_eq!(expired.claim.token, held.token);
                assert_eq!(
                    expired.attempt.as_ref().map(|a| &a.end),
                    Some(&AttemptEnd::Expired)
                );
                let next = claimed.into_granted().expect("granted to b");
                assert_eq!(next.claimant, Claimant::agent("b"));
                assert_eq!(next.generation, held.generation + 1);
                assert_eq!(get(p, &item.id).attempts.len(), 1);
            }

            /// At `max_attempts` attempts the item is parked for a person, in the same
            /// write, with every attempt, its run and why it ended; claims are then refused.
            #[test]
            fn reaching_the_attempt_cap_parks_the_item_with_the_attempts_listed() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();

                // The default cap is one attempt.
                let item = enqueue(p, new_item(), clock.now());
                assert_eq!(item.max_attempts, 1);
                let held = granted(p, &item.id, "a", clock.now());
                assert!(p.attach_run(&held, "run-1", clock.now()).expect("attach").is_applied());
                let ended = p
                    .end_claim(&held, failed("tests failed"), clock.advance(30))
                    .expect("end_claim")
                    .applied()
                    .expect("current");
                let park = ended.parked.clone().expect("parked at the cap");
                let ParkReason::AttemptsExhausted { attempts } = &park.reason else {
                    panic!("parked for {:?}", park.reason);
                };
                assert_eq!(attempts.len(), 1);
                assert_eq!(attempts[0].run_id.as_deref(), Some("run-1"));
                assert_eq!(
                    attempts[0].end,
                    AttemptEnd::Failed {
                        why: "tests failed".into()
                    }
                );
                assert_eq!(get(p, &item.id).park, Some(park));
                assert_eq!(
                    claim(p, &item.id, "b", clock.advance(1)).refusal(),
                    Some(&ClaimRefusal::Parked)
                );

                // A cap of two takes an expired and a failed attempt, listed in order.
                let item = enqueue(p, new_item().with_max_attempts(2), clock.now());
                let first = granted(p, &item.id, "a", clock.now());
                assert!(p.attach_run(&first, "run-a", clock.now()).expect("attach").is_applied());
                let claimed = claim(p, &item.id, "b", first.lease_until + micros(1));
                assert!(claimed.expired.as_ref().is_some_and(|e| e.parked.is_none()));
                let second = claimed.into_granted().expect("a second claim is allowed");
                assert!(p.attach_run(&second, "run-b", clock.now()).expect("attach").is_applied());
                let ended = p
                    .end_claim(&second, failed("lint"), second.since + micros(5))
                    .expect("end_claim")
                    .applied()
                    .expect("current");
                let Some(ParkReason::AttemptsExhausted { attempts }) =
                    ended.parked.map(|park| park.reason)
                else {
                    panic!("parked at the cap");
                };
                let listed: Vec<_> = attempts
                    .iter()
                    .map(|a| (a.run_id.clone(), a.end.clone()))
                    .collect();
                assert_eq!(
                    listed,
                    vec![
                        (Some("run-a".to_string()), AttemptEnd::Expired),
                        (
                            Some("run-b".to_string()),
                            AttemptEnd::Failed { why: "lint".into() }
                        ),
                    ]
                );
            }

            /// `update` applies only at the stored revision, bumps it, and keeps the
            /// store's own claim fields; a stale copy changes nothing.
            #[test]
            fn update_is_fenced_by_revision_and_keeps_the_claim() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let item = enqueue(p, new_item(), clock.now());
                let held = granted(p, &item.id, "a", clock.now());

                let mut edited = get(p, &item.id);
                let old = edited.clone();
                edited.position = 12;
                edited.payload = ::serde_json::json!({ "n": 2 });
                edited.claim = None;
                edited.claim_generation = 40;
                let stored = update(p, &edited, clock.advance(1));
                assert_eq!(stored.revision, old.revision + 1);
                assert_eq!(stored.position, 12);
                assert_eq!(stored.payload, ::serde_json::json!({ "n": 2 }));
                assert_eq!(stored.claim, Some(held));
                assert_eq!(stored.claim_generation, 1);
                assert_eq!(get(p, &item.id), stored);

                let mut stale = old;
                stale.position = 99;
                assert!(p.update(&stale, clock.advance(1)).expect("update").is_stale());
                assert_eq!(get(p, &item.id), stored, "a stale update changes nothing");
            }

            /// `update` stores what an item keeps about its phase, the pool its run gives
            /// its place back in included.
            #[test]
            fn update_keeps_the_phase_memo() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let mut item = enqueue(p, new_item(), clock.now());
                item.advance(clock.now()).expect("advance");
                item.phase_started("run-1", clock.now()).expect("phase_started");
                let mut kept = PhaseMemo::default();
                kept.fingerprint = Some("f1".into());
                kept.gate_pool = Some(PoolKey::new("merge:r/main"));
                match &mut item.phase {
                    PhaseState::InPhase { memo, .. } => *memo = kept.clone(),
                    other => panic!("the item is in its phase, not {other:?}"),
                }
                let stored = update(p, &item, clock.advance(1));
                assert_eq!(stored.phase, item.phase);
                let read = get(p, &item.id);
                assert!(
                    matches!(&read.phase, PhaseState::InPhase { memo, .. } if *memo == kept),
                    "{:?}",
                    read.phase
                );
            }

            /// Recording an attempt bumps the revision, so a copy read before it is stale.
            #[test]
            fn an_attempt_makes_an_earlier_copy_stale() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let item = enqueue(p, new_item().with_max_attempts(3), clock.now());
                let held = granted(p, &item.id, "a", clock.now());
                let copy = get(p, &item.id);
                assert!(p
                    .end_claim(&held, failed("x"), clock.advance(1))
                    .expect("end_claim")
                    .is_applied());
                assert!(p.update(&copy, clock.advance(1)).expect("update").is_stale());
                assert_eq!(get(p, &item.id).attempts.len(), 1);
            }

            /// An `after` hold round-trips through `update`, and `after_status` over store
            /// reads holds, ends when the other fails, holds again while it is being
            /// fixed, releases when it is done and ends when it leaves.
            #[test]
            fn after_holds_over_store_reads() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let mut waiting = enqueue(p, new_item(), clock.now());
                let other = enqueue(p, new_item(), clock.now());

                let lookup = |id: &ItemId| {
                    p.get(id).map(|item| item.as_ref().map(AfterTarget::of))
                };
                waiting
                    .set_after(other.id, lookup, clock.now())
                    .expect("set_after");
                let waiting = update(p, &waiting, clock.advance(1));
                let after = get(p, &waiting.id).after.expect("the hold is stored");
                assert_eq!(after.item, other.id);
                assert_eq!(after.since, clock.now() - ::chrono::Duration::seconds(1));

                let status = |now: Time| {
                    after_status(&after, p.get(&other.id).expect("get").as_ref(), now)
                };
                assert_eq!(status(clock.now()), AfterStatus::Holding);

                let mut failing = get(p, &other.id);
                failing
                    .park(
                        ParkReason::Failed {
                            phase: None,
                            run_id: None,
                            error: "boom".into(),
                        },
                        clock.now(),
                    )
                    .expect("park");
                let mut failing = update(p, &failing, clock.advance(1));
                assert_eq!(status(clock.now()), AfterStatus::Ended(AfterEnd::OtherFailed));

                failing
                    .mark_being_fixed("on it", None, clock.now() + lease(), clock.now())
                    .expect("mark");
                let mut fixed = update(p, &failing, clock.advance(1));
                assert_eq!(status(clock.now()), AfterStatus::Holding);

                fixed.close_as_done(clock.now()).expect("close");
                update(p, &fixed, clock.advance(1));
                assert_eq!(status(clock.now()), AfterStatus::Released);

                assert!(p.remove(&other.id).expect("remove"));
                assert_eq!(status(clock.now()), AfterStatus::Ended(AfterEnd::OtherLeft));
            }

            /// An `after` hold on one phase round-trips through `update`, `get` and
            /// `list_open` with its phase, and a hold on a phase the item lacks is refused.
            #[test]
            fn phased_after_holds_over_store_reads() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let phases = vec!["check".into(), "merge".into()];
                let mut waiting = enqueue(
                    p,
                    NewItem::new(::serde_json::json!({ "n": 2 }), phases),
                    clock.now(),
                );
                let other = enqueue(p, new_item(), clock.now());

                let lookup = |id: &ItemId| {
                    p.get(id).map(|item| item.as_ref().map(AfterTarget::of))
                };
                assert!(matches!(
                    waiting.clone().set_after_hold(
                        AfterHold::on(other.id).at_phase("deploy"),
                        lookup,
                        clock.now()
                    ),
                    Err(QueueError::InvalidAfter(_))
                ));
                waiting
                    .set_after_hold(AfterHold::on(other.id).at_phase("merge"), lookup, clock.now())
                    .expect("set_after_hold");
                let waiting = update(p, &waiting, clock.advance(1));
                let after = get(p, &waiting.id).after.expect("the hold is stored");
                assert_eq!(after.item, other.id);
                assert_eq!(after.phase.as_ref().map(|p| p.as_str()), Some("merge"));
                let open = p.list_open().expect("list_open");
                let listed = open.iter().find(|i| i.id == waiting.id).expect("listed");
                assert_eq!(listed.after.as_ref(), Some(&after));
                assert!(!listed.after_applies(), "its first phase runs");
            }

            /// A target that is already done is refused without `accept_done`; with it the
            /// hold is stored, and `after_status` over store reads says it is released.
            #[test]
            fn an_after_hold_accepts_a_done_target_only_when_asked() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let mut waiting = enqueue(p, new_item(), clock.now());
                let mut other = enqueue(p, new_item(), clock.now());
                other.close_as_done(clock.now()).expect("close");
                let other = update(p, &other, clock.advance(1));

                let lookup = |id: &ItemId| {
                    p.get(id).map(|item| item.as_ref().map(AfterTarget::of))
                };
                assert!(matches!(
                    waiting.set_after(other.id, lookup, clock.now()),
                    Err(QueueError::InvalidAfter(_))
                ));
                assert_eq!(waiting.after, None);
                waiting
                    .set_after_hold(AfterHold::on(other.id).accepting_done(), lookup, clock.now())
                    .expect("set_after_hold");
                let waiting = update(p, &waiting, clock.advance(1));
                let after = get(p, &waiting.id).after.expect("the hold is stored");
                let status = after_status(&after, p.get(&other.id).expect("get").as_ref(), clock.now());
                assert_eq!(status, AfterStatus::Released);
            }

            /// An ended hold's park keeps the other item's reason, also when that item was
            /// itself parked by an ended hold.
            #[test]
            fn an_ended_hold_keeps_the_other_reason() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let mut other = enqueue(p, new_item(), clock.now());
                let mut reason = ParkReason::Failed {
                    phase: Some("run".into()),
                    run_id: Some("run-1".into()),
                    error: "boom".into(),
                };
                for end in [AfterEnd::OtherFailed, AfterEnd::OtherNeedsPerson] {
                    let mut waiting = enqueue(p, new_item(), clock.now());
                    let lookup = |id: &ItemId| {
                        p.get(id).map(|item| item.as_ref().map(AfterTarget::of))
                    };
                    waiting
                        .set_after(other.id, lookup, clock.now())
                        .expect("set_after");
                    let mut waiting = update(p, &waiting, clock.advance(1));
                    waiting
                        .end_after(end, Some(reason.clone()), clock.now())
                        .expect("end_after");
                    update(p, &waiting, clock.advance(1));

                    let stored = get(p, &waiting.id);
                    assert_eq!(stored.after, None);
                    assert_eq!(stored.park, waiting.park);
                    let expected = ParkReason::AfterEnded {
                        item: other.id,
                        end,
                        reason: Some(Box::new(reason)),
                    };
                    reason = stored.park.as_ref().expect("parked").reason.clone();
                    assert_eq!(reason, expected);
                    other = stored;
                }
            }

            /// A chain of ended holds longer than the limit still reads back, keeping
            /// [`ParkReason::MAX_AFTER_REASONS`] nested reasons.
            #[test]
            fn a_long_chain_of_ended_holds_still_reads() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let mut other = enqueue(p, new_item(), clock.now());
                let mut reason = ParkReason::Failed {
                    phase: None,
                    run_id: None,
                    error: "boom".into(),
                };
                // More links than `serde_json` can read nested in one another.
                for _ in 0..150 {
                    let mut waiting = enqueue(p, new_item(), clock.now());
                    let lookup = |id: &ItemId| {
                        p.get(id).map(|item| item.as_ref().map(AfterTarget::of))
                    };
                    waiting
                        .set_after(other.id, lookup, clock.now())
                        .expect("set_after");
                    let mut waiting = update(p, &waiting, clock.advance(1));
                    waiting
                        .end_after(AfterEnd::OtherFailed, Some(reason), clock.now())
                        .expect("end_after");
                    update(p, &waiting, clock.advance(1));
                    other = get(p, &waiting.id);
                    reason = other.park.as_ref().expect("parked").reason.clone();
                }

                let mut nested = 0;
                let mut link = &reason;
                while let ParkReason::AfterEnded {
                    reason: Some(inner),
                    ..
                } = link
                {
                    nested += 1;
                    link = inner;
                }
                assert_eq!(nested, ParkReason::MAX_AFTER_REASONS);
                assert_eq!(p.list().expect("list").len(), 151);
            }

            /// `remove` returns whether the item was stored; a second call returns false.
            #[test]
            fn removing_twice_is_a_no_op() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let item = enqueue(p, new_item(), now);
                granted(p, &item.id, "a", now);
                assert!(p.remove(&item.id).expect("remove"));
                assert!(!p.remove(&item.id).expect("remove"));
                assert_eq!(p.get(&item.id).expect("get"), None);
                assert!(p.list().expect("list").is_empty());
                assert!(matches!(
                    p.claim(&item.id, &Claimant::agent("a"), lease(), now),
                    Err(QueueError::NotFound(_))
                ));
                assert!(matches!(p.update(&item, now), Err(QueueError::NotFound(_))));
            }

            /// Every stored time comes from the caller's `now`, truncated to whole
            /// microseconds.
            #[test]
            fn times_come_from_the_caller() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                clock.set(clock.now() + ::chrono::Duration::nanoseconds(123_456_789));
                let now = clock.now();
                let item = enqueue(p, new_item().with_max_attempts(2), now);
                assert_eq!(item.created_at, trunc(now));
                assert_eq!(item.updated_at, trunc(now));

                let later = now + ::chrono::Duration::nanoseconds(7_777);
                let held = granted(p, &item.id, "a", later);
                assert_eq!(held.since, trunc(later));
                assert_eq!(held.lease_until, trunc(later) + lease());

                let renewed_at = later + ::chrono::Duration::seconds(3);
                let renewed = p
                    .renew_claim(&held, lease(), renewed_at)
                    .expect("renew")
                    .applied()
                    .expect("current");
                assert_eq!(renewed.lease_until, trunc(renewed_at) + lease());

                let ended_at = renewed_at + ::chrono::Duration::nanoseconds(999);
                let ended = p
                    .end_claim(&held, failed("x"), ended_at)
                    .expect("end_claim")
                    .applied()
                    .expect("current");
                let attempt = ended.attempt.expect("an attempt");
                assert_eq!(attempt.started, trunc(later));
                assert_eq!(attempt.ended, trunc(ended_at));

                let updated_at = ended_at + ::chrono::Duration::seconds(1);
                let stored = update(p, &get(p, &item.id), updated_at);
                assert_eq!(stored.updated_at, trunc(updated_at));
                assert_eq!(stored.created_at, trunc(now));
            }

            /// JSON payloads come back as they went in.
            #[test]
            fn payloads_round_trip() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let payloads = [
                    ::serde_json::json!(null),
                    ::serde_json::json!(42),
                    ::serde_json::json!("ünïcødé ✓"),
                    ::serde_json::json!({
                        "ticket": { "key": "ABC-1", "labels": ["a", "b"] },
                        "ratio": 0.25,
                        "big": 9_007_199_254_740_993_u64,
                        "nested": [[1, 2], { "x": false }],
                    }),
                ];
                for payload in payloads {
                    let item = enqueue(p, NewItem::new(payload.clone(), vec!["run".into()]), now);
                    assert_eq!(item.payload, payload);
                    assert_eq!(get(p, &item.id).payload, payload);
                }
            }

            /// Malformed items and leases are refused and change nothing.
            #[test]
            fn items_and_leases_are_validated() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                assert!(matches!(
                    p.enqueue(NewItem::new(::serde_json::json!(1), vec![]), now),
                    Err(QueueError::InvalidItem(_))
                ));
                assert!(matches!(
                    p.enqueue(new_item().with_max_attempts(0), now),
                    Err(QueueError::InvalidItem(_))
                ));
                assert!(p.list().expect("list").is_empty());

                let item = enqueue(p, new_item(), now);
                let mut emptied = item.clone();
                emptied.phases.clear();
                assert!(matches!(p.update(&emptied, now), Err(QueueError::InvalidItem(_))));

                assert!(matches!(
                    p.claim(&item.id, &Claimant::agent("a"), ::chrono::Duration::zero(), now),
                    Err(QueueError::InvalidLease(_))
                ));
                let held = granted(p, &item.id, "a", now);
                assert!(matches!(
                    p.renew_claim(&held, ::chrono::Duration::seconds(-1), now),
                    Err(QueueError::InvalidLease(_))
                ));
                assert_eq!(get(p, &item.id).claim, Some(held));
            }

            /// The ids of `items`, in order.
            fn ids_of(items: &[StoredItem]) -> Vec<ItemId> {
                items.iter().map(|i| i.id).collect()
            }

            /// The ids `list` returns, in order.
            fn order(p: &dyn QueueStore) -> Vec<ItemId> {
                ids_of(&p.list().expect("list"))
            }

            /// Items `id(1)` to `id(n)` at positions `step`, `2 * step`, ….
            fn queue_of(p: &dyn QueueStore, n: u128, step: i64, now: Time) -> Vec<ItemId> {
                (1..=n)
                    .map(|i| {
                        let position = step * i64::try_from(i).expect("a small n");
                        enqueue(p, new_item().with_id(id(i)).at_position(position), now).id
                    })
                    .collect()
            }

            fn reposition(
                p: &dyn QueueStore,
                items: &[ItemId],
                place: Placement,
                now: Time,
            ) -> Vec<ItemId> {
                let moved = p.reposition(items, place, now).expect("reposition");
                assert!(moved.iter().all(|i| i.position >= 0), "{moved:?}");
                let ids = ids_of(&moved);
                assert_eq!(ids, order(p), "reposition returns the list's order");
                ids
            }

            /// `Before` and `After` put the item directly next to the anchor, whether the
            /// anchor is in the middle, first or last; every other item keeps its order.
            #[test]
            fn reposition_before_and_after_an_anchor() {
                for step in [1, 10] {
                    let store = ($make_store)();
                    let p: &dyn QueueStore = &store;
                    let now = FakeClock::new().now();
                    queue_of(p, 5, step, now);
                    let ids = |ns: &[u128]| ns.iter().map(|n| id(*n)).collect::<Vec<_>>();

                    let got = reposition(p, &[id(5)], Placement::Before(id(2)), now);
                    assert_eq!(got, ids(&[1, 5, 2, 3, 4]));
                    let got = reposition(p, &[id(1)], Placement::After(id(4)), now);
                    assert_eq!(got, ids(&[5, 2, 3, 4, 1]));
                    // The anchor first, then last.
                    let got = reposition(p, &[id(3)], Placement::Before(id(5)), now);
                    assert_eq!(got, ids(&[3, 5, 2, 4, 1]));
                    let got = reposition(p, &[id(5)], Placement::After(id(1)), now);
                    assert_eq!(got, ids(&[3, 2, 4, 1, 5]));
                    let got = reposition(p, &[id(2)], Placement::After(id(3)), now);
                    assert_eq!(got, ids(&[3, 2, 4, 1, 5]), "already there");
                }
            }

            /// A block of several items ends up together in the order given, not in id order
            /// or their old order.
            #[test]
            fn reposition_moves_a_block_in_the_order_given() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                queue_of(p, 6, 1, now);
                let ids = |ns: &[u128]| ns.iter().map(|n| id(*n)).collect::<Vec<_>>();

                let got = reposition(p, &ids(&[5, 2, 4]), Placement::After(id(1)), now);
                assert_eq!(got, ids(&[1, 5, 2, 4, 3, 6]));
                let got = reposition(p, &ids(&[6, 1]), Placement::Before(id(3)), now);
                assert_eq!(got, ids(&[5, 2, 4, 6, 1, 3]));
                let got = reposition(p, &ids(&[3, 2]), Placement::First, now);
                assert_eq!(got, ids(&[3, 2, 5, 4, 6, 1]));
                let got = reposition(p, &ids(&[5, 3]), Placement::Last, now);
                assert_eq!(got, ids(&[2, 4, 6, 1, 5, 3]));
            }

            /// `First` and `Last` need no anchor. On items already at that end, in that
            /// order, they change nothing: no revision moves.
            #[test]
            fn first_and_last_place_a_block_at_either_end() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let ids = |ns: &[u128]| ns.iter().map(|n| id(*n)).collect::<Vec<_>>();

                // A one-item queue.
                let only = enqueue(p, new_item().with_id(id(1)), clock.now());
                for place in [Placement::First, Placement::Last] {
                    assert_eq!(reposition(p, &[id(1)], place, clock.advance(1)), ids(&[1]));
                    assert_eq!(get(p, &id(1)), only, "a no-op");
                }

                // The block is the whole queue: only its order changes.
                enqueue(p, new_item().with_id(id(2)), clock.now());
                let got = reposition(p, &ids(&[2, 1]), Placement::First, clock.advance(1));
                assert_eq!(got, ids(&[2, 1]));
                let got = reposition(p, &ids(&[1, 2]), Placement::Last, clock.advance(1));
                assert_eq!(got, ids(&[1, 2]));

                enqueue(p, new_item().with_id(id(3)), clock.now());
                enqueue(p, new_item().with_id(id(4)), clock.now());
                let before = p.list().expect("list");
                assert_eq!(
                    reposition(p, &ids(&[1, 2]), Placement::First, clock.advance(1)),
                    ids(&[1, 2, 3, 4])
                );
                assert_eq!(
                    reposition(p, &ids(&[3, 4]), Placement::Last, clock.advance(1)),
                    ids(&[1, 2, 3, 4])
                );
                assert_eq!(p.list().expect("list"), before, "already at the ends: no-op");

                let got = reposition(p, &ids(&[2, 1]), Placement::First, clock.advance(1));
                assert_eq!(got, ids(&[2, 1, 3, 4]));
                let got = reposition(p, &[id(4)], Placement::First, clock.advance(1));
                assert_eq!(got, ids(&[4, 2, 1, 3]));
                let got = reposition(p, &[id(4)], Placement::Last, clock.advance(1));
                assert_eq!(got, ids(&[2, 1, 3, 4]));
            }

            /// With no room between the neighbours (tied, adjacent or negative positions),
            /// the store renumbers: positions stay non-negative and the rest keep their
            /// order.
            #[test]
            fn a_reposition_without_room_keeps_order_and_positions_non_negative() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let ids = |ns: &[u128]| ns.iter().map(|n| id(*n)).collect::<Vec<_>>();
                // All at position 0: list order is id order.
                queue_of(p, 5, 0, now);
                let got = reposition(p, &[id(4)], Placement::Before(id(2)), now);
                assert_eq!(got, ids(&[1, 4, 2, 3, 5]));
                let got = reposition(p, &[id(1)], Placement::After(id(3)), now);
                assert_eq!(got, ids(&[4, 2, 3, 1, 5]));

                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                enqueue(p, new_item().with_id(id(1)).at_position(-5), now);
                enqueue(p, new_item().with_id(id(2)).at_position(-4), now);
                enqueue(p, new_item().with_id(id(3)).at_position(7), now);
                let got = reposition(p, &[id(3)], Placement::First, now);
                assert_eq!(got, ids(&[3, 1, 2]));
            }

            /// Every refused reposition changes nothing: an empty block, an id twice, the
            /// anchor among the items, an unknown item or anchor.
            #[test]
            fn reposition_errors_change_nothing() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                queue_of(p, 3, 1, now);
                let before = p.list().expect("list");
                let later = now + ::chrono::Duration::seconds(1);

                let invalid = [
                    (vec![], Placement::First),
                    (vec![id(1), id(1)], Placement::Last),
                    (vec![id(1), id(2)], Placement::Before(id(2))),
                    (vec![id(3)], Placement::After(id(3))),
                    (vec![], before_unstarted(&[])),
                    (vec![id(3), id(3)], before_unstarted(&[])),
                ];
                for (items, place) in invalid {
                    assert!(
                        matches!(
                            p.reposition(&items, place.clone(), later),
                            Err(QueueError::InvalidPlacement(_))
                        ),
                        "{items:?} {place:?}"
                    );
                    assert_eq!(p.list().expect("list"), before);
                }
                let not_found = [
                    (vec![id(99)], Placement::First),
                    (vec![id(1), id(99)], Placement::Before(id(3))),
                    (vec![id(1)], Placement::After(id(99))),
                    (vec![id(3), id(99)], before_unstarted(&[])),
                ];
                for (items, place) in not_found {
                    assert!(
                        matches!(
                            p.reposition(&items, place.clone(), later),
                            Err(QueueError::NotFound(missing)) if missing == id(99)
                        ),
                        "{items:?} {place:?}"
                    );
                    assert_eq!(p.list().expect("list"), before);
                }
            }

            /// A moved item gets a new revision and `updated_at`, so an earlier copy of it
            /// is stale; an item that didn't move keeps its revision, so its copy still
            /// applies. The moved item's claim, park and `after` are kept.
            #[test]
            fn a_reposition_fences_only_the_moved_items() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                queue_of(p, 3, 10, clock.now());
                let untouched = get(p, &id(2));

                let held = granted(p, &id(3), "a", clock.now());
                let mut moving = get(p, &id(3));
                let lookup = |other: &ItemId| {
                    p.get(other).map(|item| item.as_ref().map(AfterTarget::of))
                };
                moving.set_after(id(1), lookup, clock.now()).expect("set_after");
                moving
                    .park(ParkReason::Held { note: "wait".into() }, clock.now())
                    .expect("park");
                let moving = update(p, &moving, clock.now());

                let now = clock.advance(5);
                reposition(p, &[id(3)], Placement::First, now);
                let moved = get(p, &id(3));
                assert_ne!(moved.position, moving.position);
                assert_eq!(moved.revision, moving.revision + 1);
                assert_eq!(moved.updated_at, trunc(now));
                assert_eq!(moved.claim, Some(held));
                assert_eq!(moved.claim_generation, moving.claim_generation);
                assert_eq!(moved.phase, moving.phase);
                assert_eq!(moved.park, moving.park);
                assert_eq!(moved.after, moving.after);
                assert_eq!(moved.attempts, moving.attempts);
                assert_eq!(moved.created_at, moving.created_at);
                assert_eq!(get(p, &id(2)), untouched, "an item with room around it stays");

                assert!(p.update(&moving, now).expect("update").is_stale());
                assert!(p.update(&untouched, now).expect("update").is_applied());
            }

            /// `enqueue_at` puts a batch of new items as one block at each placement, in the
            /// order given, ignoring each item's own position; `Last` gives what `enqueue`
            /// with no position gives.
            #[test]
            fn enqueue_at_places_a_batch() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let now = clock.now();
                let ids = |ns: &[u128]| ns.iter().map(|n| id(*n)).collect::<Vec<_>>();
                let batch = |ns: &[u128]| {
                    ns.iter()
                        .map(|n| new_item().with_id(id(*n)).at_position(1_000))
                        .collect::<Vec<_>>()
                };
                let enqueue_at = |ns: &[u128], place: Placement| {
                    let stored = p.enqueue_at(batch(ns), place, now).expect("enqueue_at");
                    assert_eq!(ids_of(&stored), ids(ns), "returned in the order given");
                    assert!(stored.iter().all(|i| i.position >= 0), "{stored:?}");
                    stored
                };

                // An empty queue, then each placement.
                let first = enqueue_at(&[2, 1], Placement::First);
                for item in &first {
                    assert_eq!(item.revision, 1);
                    assert_eq!(item.phase, PhaseState::Pending);
                    assert_eq!((item.created_at, item.updated_at), (trunc(now), trunc(now)));
                    assert_eq!(get(p, &item.id), *item);
                }
                assert_eq!(order(p), ids(&[2, 1]));
                let highest = p.list().expect("list").iter().map(|i| i.position).max();
                let last = enqueue_at(&[3], Placement::Last);
                assert_eq!(Some(last[0].position), highest.map(|h| h + 1));
                assert_eq!(order(p), ids(&[2, 1, 3]));
                enqueue_at(&[5, 4], Placement::Before(id(1)));
                assert_eq!(order(p), ids(&[2, 5, 4, 1, 3]));
                enqueue_at(&[6], Placement::After(id(3)));
                assert_eq!(order(p), ids(&[2, 5, 4, 1, 3, 6]));
                enqueue_at(&[7], Placement::First);
                assert_eq!(order(p), ids(&[7, 2, 5, 4, 1, 3, 6]));

                // `Last` agrees with `enqueue` with no position.
                let store = ($make_store)();
                let q: &dyn QueueStore = &store;
                enqueue(q, new_item().with_id(id(1)).at_position(4), now);
                let by_enqueue = enqueue(q, new_item().with_id(id(2)), now).position;
                let by_enqueue_at = q
                    .enqueue_at(vec![new_item().with_id(id(3))], Placement::Last, now)
                    .expect("enqueue_at")[0]
                    .position;
                assert_eq!((by_enqueue, by_enqueue_at), (5, 6));
            }

            /// `enqueue_at` returns an already-stored id unchanged and doesn't move it, an
            /// empty batch writes nothing, and every refused batch changes nothing.
            #[test]
            fn enqueue_at_is_idempotent_and_validated() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let now = clock.now();
                queue_of(p, 2, 10, now);
                let stored = get(p, &id(2));

                let later = clock.advance(1);
                let got = p
                    .enqueue_at(
                        vec![new_item().with_id(id(2)), new_item().with_id(id(3))],
                        Placement::Before(id(1)),
                        later,
                    )
                    .expect("enqueue_at");
                assert_eq!(got[0], stored, "the stored item, unchanged");
                assert_eq!(got[1].id, id(3));
                assert_eq!(order(p), vec![id(3), id(1), id(2)]);
                assert_eq!(get(p, &id(2)), stored);

                let before = p.list().expect("list");
                assert!(p.enqueue_at(vec![], Placement::First, later).expect("empty").is_empty());
                assert_eq!(p.list().expect("list"), before);

                let refused = [
                    (
                        vec![new_item().with_id(id(5)), new_item().with_id(id(5))],
                        Placement::Last,
                    ),
                    (vec![new_item().with_id(id(6))], Placement::After(id(6))),
                    (
                        vec![new_item().with_id(id(7)), new_item().with_id(id(1))],
                        Placement::Before(id(1)),
                    ),
                    (
                        vec![new_item().with_id(id(5)), new_item().with_id(id(5))],
                        before_unstarted(&[]),
                    ),
                ];
                for (items, place) in refused {
                    assert!(
                        matches!(
                            p.enqueue_at(items, place.clone(), later),
                            Err(QueueError::InvalidPlacement(_))
                        ),
                        "{place:?}"
                    );
                    assert_eq!(p.list().expect("list"), before);
                }
                assert!(matches!(
                    p.enqueue_at(vec![new_item().with_id(id(8))], Placement::After(id(99)), later),
                    Err(QueueError::NotFound(missing)) if missing == id(99)
                ));
                assert!(matches!(
                    p.enqueue_at(
                        vec![
                            new_item().with_id(id(9)),
                            NewItem::new(::serde_json::json!(1), vec![]).with_id(id(10)),
                        ],
                        Placement::First,
                        later,
                    ),
                    Err(QueueError::InvalidItem(_))
                ));
                assert_eq!(p.list().expect("list"), before);
            }

            fn before_unstarted(preparatory: &[&str]) -> Placement {
                Placement::BeforeUnstarted {
                    preparatory: preparatory.iter().map(|name| (*name).into()).collect(),
                }
            }

            /// Change the stored item `id(n)` with `change`, and write it back.
            fn edit(p: &dyn QueueStore, n: u128, now: Time, change: impl FnOnce(&mut StoredItem)) {
                let mut item = get(p, &id(n));
                change(&mut item);
                update(p, &item, now);
            }

            /// Takes an item to a state.
            type Change = fn(&mut StoredItem, Time);

            /// Move `item` to its next phase and start a run there.
            fn run_next(item: &mut StoredItem, now: Time) {
                item.advance(now).expect("advance");
                item.phase_started("run-1", now).expect("phase_started");
            }

            fn held() -> ParkReason {
                ParkReason::Held { note: "wait".into() }
            }

            /// `BeforeUnstarted` puts the block, in the order given, directly ahead of the
            /// first item that hasn't started, for `reposition` and `enqueue_at`, with room
            /// between the positions and without.
            #[test]
            fn before_unstarted_places_a_block_ahead_of_the_first_unstarted_item() {
                for step in [10, 1] {
                    let ids = |ns: &[u128]| ns.iter().map(|n| id(*n)).collect::<Vec<_>>();
                    let now = FakeClock::new().now();
                    // 1 and 3 have started.
                    let fill = |p: &dyn QueueStore| {
                        queue_of(p, 5, step, now);
                        for n in [1, 3] {
                            edit(p, n, now, |item| run_next(item, now));
                        }
                    };

                    let store = ($make_store)();
                    let p: &dyn QueueStore = &store;
                    fill(p);
                    let others = [1, 2, 3].map(|n| get(p, &id(n)));
                    let got = reposition(p, &ids(&[5, 4]), before_unstarted(&[]), now);
                    assert_eq!(got, ids(&[1, 5, 4, 2, 3]));
                    if step == 10 {
                        assert_eq!([1, 2, 3].map(|n| get(p, &id(n))), others, "there is room");
                    }

                    let store = ($make_store)();
                    let p: &dyn QueueStore = &store;
                    fill(p);
                    let batch = vec![new_item().with_id(id(7)), new_item().with_id(id(6))];
                    let stored = p
                        .enqueue_at(batch, before_unstarted(&[]), now)
                        .expect("enqueue_at");
                    assert_eq!(ids_of(&stored), ids(&[7, 6]));
                    assert_eq!(order(p), ids(&[1, 7, 6, 2, 3, 4, 5]));
                }
            }

            /// When the first unstarted item is in the block, the block goes where it stood:
            /// moving it alone is a no-op, also with a started item behind it.
            #[test]
            fn before_unstarted_with_the_first_unstarted_item_in_the_block() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                queue_of(p, 3, 1, now);
                edit(p, 2, now, |item| run_next(item, now));

                let before = p.list().expect("list");
                reposition(p, &[id(1)], before_unstarted(&[]), now);
                assert_eq!(p.list().expect("list"), before, "a no-op");
                let got = reposition(p, &[id(3), id(1)], before_unstarted(&[]), now);
                assert_eq!(got, vec![id(3), id(1), id(2)]);
                // A started item given in the block moves with it.
                let got = reposition(p, &[id(2)], before_unstarted(&[]), now);
                assert_eq!(got, vec![id(2), id(3), id(1)]);
            }

            /// Started items scattered among unstarted ones keep their order.
            #[test]
            fn before_unstarted_keeps_the_order_of_scattered_started_items() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let ids = |ns: &[u128]| ns.iter().map(|n| id(*n)).collect::<Vec<_>>();
                queue_of(p, 8, 1, now);
                for n in [1, 3, 4, 6, 8] {
                    edit(p, n, now, |item| run_next(item, now));
                }
                let got = reposition(p, &ids(&[7, 5]), before_unstarted(&[]), now);
                assert_eq!(got, ids(&[1, 7, 5, 2, 3, 4, 6, 8]));
                p.enqueue_at(vec![new_item().with_id(id(9))], before_unstarted(&[]), now)
                    .expect("enqueue_at");
                assert_eq!(order(p), ids(&[1, 9, 7, 5, 2, 3, 4, 6, 8]));
            }

            /// With no unstarted item (all running, done or closed by a person, or no item
            /// at all), `BeforeUnstarted` does what `Last` does.
            #[test]
            fn before_unstarted_with_no_unstarted_item_is_last() {
                let now = FakeClock::new().now();
                let placed = |place: Placement| {
                    let store = ($make_store)();
                    let p: &dyn QueueStore = &store;
                    queue_of(p, 3, 1, now);
                    edit(p, 1, now, |item| run_next(item, now));
                    edit(p, 2, now, |item| {
                        run_next(item, now);
                        item.phase_done(now).expect("phase_done");
                        item.advance(now).expect("advance");
                        assert!(item.is_done());
                    });
                    edit(p, 3, now, |item| {
                        item.close_as_done(now).expect("close");
                    });
                    let got = reposition(p, &[id(1)], place.clone(), now);
                    assert_eq!(got, vec![id(2), id(3), id(1)]);
                    p.enqueue_at(vec![new_item().with_id(id(4))], place.clone(), now)
                        .expect("enqueue_at");
                    assert_eq!(order(p), vec![id(2), id(3), id(1), id(4)]);

                    let empty = ($make_store)();
                    let first = empty
                        .enqueue_at(vec![new_item().with_id(id(5))], place, now)
                        .expect("enqueue_at");
                    (p.list().expect("list"), first)
                };
                assert_eq!(placed(before_unstarted(&[])), placed(Placement::Last));
            }

            /// Two items planned through `check`, `run` and `finish`: `id(1)`, changed with
            /// `change`, then `id(2)`, pending.
            fn with_first_item(p: &dyn QueueStore, now: Time, change: impl FnOnce(&mut StoredItem)) {
                for n in [1, 2] {
                    let plan = vec!["check".into(), "run".into(), "finish".into()];
                    let item = NewItem::new(::serde_json::json!({ "n": n }), plan);
                    enqueue(p, item.with_id(id(n)), now);
                }
                edit(p, 1, now, change);
            }

            /// Whether `BeforeUnstarted` takes `id(1)` of [`with_first_item`] as started, for
            /// `reposition` and `enqueue_at` alike. Leaves the order as it was.
            fn first_item_started(p: &dyn QueueStore, preparatory: &[&str], now: Time) -> bool {
                let place = before_unstarted(preparatory);
                let moved = reposition(p, &[id(2)], place.clone(), now);
                reposition(p, &[id(2)], Placement::Last, now);
                p.enqueue_at(vec![new_item().with_id(id(3))], place, now)
                    .expect("enqueue_at");
                let enqueued = order(p);
                assert!(p.remove(&id(3)).expect("remove"));

                let started = moved == vec![id(1), id(2)];
                if started {
                    assert_eq!(enqueued, vec![id(1), id(3), id(2)]);
                } else {
                    assert_eq!(moved, vec![id(2), id(1)]);
                    assert_eq!(enqueued, vec![id(3), id(1), id(2)]);
                }
                started
            }

            /// An item that has only been in phases named as preparatory hasn't started, at
            /// any step and claimed or not. With none named, any run or claim is a start.
            #[test]
            fn before_unstarted_does_not_count_preparatory_phases() {
                let now = FakeClock::new().now();
                let states: [(&str, Change); 3] = [
                    ("running", run_next),
                    ("gated", |item, now| {
                        run_next(item, now);
                        item.phase_gated(None, now).expect("phase_gated");
                    }),
                    ("done", |item, now| {
                        run_next(item, now);
                        item.phase_done(now).expect("phase_done");
                    }),
                ];
                for (state, change) in states {
                    let store = ($make_store)();
                    let p: &dyn QueueStore = &store;
                    with_first_item(p, now, |item| change(item, now));
                    assert!(!first_item_started(p, &["check"], now), "{state} in check");
                    assert!(first_item_started(p, &[], now), "{state}, with no mark");
                }

                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                with_first_item(p, now, |_| {});
                assert!(!first_item_started(p, &[], now), "pending");
                granted(p, &id(1), "a", now);
                assert!(!first_item_started(p, &["check"], now), "claimed for check");
                assert!(first_item_started(p, &[], now), "claimed, with no mark");
            }

            /// In the first phase that counts, an item has started unless it waits there
            /// with no run and nothing to resume; in a later phase it has always started. A
            /// parked item follows its phase state.
            #[test]
            fn before_unstarted_follows_the_stored_phase_state() {
                /// Through `check`, to waiting in `run`.
                fn to_run(item: &mut StoredItem, now: Time) {
                    run_next(item, now);
                    item.phase_done(now).expect("phase_done");
                    item.advance(now).expect("advance");
                }
                /// Running in `run`.
                fn running(item: &mut StoredItem, now: Time) {
                    to_run(item, now);
                    item.phase_started("run-2", now).expect("phase_started");
                }
                /// Parked while running in `run`, then retried with `option`.
                fn retried(item: &mut StoredItem, option: RetryOption, now: Time) {
                    running(item, now);
                    item.park(held(), now).expect("park");
                    item.retry(option, now).expect("retry");
                }

                let now = FakeClock::new().now();
                let states: [(&str, bool, Change); 9] = [
                    ("waiting", false, to_run),
                    ("running", true, running),
                    ("gated", true, |item, now| {
                        running(item, now);
                        item.phase_gated(None, now).expect("phase_gated");
                    }),
                    ("in a later phase", true, |item, now| {
                        running(item, now);
                        item.phase_done(now).expect("phase_done");
                        item.advance(now).expect("advance");
                    }),
                    ("set to resume", true, |item, now| {
                        let run_id = "run-2".to_string();
                        retried(item, RetryOption::ResumeFrom { run_id, step: None }, now);
                    }),
                    ("set to run again", false, |item, now| {
                        retried(item, RetryOption::RunPhaseAgain, now);
                    }),
                    ("started over", false, |item, now| {
                        retried(item, RetryOption::StartOver, now);
                    }),
                    ("parked waiting", false, |item, now| {
                        to_run(item, now);
                        item.park(held(), now).expect("park");
                    }),
                    ("parked running", true, |item, now| {
                        running(item, now);
                        item.park(held(), now).expect("park");
                    }),
                ];
                for (state, started, change) in states {
                    let store = ($make_store)();
                    let p: &dyn QueueStore = &store;
                    with_first_item(p, now, |item| change(item, now));
                    assert_eq!(first_item_started(p, &["check"], now), started, "{state}");
                }

                // A claim counts while its lease holds, at exactly `lease_until` too.
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                with_first_item(p, now, |item| to_run(item, now));
                let until = granted(p, &id(1), "a", now).lease_until;
                assert!(first_item_started(p, &["check"], until), "claimed");
                assert!(!first_item_started(p, &["check"], until + micros(1)), "lease over");
            }

            /// A claim racing a `BeforeUnstarted` move of the last item gives one order or
            /// the other, the one that fits the claim the move saw, and the claim is kept.
            #[test]
            fn a_claim_racing_before_unstarted_gives_one_order_or_the_other() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                $crate::queue_claim_races_before_unstarted!(p, p, 50, now);
            }

            /// An advance of `subject` in `phase` for `fingerprint`, with no note and no run.
            fn result(
                subject: &str,
                phase: &str,
                fingerprint: &str,
                now: Time,
            ) -> RememberedResult {
                RememberedResult {
                    subject: subject.into(),
                    phase: phase.into(),
                    fingerprint: fingerprint.into(),
                    outcome: RememberedOutcome::Advance { note: None },
                    run_id: None,
                    recorded_at: trunc(now),
                }
            }

            fn remembered(
                p: &dyn QueueStore,
                subject: &str,
                phase: &str,
            ) -> Option<RememberedResult> {
                p.remembered(subject, &phase.into()).expect("remembered")
            }

            /// `remember` replaces the whole result of its subject and phase, and each
            /// outcome reads back whole, its time truncated to microseconds.
            #[test]
            fn remember_replaces_and_reads_back_whole() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                assert_eq!(remembered(p, "t", "check"), None);

                let given = RememberedResult {
                    outcome: RememberedOutcome::Park {
                        kind: "questions".into(),
                        reason: "which page? \u{1F4C4}".into(),
                    },
                    run_id: Some("run-1".into()),
                    recorded_at: clock.now() + ::chrono::Duration::nanoseconds(1_999),
                    ..result("t", "check", "v1", clock.now())
                };
                p.remember(&given).expect("remember");
                let stored = RememberedResult {
                    recorded_at: trunc(given.recorded_at),
                    ..given
                };
                assert_eq!(remembered(p, "t", "check"), Some(stored));

                let second = result("t", "check", "v2", clock.advance(5));
                p.remember(&second).expect("remember again");
                assert_eq!(remembered(p, "t", "check"), Some(second));
            }

            /// An advance reads back with its note, or with none, and one without a note
            /// replaces one that had it.
            #[test]
            fn an_advance_keeps_its_note() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let noted = RememberedResult {
                    outcome: RememberedOutcome::Advance {
                        note: Some("read the body \u{1F4C4}\nand 2 comments".into()),
                    },
                    ..result("t", "check", "v1", clock.now())
                };
                let plain = result("t", "run", "v1", clock.now());
                p.remember(&noted).expect("remember with a note");
                p.remember(&plain).expect("remember without a note");
                assert_eq!(remembered(p, "t", "check"), Some(noted));
                assert_eq!(remembered(p, "t", "run"), Some(plain));

                let second = result("t", "check", "v2", clock.advance(5));
                p.remember(&second).expect("remember again");
                assert_eq!(remembered(p, "t", "check"), Some(second));
            }

            /// `remembered` reads by subject and phase together, and `forget` removes every
            /// phase's result of its subject only, once.
            #[test]
            fn results_are_kept_by_subject_and_phase_until_forgotten() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let results = [
                    result("t1", "check", "a", now),
                    result("t1", "run", "b", now),
                    result("t2", "check", "c", now),
                ];
                for result in &results {
                    p.remember(result).expect("remember");
                }
                for result in &results {
                    let stored = remembered(p, &result.subject, result.phase.as_str());
                    assert_eq!(stored.as_ref(), Some(result));
                }
                assert_eq!(remembered(p, "t2", "run"), None);

                assert_eq!(p.forget("t1").expect("forget"), 2);
                assert_eq!(remembered(p, "t1", "check"), None);
                assert_eq!(remembered(p, "t1", "run"), None);
                assert_eq!(remembered(p, "t2", "check").as_ref(), Some(&results[2]));
                assert_eq!(p.forget("t1").expect("forget again"), 0);
            }

            /// `remembered_many`, with every entry readable.
            fn remembered_many(
                p: &dyn QueueStore,
                subjects: &[&str],
                phase: &str,
            ) -> ::std::collections::BTreeMap<String, RememberedResult> {
                p.remembered_many(subjects, &phase.into())
                    .expect("remembered_many")
                    .into_iter()
                    .map(|(subject, result)| (subject, result.expect("a readable result")))
                    .collect()
            }

            /// `remembered_many` keys each result by its subject, as `remembered` reads it.
            /// It leaves out a subject with none in the phase, gives one entry for a subject
            /// given twice, and none for a stored subject not asked for.
            #[test]
            fn remembered_many_gives_each_subject_its_own_result() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let odd = "it's \"t2\" \\ \u{1F4C4}";
                for result in [
                    result("t1", "check", "a", now),
                    result("t1", "run", "b", now),
                    RememberedResult {
                        outcome: RememberedOutcome::Park {
                            kind: "questions".into(),
                            reason: "which page?".into(),
                        },
                        run_id: Some("run-1".into()),
                        ..result(odd, "check", "c", now)
                    },
                    result("only-run", "run", "d", now),
                    result("not-asked", "check", "e", now),
                ] {
                    p.remember(&result).expect("remember");
                }

                let asked = ["t1", "missing", odd, "only-run", "t1"];
                let results = remembered_many(p, &asked, "check");
                assert_eq!(results.len(), 2, "{results:?}");
                for subject in ["t1", odd] {
                    let single = remembered(p, subject, "check");
                    assert!(single.is_some(), "{subject}");
                    assert_eq!(results.get(subject), single.as_ref());
                }
            }

            /// An empty list gives an empty map, also with results stored.
            #[test]
            fn remembered_many_of_no_subjects_is_empty() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                p.remember(&result("t", "check", "v1", now)).expect("remember");
                assert!(remembered_many(p, &[], "check").is_empty());
            }

            /// `remembered_many` takes more subjects than a database may bind as parameters
            /// (32,766 by default in SQLite).
            #[test]
            fn remembered_many_takes_a_long_list() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let subjects: Vec<String> = (0..40_000).map(|n| format!("t{n}")).collect();
                let stored = ["t0", "t20000", "t39999"];
                for subject in stored {
                    p.remember(&result(subject, "check", "v1", now)).expect("remember");
                }
                let asked: Vec<&str> = subjects.iter().map(String::as_str).collect();
                let results = remembered_many(p, &asked, "check");
                let found: Vec<&str> = results.keys().map(String::as_str).collect();
                assert_eq!(found, stored);
            }

            /// Removing an item keeps the results remembered under its id.
            #[test]
            fn a_result_outlives_removing_its_item() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let item = enqueue(p, new_item(), now);
                let subject = item.id.to_string();
                let kept = result(&subject, "run", "v1", now);
                p.remember(&kept).expect("remember");
                assert!(p.remove(&item.id).expect("remove"));
                assert_eq!(remembered(p, &subject, "run"), Some(kept));
            }

            /// Items `id(1)` to `id(n)`, as stored.
            fn stored_queue(p: &dyn QueueStore, n: u128, now: Time) -> Vec<StoredItem> {
                queue_of(p, n, 1, now);
                p.list().expect("list")
            }

            fn revisions(items: &[StoredItem]) -> Vec<ItemRevision> {
                items.iter().map(ItemRevision::of).collect()
            }

            fn remove_unchanged(
                p: &dyn QueueStore,
                items: &[ItemRevision],
                now: Time,
            ) -> RemoveOutcome {
                p.remove_unchanged(items, now).expect("remove_unchanged")
            }

            /// `remove_unchanged` removes every item given when none changed, and only
            /// those; a second call finds them gone. An empty list changes nothing.
            #[test]
            fn remove_unchanged_removes_every_item() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let items = stored_queue(p, 4, now);

                assert!(remove_unchanged(p, &[], now).is_removed());
                assert_eq!(p.list().expect("list"), items);

                let given = revisions(&[items[2].clone(), items[0].clone()]);
                assert_eq!(remove_unchanged(p, &given, now), RemoveOutcome::Removed);
                assert_eq!(
                    p.list().expect("list"),
                    vec![items[1].clone(), items[3].clone()],
                    "the others are untouched"
                );
                let gone: Vec<RemoveBlock> = given
                    .iter()
                    .map(|g| RemoveBlock { item: g.id, why: RemoveBlocked::Gone })
                    .collect();
                assert_eq!(remove_unchanged(p, &given, now), RemoveOutcome::Blocked(gone));
                // An item given twice is removed once.
                let twice = revisions(&[items[1].clone(), items[1].clone()]);
                assert!(remove_unchanged(p, &twice, now).is_removed());
                assert_eq!(order(p), vec![id(4)]);
            }

            /// One changed, missing or claimed item keeps `remove_unchanged` from removing
            /// any, and is named with the reason; several are all named, in the order given.
            #[test]
            fn remove_unchanged_removes_nothing_when_an_item_is_in_the_way() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let items = stored_queue(p, 4, now);
                let given = revisions(&items);

                let changed = update(p, &items[0], now);
                assert!(p.remove(&id(2)).expect("remove"));
                let held = granted(p, &id(3), "a", now);
                let before = p.list().expect("list");

                let changed = RemoveBlock {
                    item: id(1),
                    why: RemoveBlocked::Changed { revision: changed.revision },
                };
                let gone = RemoveBlock { item: id(2), why: RemoveBlocked::Gone };
                let claimed = RemoveBlock {
                    item: id(3),
                    why: RemoveBlocked::Claimed {
                        by: Claimant::agent("a"),
                        lease_until: held.lease_until,
                    },
                };
                // Each alone, next to an item that could go.
                for (n, block) in [(0, &changed), (1, &gone), (2, &claimed)] {
                    let outcome = remove_unchanged(p, &[given[3], given[n]], now);
                    assert_eq!(outcome, RemoveOutcome::Blocked(vec![block.clone()]));
                    assert_eq!(p.list().expect("list"), before, "nothing is removed");
                }
                let all = [given[2], given[3], given[1], given[0]];
                assert_eq!(
                    remove_unchanged(p, &all, now),
                    RemoveOutcome::Blocked(vec![claimed, gone, changed])
                );
                assert_eq!(p.list().expect("list"), before, "nothing is removed");
            }

            /// A claim blocks `remove_unchanged` up to and including `lease_until`; one
            /// whose lease ran out doesn't, though it wasn't reaped.
            #[test]
            fn only_a_live_claim_blocks_remove_unchanged() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let item = enqueue(p, new_item(), now);
                let held = granted(p, &item.id, "a", now);
                let given = [ItemRevision::of(&item)];

                // Less than a microsecond later is still the same time.
                for at in [
                    held.lease_until,
                    held.lease_until + ::chrono::Duration::nanoseconds(999),
                ] {
                    let outcome = remove_unchanged(p, &given, at);
                    assert!(
                        matches!(
                            outcome.blocks(),
                            [RemoveBlock { why: RemoveBlocked::Claimed { .. }, .. }]
                        ),
                        "{outcome:?}"
                    );
                }
                let after_lease = held.lease_until + micros(1);
                assert!(remove_unchanged(p, &given, after_lease).is_removed());
                assert_eq!(p.get(&item.id).expect("get"), None);
            }

            /// A claim racing `remove_unchanged` either is granted, and every item is still
            /// there, or finds the item gone with the others.
            #[test]
            fn a_claim_racing_remove_unchanged_leaves_no_claim_without_its_item() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                for _ in 0..50 {
                    let items: Vec<StoredItem> =
                        (0..3).map(|_| enqueue(p, new_item(), now)).collect();
                    let given = revisions(&items);
                    let target = items[1].id;
                    let barrier = ::std::sync::Barrier::new(2);
                    let (claimed, outcome) = ::std::thread::scope(|scope| {
                        let claiming = scope.spawn(|| {
                            barrier.wait();
                            p.claim(&target, &Claimant::agent("a"), lease(), now)
                        });
                        barrier.wait();
                        let outcome = remove_unchanged(p, &given, now);
                        (claiming.join().expect("claim thread"), outcome)
                    });
                    match claimed {
                        Ok(claimed) => {
                            let held = claimed.into_granted().expect("the item was free");
                            assert_eq!(
                                outcome,
                                RemoveOutcome::Blocked(vec![RemoveBlock {
                                    item: target,
                                    why: RemoveBlocked::Claimed {
                                        by: held.claimant.clone(),
                                        lease_until: held.lease_until,
                                    },
                                }])
                            );
                            assert_eq!(get(p, &target).claim, Some(held));
                            for item in &items {
                                assert!(p.remove(&item.id).expect("remove"), "still there");
                            }
                        }
                        Err(QueueError::NotFound(missing)) => {
                            assert_eq!(missing, target);
                            assert!(outcome.is_removed(), "{outcome:?}");
                            assert!(p.list().expect("list").is_empty());
                        }
                        Err(other) => panic!("claim: {other}"),
                    }
                }
            }

            fn keyed(key: &str) -> NewItem<::serde_json::Value> {
                new_item().with_unique_key(key)
            }

            /// A second `enqueue` with a key an open item has stores nothing and returns
            /// that item; other keys and items with no key are unaffected.
            #[test]
            fn enqueue_returns_the_item_that_has_the_key() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let first = enqueue(p, keyed("t-1"), clock.now());
                assert_eq!(first.unique_key.as_deref(), Some("t-1"));
                assert_eq!(get(p, &first.id), first);

                let other = NewItem::new(::serde_json::json!("other"), vec!["x".into()])
                    .with_unique_key("t-1")
                    .at_position(40);
                assert_eq!(enqueue(p, other, clock.advance(5)), first);
                assert_eq!(p.list().expect("list"), vec![first.clone()]);

                // In a phase, claimed or parked, the item still has its key.
                let mut busy = first.clone();
                busy.advance(clock.now()).expect("advance");
                update(p, &busy, clock.now());
                granted(p, &first.id, "a", clock.now());
                let mut parked = get(p, &first.id);
                parked
                    .park(ParkReason::Held { note: "wait".into() }, clock.now())
                    .expect("park");
                let parked = update(p, &parked, clock.now());
                assert_eq!(enqueue(p, keyed("t-1"), clock.now()), parked);

                let second = enqueue(p, keyed("t-2"), clock.now());
                let plain = [
                    enqueue(p, new_item(), clock.now()),
                    enqueue(p, new_item(), clock.now()),
                ];
                assert!(plain.iter().all(|item| item.unique_key.is_none()));
                assert_eq!(
                    order(p),
                    vec![first.id, second.id, plain[0].id, plain[1].id]
                );
            }

            /// The id is looked up before the key, and an empty key is refused.
            #[test]
            fn a_stored_id_counts_before_the_key_and_an_empty_key_is_refused() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                enqueue(p, keyed("t-1"), now);
                let plain = enqueue(p, new_item(), now);
                assert_eq!(enqueue(p, keyed("t-1").with_id(plain.id), now), plain);

                let before = p.list().expect("list");
                assert!(matches!(
                    p.enqueue(keyed(""), now),
                    Err(QueueError::InvalidItem(_))
                ));
                assert!(matches!(
                    p.enqueue_at(vec![new_item(), keyed("")], Placement::Last, now),
                    Err(QueueError::InvalidItem(_))
                ));
                let mut emptied = plain;
                emptied.unique_key = Some(String::new());
                assert!(matches!(p.update(&emptied, now), Err(QueueError::InvalidItem(_))));
                assert_eq!(p.list().expect("list"), before);
            }

            /// Concurrent enqueues with one key store one item, and all return it.
            #[test]
            fn concurrent_enqueues_with_one_key_store_one_item() {
                const THREADS: usize = 16;
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let barrier = ::std::sync::Barrier::new(THREADS);
                let returned: Vec<StoredItem> = ::std::thread::scope(|scope| {
                    let handles: Vec<_> = (0..THREADS)
                        .map(|_| {
                            scope.spawn(|| {
                                barrier.wait();
                                enqueue(p, keyed("t-1"), now)
                            })
                        })
                        .collect();
                    handles
                        .into_iter()
                        .map(|h| h.join().expect("enqueue thread"))
                        .collect()
                });
                let stored = p.list().expect("list");
                assert_eq!(stored.len(), 1);
                assert!(returned.iter().all(|item| *item == stored[0]));
            }

            /// A key is free again once its item is done, removed or removed unchanged. The
            /// done item keeps it as history.
            #[test]
            fn a_key_is_free_once_its_item_is_done_or_removed() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();

                let mut done = enqueue(p, keyed("t-1"), now);
                done.close_as_done(now).expect("close");
                let done = update(p, &done, now);
                assert_eq!(done.unique_key.as_deref(), Some("t-1"));
                let second = enqueue(p, keyed("t-1"), now);
                assert_ne!(second.id, done.id);

                assert!(p.remove(&second.id).expect("remove"));
                let third = enqueue(p, keyed("t-1"), now);
                assert_ne!(third.id, second.id);

                assert!(remove_unchanged(p, &[ItemRevision::of(&third)], now).is_removed());
                let mut fourth = enqueue(p, keyed("t-1"), now);
                assert_ne!(fourth.id, third.id);

                // Several done items may have had the key.
                fourth.close_as_done(now).expect("close");
                let fourth = update(p, &fourth, now);
                assert_eq!(get(p, &done.id), done);
                assert_eq!(get(p, &fourth.id), fourth);

                // `enqueue_at` looks the keys up itself.
                let got = p
                    .enqueue_at(vec![keyed("t-1")], Placement::Last, now)
                    .expect("enqueue_at");
                assert!(got[0].id != done.id && got[0].id != fourth.id);
                assert_eq!(get(p, &got[0].id), got[0]);
                assert_eq!(get(p, &done.id), done);
                assert_eq!(get(p, &fourth.id), fourth);
            }

            /// `enqueue_at` returns the item that has a key, whether it was stored or comes
            /// earlier in the batch, and places only the new items. The anchor may be the
            /// item that has the key.
            #[test]
            fn enqueue_at_returns_the_item_that_has_a_key() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let holder = enqueue(p, keyed("t-1").with_id(id(1)).at_position(10), now);
                let tail = enqueue(p, new_item().with_id(id(2)).at_position(20), now);

                let got = p
                    .enqueue_at(
                        vec![
                            keyed("t-2").with_id(id(3)),
                            keyed("t-1").with_id(id(4)),
                            keyed("t-2").with_id(id(5)),
                            new_item().with_id(id(6)),
                        ],
                        Placement::After(id(1)),
                        now,
                    )
                    .expect("enqueue_at");
                assert_eq!(ids_of(&got), vec![id(3), id(1), id(3), id(6)]);
                assert_eq!(got[1], holder, "the stored item, unchanged");
                assert_eq!(got[0], got[2]);
                for item in &got {
                    assert_eq!(get(p, &item.id), *item);
                }
                assert_eq!(order(p), vec![id(1), id(3), id(6), id(2)]);
                assert_eq!(get(p, &id(2)), tail, "there was room");

                // A batch of duplicates only writes nothing.
                let before = p.list().expect("list");
                let got = p
                    .enqueue_at(vec![keyed("t-2"), keyed("t-1")], Placement::First, now)
                    .expect("enqueue_at");
                assert_eq!(ids_of(&got), vec![id(3), id(1)]);
                assert_eq!(p.list().expect("list"), before);

                // The checks on the batch count every id given, duplicates too.
                assert!(matches!(
                    p.enqueue_at(
                        vec![keyed("t-1").with_id(id(7))],
                        Placement::Before(id(7)),
                        now
                    ),
                    Err(QueueError::InvalidPlacement(_))
                ));
                assert!(matches!(
                    p.enqueue_at(vec![keyed("t-1")], Placement::Before(id(99)), now),
                    Err(QueueError::NotFound(missing)) if missing == id(99)
                ));
                assert_eq!(p.list().expect("list"), before);
            }

            /// `update` sets a key on a stored item, which then counts, and clears it,
            /// which frees it. A key another open item has is refused, changing nothing.
            #[test]
            fn update_sets_and_clears_a_key() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                let mut first = enqueue(p, new_item(), clock.now());
                let mut second = enqueue(p, new_item(), clock.now());
                let stale = second.clone();

                first.unique_key = Some("t-1".into());
                let mut first = update(p, &first, clock.advance(1));
                assert_eq!(first.unique_key.as_deref(), Some("t-1"));
                assert_eq!(enqueue(p, keyed("t-1"), clock.now()), first);
                // Writing the item again with its own key is no conflict.
                first = update(p, &first, clock.advance(1));

                second.unique_key = Some("t-1".into());
                second.position = 90;
                let before = p.list().expect("list");
                assert!(matches!(
                    p.update(&second, clock.advance(1)),
                    Err(QueueError::KeyTaken { key, holder })
                        if key == "t-1" && holder == first.id
                ));
                assert_eq!(p.list().expect("list"), before, "nothing changed");

                first.unique_key = None;
                update(p, &first, clock.advance(1));
                let second = update(p, &second, clock.advance(1));
                assert_eq!(enqueue(p, keyed("t-1"), clock.now()), second);

                // A stale copy is stale, whatever its key.
                let mut stale = stale;
                stale.unique_key = Some("t-1".into());
                assert!(p.update(&stale, clock.now()).expect("update").is_stale());
            }

            /// Reopening a done item whose key another open item has taken is refused; a
            /// write that leaves it done isn't.
            #[test]
            fn reopening_a_done_item_needs_its_key_free() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let now = FakeClock::new().now();
                let mut done = enqueue(p, keyed("t-1"), now);
                done.close_as_done(now).expect("close");
                let done = update(p, &done, now);
                let open = enqueue(p, keyed("t-1"), now);
                let done = update(p, &done, now);

                let mut reopened = done.clone();
                reopened.phase = PhaseState::Pending;
                assert!(matches!(
                    p.update(&reopened, now),
                    Err(QueueError::KeyTaken { holder, .. }) if holder == open.id
                ));
                assert_eq!(get(p, &done.id), done, "nothing changed");

                assert!(p.remove(&open.id).expect("remove"));
                let reopened = update(p, &reopened, now);
                assert_eq!(enqueue(p, keyed("t-1"), now), reopened);
            }

            /// A base-conflict mark set on an item and written with `update` reads back
            /// whole (files in order, `since` truncated to microseconds) through `get`,
            /// `list` and `list_open`; a reposition and a claim keep it; `update` clears it;
            /// removing the item drops it, and an item enqueued again with its id has none.
            #[test]
            fn a_base_conflict_is_set_kept_and_cleared() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                queue_of(p, 3, 10, clock.now());
                let mut marked = get(p, &id(2));
                marked.advance(clock.now()).expect("advance");
                let found = clock.now() + ::chrono::Duration::nanoseconds(1_234_567);
                let files: Vec<String> =
                    vec!["src/z.rs".into(), "Cargo.toml".into(), "a.md".into()];
                marked.set_base_conflict(files.clone(), found).expect("set_base_conflict");
                let stored = update(p, &marked, clock.advance(1));
                let mark = stored.base_conflict.clone().expect("the mark is stored");
                assert_eq!(mark.files, files, "the files keep their order");
                assert_eq!(mark.since, trunc(found));
                assert_eq!(get(p, &id(2)), stored);
                let listed = p.list().expect("list");
                assert!(listed.contains(&stored), "{listed:?}");
                let open = p.list_open().expect("list_open");
                assert!(open.contains(&stored), "{open:?}");
                for other in [id(1), id(3)] {
                    assert_eq!(get(p, &other).base_conflict, None, "only its own item");
                }

                reposition(p, &[id(2)], Placement::First, clock.advance(1));
                let moved = get(p, &id(2));
                assert_eq!(order(p)[0], id(2));
                assert_eq!(moved.base_conflict, Some(mark.clone()), "a reposition keeps it");

                let held = granted(p, &id(2), "a", clock.now());
                assert_eq!(get(p, &id(2)).base_conflict, Some(mark.clone()));
                assert!(p
                    .end_claim(&held, ClaimEnd::Succeeded, clock.advance(1))
                    .expect("end_claim")
                    .is_applied());
                let mut cleared = get(p, &id(2));
                assert_eq!(cleared.base_conflict, Some(mark), "a claim keeps it");

                assert!(cleared.clear_base_conflict());
                let cleared = update(p, &cleared, clock.advance(1));
                assert_eq!(cleared.base_conflict, None);
                assert_eq!(get(p, &id(2)), cleared);

                let mut again = get(p, &id(2));
                again
                    .set_base_conflict(vec!["b.rs".into()], clock.now())
                    .expect("set_base_conflict");
                update(p, &again, clock.now());
                assert!(p.remove(&id(2)).expect("remove"));
                let back = enqueue(p, new_item().with_id(id(2)), clock.now());
                assert_eq!(back.base_conflict, None);
                assert_eq!(get(p, &id(2)).base_conflict, None);
            }

            /// An item's send-backs are stored whole and in order, with the host's details,
            /// how the phase starts and whether each is counted, and read back by `get`,
            /// `list` and `list_open`. A reposition, a claim, its end and a reaped claim keep
            /// them; removing the item drops them, and an item enqueued again with its id has
            /// none.
            #[test]
            fn send_backs_are_stored_in_order_and_kept() {
                let store = ($make_store)();
                let p: &dyn QueueStore = &store;
                let clock = FakeClock::new();
                queue_of(p, 3, 10, clock.now());
                let plan = vec!["check".into(), "run".into(), "finish".into()];
                let phases = ::runkon_queue::Phases::new(vec![
                    ::runkon_queue::PhaseDef::new("check", "check-ticket", "check"),
                    ::runkon_queue::PhaseDef::new("run", "ticket-to-pr", "agent"),
                    ::runkon_queue::PhaseDef::new("finish", "verify-and-merge", "merge"),
                ])
                .expect("valid phases");
                let sent_id = id(9);
                let new = NewItem::new(::serde_json::json!({ "n": 9 }), plan).with_id(sent_id);
                let mut sent = enqueue(p, new, clock.now());
                sent.phase = PhaseState::in_phase("finish", ::runkon_queue::PhaseStep::Waiting);
                let at = clock.now() + ::chrono::Duration::nanoseconds(1_234_567);
                let first = ::runkon_queue::SendBackReason::new("base_moved", "the base moved")
                    .with_details(::serde_json::json!({ "files": ["src/z.rs", "a.md"] }))
                    .starting(::runkon_queue::SendBackStart::Fresh);
                sent.send_back(&phases, &"run".into(), first.clone(), at)
                    .expect("send_back");
                sent.phase = PhaseState::in_phase("run", ::runkon_queue::PhaseStep::Waiting);
                let second = ::runkon_queue::SendBackReason::new("unclear", "the ticket is unclear");
                sent.send_back(&phases, &"check".into(), second.clone(), at)
                    .expect("send_back");
                let stored = update(p, &sent, clock.advance(1));
                assert_eq!(stored.send_backs, sent.send_backs);
                let records = stored.send_backs.clone();
                assert_eq!(records.len(), 2);
                assert_eq!(records[0].reason, first, "oldest first, details and start kept");
                assert_eq!(records[1].reason, second);
                assert_eq!(records[0].at, trunc(at));
                assert_eq!(records[0].from.as_str(), "finish");
                assert_eq!(records[1].to.as_str(), "check");
                assert!(records.iter().all(|r| r.counted && r.run_id.is_none()));
                assert_eq!(get(p, &sent_id), stored);
                let listed = p.list().expect("list");
                assert!(listed.contains(&stored), "{listed:?}");
                let open = p.list_open().expect("list_open");
                assert!(open.contains(&stored), "{open:?}");
                for other in [id(1), id(2), id(3)] {
                    assert!(get(p, &other).send_backs.is_empty(), "only its own item");
                }

                // A record no longer counted is stored so.
                let mut uncounted = stored;
                uncounted
                    .park(ParkReason::Held { note: "n".into() }, clock.now())
                    .expect("park");
                uncounted.retry(RetryOption::StartOver, clock.now()).expect("retry");
                let uncounted = update(p, &uncounted, clock.advance(1));
                assert!(uncounted.send_backs.iter().all(|r| !r.counted));
                assert_eq!(get(p, &sent_id), uncounted);
                let records = uncounted.send_backs.clone();

                reposition(p, &[sent_id], Placement::First, clock.advance(1));
                assert_eq!(order(p)[0], sent_id);
                assert_eq!(get(p, &sent_id).send_backs, records, "a reposition keeps them");

                let held = granted(p, &sent_id, "a", clock.now());
                assert_eq!(get(p, &sent_id).send_backs, records, "a claim keeps them");
                assert!(p
                    .end_claim(&held, ClaimEnd::Succeeded, clock.advance(1))
                    .expect("end_claim")
                    .is_applied());
                assert_eq!(get(p, &sent_id).send_backs, records, "its end keeps them");

                granted(p, &sent_id, "a", clock.now());
                let later = clock.now() + lease() + ::chrono::Duration::seconds(1);
                p.reap_expired_claims(later).expect("reap");
                let reaped = get(p, &sent_id);
                assert!(reaped.claim.is_none(), "the claim was reaped");
                assert_eq!(reaped.send_backs, records, "a reaped claim keeps them");

                assert!(p.remove(&sent_id).expect("remove"));
                let back = enqueue(p, new_item().with_id(sent_id), clock.now());
                assert!(back.send_backs.is_empty());
                assert!(get(p, &sent_id).send_backs.is_empty());
            }

            /// `migrate` on a current schema changes nothing and can run again.
            #[test]
            fn migrate_is_idempotent() {
                let store = ($make_store)();
                store.migrate().expect("first migrate");
                store.migrate().expect("second migrate");
                let v = store.schema_version().expect("schema_version");
                assert!(v.is_current(), "{v:?}");
                assert!(!v.is_newer());

                // The store still works after a repeated migrate.
                let p: &dyn QueueStore = &store;
                let item = enqueue(p, new_item(), FakeClock::new().now());
                assert_eq!(get(p, &item.id), item);
            }

            $($extra)*
        }
    };
    ($make_store:expr $(,)?) => {
        $crate::queue_store_conformance!(@module $make_store;);
    };
    ($make_store:expr, newer_schema: $open_newer:expr $(,)?) => {
        $crate::queue_store_conformance!(@module $make_store;
            /// A database migrated by a newer build is refused when opened the checked
            /// way, and `migrate` won't touch it.
            #[test]
            fn newer_schema_is_refused() {
                let (opened, raw) = ($open_newer)();
                assert!(
                    matches!(opened, Err(QueueError::NewerSchema { .. })),
                    "opening a newer schema must be refused"
                );
                let v = raw.schema_version().expect("schema_version");
                assert!(v.is_newer(), "the database must hold a newer version: {v:?}");
                assert!(
                    matches!(raw.migrate(), Err(QueueError::NewerSchema { .. })),
                    "migrate must refuse a newer schema"
                );
                assert_eq!(raw.schema_version().expect("schema_version"), v, "unchanged");
            }
        );
    };
}

/// Race a claim of the first of three items through `$runner` against a `BeforeUnstarted`
/// move of the last through `$mover`, `$rounds` times. Each round must give one order or
/// the other, the one that fits the claim the move saw, and keep the claim. Both stores
/// are `&dyn QueueStore`s on the same empty queue, which is left empty.
#[macro_export]
macro_rules! queue_claim_races_before_unstarted {
    ($mover:expr, $runner:expr, $rounds:expr, $now:expr) => {{
        use ::runkon_queue::{Claimant, ItemId, NewItem, Placement, QueueStore};

        let mover: &dyn QueueStore = $mover;
        let runner: &dyn QueueStore = $runner;
        let now = $now;
        for _ in 0..$rounds {
            let [a, b, c] = [1, 2, 3].map(|n| {
                let item = NewItem::new(::serde_json::json!({ "n": n }), vec!["run".into()]);
                mover.enqueue(item, now).expect("enqueue").id
            });
            let barrier = ::std::sync::Barrier::new(2);
            let (claimed, moved) = ::std::thread::scope(|scope| {
                let claiming = scope.spawn(|| {
                    barrier.wait();
                    let lease = ::chrono::Duration::seconds(60);
                    runner.claim(&a, &Claimant::agent("runner"), lease, now)
                });
                barrier.wait();
                let place = Placement::BeforeUnstarted {
                    preparatory: vec![],
                };
                let moved = mover.reposition(&[c], place, now);
                (claiming.join().expect("claim thread"), moved)
            });
            let held = claimed.expect("claim").into_granted().expect("granted");
            let moved = moved.expect("reposition");
            let claim_seen = moved.iter().any(|i| i.id == a && i.claim.is_some());
            let expected = if claim_seen { [a, c, b] } else { [c, a, b] };
            let order: Vec<ItemId> = moved.iter().map(|i| i.id).collect();
            assert_eq!(order, expected);
            let stored = runner.list().expect("list");
            let order: Vec<ItemId> = stored.iter().map(|i| i.id).collect();
            assert_eq!(order, expected);
            let kept = runner.get(&a).expect("get").expect("stored").claim;
            assert_eq!(kept, Some(held));
            for id in [a, b, c] {
                assert!(mover.remove(&id).expect("remove"));
            }
        }
    }};
}
