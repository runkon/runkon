# runkon-queue queue tables

This describes the data a runkon-queue store keeps, without any one database's syntax. A backend for another database (Postgres, a hosted store) writes its own schema from this page, implements `runkon_queue::QueueStore` and `runkon_queue::SchemaStore`, and is done when `runkon_test_support::queue_store_conformance!` passes against it. The SQLite backend's DDL (`QUEUE_SCHEMA_DDL` in `runkon-queue/src/sqlite.rs`, behind the `sqlite` feature) is one rendering of these tables.

`runkon-test-support` is not published to crates.io. To run the suite, depend on it from the runkon repository, at the tag of the runkon-queue release you use, along with the `chrono`, `ulid` and `serde_json` crates that the macro's expansion names:

```toml
[dev-dependencies]
runkon-test-support = { git = "https://github.com/runkon/runkon", tag = "runkon-queue-v<version>" }
chrono = "0.4"
ulid = "1"
serde_json = "1"
```

The guarantees every backend gives (atomic methods, fencing by revision and by claim token and generation, the claim and attempt rules, ordering, idempotent calls, times from the caller, crate-made ids and tokens, JSON payloads) are in the *Backend contract* section of `runkon_queue::store`.

## How a backend uses the tables

A store doesn't reimplement the queue's rules in its query language. Each method is one atomic step (`BEGIN IMMEDIATE` on SQLite; a serializable transaction or a row lock on another database) that reads the whole item (its row in `runkon_queue_items` and its child rows), applies the crate's own functions to it (`claim_on`, `end_claim_on`, `expire_claim_on`, or the fenced update described on `QueueStore::update`), and writes the item back. The SQLite backend writes an item back by updating its row and replacing its child rows. `renew_claim` and `attach_run` change only the claim, so it reads and writes just the claim row (fenced on `token` and `generation`) and the item's `updated_at`; a lease renewal doesn't rewrite the item.

`reposition` and `enqueue_at` are each one transaction too. They read every item's `id` and `position` (in `position`, then `id` order), compute the new positions with the crate's one placement function, then update `position`, `revision` and `updated_at` of only the rows whose position changed (and insert the new items, for `enqueue_at`). A reader on another connection sees the whole move or none of it. They never touch the child tables, so a claim, a park or an `after` hold is kept.

For `Placement::BeforeUnstarted`, the same transaction also reads the items that aren't done, with their claims, and asks `QueueItem::has_started` of each in order to find the first that hasn't started. The transaction must exclude a concurrent `claim` or `update`, so that the item found still hasn't started when the positions are written.

`remove_unchanged` is one transaction: it loads each item given, checks every revision and claim with the crate's one function, and then deletes the rows of all of them, or of none. The transaction must also exclude a concurrent `claim` of one of the items, so that a claim is either seen by the check or finds its item gone.

`enqueue`, `enqueue_at` and `update` look for a `unique_key` among the items whose `phase_state` isn't `done`, in the same transaction as their write. The unique index on it backs that check; a backend whose transactions let two writers pass the check at once must turn the index's refusal into the same answer (the item that has the key, or `KeyTaken`).

## Logical types

| Type | Meaning |
|---|---|
| id | Text. A ULID (26 characters, Crockford base32) made by the crate, never by the database. ULID text sorts in ULID order. |
| timestamp | A UTC time with microsecond precision, always the caller's `now` (or `now` plus a lease); a backend never fills one from its own clock. It must order the same way the times do. The SQLite backend stores fixed-width text, `YYYY-MM-DDTHH:MM:SS.ffffffZ`, which sorts lexicographically in time order. |
| text | Free text. |
| integer | A 64-bit signed integer. Counters the crate holds as unsigned (`revision`, `generation`, `claim_generation`, `max_attempts`) are never negative; a backend refuses to read a negative one. |
| enum | Text from a fixed set of values, given per column. A backend may enforce the set (SQLite uses a `CHECK`). |
| JSON | A JSON document, stored as text and read back unchanged. The crate writes it with serde and reads it with serde; a backend doesn't parse it and doesn't use its database's JSON functions on it, so large integers, floats and Unicode come back exactly as written. A backend with a JSON type may use it, as long as reading it back gives the same document. |

A column marked *nullable* may be missing (`NULL`); every other column is required. No column has a default: the crate names every column on insert.

## `runkon_queue_items`

One row per item.

| Column | Type | Meaning |
|---|---|---|
| `id` | id | The item's id. |
| `position` | integer | The item's place in the queue, lower first; also its priority in the pools it waits for. Set by the caller, or by `enqueue` to one more than the highest stored position (0 in an empty store). Not unique. `reposition` and `enqueue_at` set it to place a block of items; to make room they may renumber the whole queue `0, 1, 2, …` in its new order. They never write a negative position, and bump `revision` and `updated_at` only on the rows whose position changed. |
| `payload` | JSON | The host's data. Any JSON value. |
| `phases` | JSON | The item's phase plan: an array of phase names (strings), in order. Never empty. |
| `phase_state` | enum | `pending`, `in_phase` or `done`: the `state` tag of `phase`. |
| `phase_name` | text, nullable | The phase the item is in, when `phase_state` is `in_phase`; missing otherwise. |
| `phase` | JSON | The whole `PhaseState`. The source of truth: `phase_state` and `phase_name` are written from it, for queries and checks, and are never read back. |
| `depends_on` | JSON | An array of `ItemRef`s: what must be done before the item starts. |
| `max_attempts` | integer | How many failed or expired claims park the item. At least 1. |
| `claim_generation` | integer | The highest claim generation granted on the item; 0 before the first claim. |
| `revision` | integer | Fences `update`. 1 at `enqueue`, one more at every `update` and every recorded attempt. |
| `created_at` | timestamp | The `now` of the `enqueue`. |
| `updated_at` | timestamp | The `now` of the item's last write. |
| `unique_key` | text, nullable | The host's key for the work the item stands for. Missing when the host gave none; never empty. A done item keeps its key. Came with version 7. |

Primary key: `id`.

Unique: `unique_key`, over the rows where it is present and `phase_state` isn't `done` (a partial unique index on SQLite). So at most one item that isn't done has a given key, and a key is free again once its item is done or removed.

Index: `(position, id)`, for `list`, which orders items by `position` and then by id. `list_open`, which the runner polls with, uses the same order and reads only the items whose `phase_state` isn't `done`, and only their child rows: filter in the query, so finished items kept in the queue add no decoding to a poll.

Checks (optional for a backend): `max_attempts` is at least 1; `phase_name` is present exactly when `phase_state` is `in_phase`.

## Child tables

Each child row belongs to one item, through `item_id`. `runkon_queue_parks`, `runkon_queue_after`, `runkon_queue_claims` and `runkon_queue_base_conflicts` hold zero or one row per item; `runkon_queue_attempts` and `runkon_queue_send_backs` hold zero or more, ordered by `ordinal`.

`item_id` references `runkon_queue_items.id`, and the SQLite DDL declares `ON DELETE CASCADE`. The store doesn't rely on it: `remove` and `remove_unchanged` delete an item's child rows themselves before the item's row, because a host's shared connection may run with foreign keys off. A backend may enforce the reference or not.

### `runkon_queue_parks`

Why an item is parked and what a person may do. A row exists exactly while the item is parked.

| Column | Type | Meaning |
|---|---|---|
| `item_id` | id | The item. |
| `reason_kind` | text | The `reason` tag of `reason`: `failed`, `needs_person`, `attempts_exhausted`, `after_ended`, `held` or `run_died`, and any reason a later build adds. Written from `reason`, for queries; never read back. |
| `reason` | JSON | The whole `ParkReason`. |
| `options` | JSON | An array of `RetryOption`s, the recommended first. Never empty. |
| `since` | timestamp | When the item was parked. |
| `being_fixed` | JSON, nullable | A `BeingFixed` mark: someone is fixing the cause, until it runs out. |

Primary key: `item_id`.

### `runkon_queue_after`

An item's `after` hold: it waits until another item is done.

| Column | Type | Meaning |
|---|---|---|
| `item_id` | id | The item that waits. |
| `after_item_id` | id | The item it waits for. |
| `then_option` | JSON, nullable | What to do when the other item is done: the `RetryOption` a person chose with the hold. Missing to carry on where the item is. |
| `since` | timestamp | When the hold was set. |
| `phase` | text, nullable | The phase the hold keeps back (`After::phase`): the item runs its earlier phases and waits before this one. Missing for a hold on whichever phase the item starts next. Came with version 12. |

Primary key: `item_id`.

Index: `after_item_id`, to find the items that wait on a given item.

`after_item_id` is deliberately not a reference to `runkon_queue_items`: the other item may be removed, and the hold then ends with `AfterEnd::OtherLeft` rather than the row going away.

### `runkon_queue_claims`

An item's current claim.

| Column | Type | Meaning |
|---|---|---|
| `item_id` | id | The item. |
| `claimant_kind` | enum | `person` or `agent`. |
| `claimant_id` | text | The claimant's id, in the host's terms. |
| `token` | id | Made on every grant. Fences `renew_claim`, `attach_run` and `end_claim` with `generation`. |
| `generation` | integer | The item's `claim_generation` at the grant (its previous value plus one). |
| `lease_until` | timestamp | The lease holds until this time, inclusive. |
| `since` | timestamp | When the claim was granted. |
| `run_id` | text, nullable | The run started under the claim, once `attach_run` records it. |

Primary key: `item_id`, so an item has at most one claimant.

Unique: `token`.

Index: `lease_until`, for `reap_expired_claims`, which finds the claims whose `lease_until` is before `now`.

### `runkon_queue_attempts`

The claims that failed or expired since the item was enqueued or a person last retried it.

| Column | Type | Meaning |
|---|---|---|
| `item_id` | id | The item. |
| `ordinal` | integer | The attempt's place, from 0, oldest first. |
| `claimant_kind` | enum | `person` or `agent`. |
| `claimant_id` | text | Who held the claim. |
| `run_id` | text, nullable | The run started under the claim, if one was attached. |
| `started` | timestamp | When the claim was granted. |
| `ended` | timestamp | When it failed or was found expired. |
| `end_kind` | enum | `failed` or `expired`. |
| `why` | text, nullable | Why it failed: present exactly when `end_kind` is `failed`. |

Primary key: `(item_id, ordinal)`.

### `runkon_queue_base_conflicts`

An item's base conflict: the host found that merging the new base into the item's work conflicts, and its merge resolves it at the item's turn (`QueueItem::base_conflict`). A row exists exactly while the item has the mark. The host sets and clears it and writes it with `update`; no other store method changes it, and a reposition or a claim keeps it. It came with schema version 10.

| Column | Type | Meaning |
|---|---|---|
| `item_id` | id | The item. |
| `files` | JSON | An array of the conflicting files, as text, in the host's order. |
| `since` | timestamp | When the host found the conflict. |

Primary key: `item_id`.

### `runkon_queue_send_backs`

Every time the item was sent back to an earlier phase, with why (`QueueItem::send_backs`): by the runner, when the host answers a run's ending with `RunVerdict::SendBack`, or by the host, with `QueueItem::send_back` on a waiting item written with `update`. The rows are kept as history for as long as the item is stored; a person's retry sets `counted` to 0 on each of them rather than deleting them. A reposition, a claim, its end and a reaped claim keep them. It came with schema version 13.

| Column | Type | Meaning |
|---|---|---|
| `item_id` | id | The item. |
| `ordinal` | integer | The record's place, from 0, oldest first. |
| `from_phase` | text | The phase the item was in. |
| `to_phase` | text | The earlier phase it was sent back to. |
| `run_id` | text, nullable | The run that sent it back; missing for an item the host sent back while it waited. Not a reference: the run tables are another crate's. |
| `at` | timestamp | When it was sent back. |
| `kind` | text | The host's short label for why, such as `base_moved`. Never empty. |
| `text` | text | What happened, for people and agents. Never empty. |
| `details` | JSON, nullable | The host's own JSON, stored and handed back unread. Missing when the host gave none (`null`). |
| `start` | enum | `continue` or `fresh`: whether the phase goes on from the work that is there or starts fresh. The queue only hands it on. |
| `counted` | integer | 1 while the record counts towards the phase's `max_send_backs` and the pass on which remembered results aren't reused; 0 after a person's retry. |

Primary key: `(item_id, ordinal)`.

## `runkon_queue_results`

How a remembered phase last ended for a subject, reused while the input's fingerprint stays the same. At most one row per subject and phase; `remember` replaces it whole. It came with schema version 4.

| Column | Type | Meaning |
|---|---|---|
| `subject` | text | The host's lasting name for what an item works on (`QueueHost::subject`): a ticket or document id, or the item's id by default. |
| `phase` | text | The phase's name. |
| `fingerprint` | text | The input's fingerprint when the phase's run started (`QueueHost::fingerprint`). Opaque to the store. |
| `outcome_kind` | text | The `outcome` tag of `outcome`: `advance` or `park`, and any outcome a later build adds. Written from `outcome`, for queries; never read back. |
| `outcome` | JSON | The whole `RememberedOutcome`. |
| `run_id` | text, nullable | The run that ended so. Missing for an answer the host brought from elsewhere. Not a reference: the run tables are another crate's. |
| `recorded_at` | timestamp | When the result was recorded, from the caller. |

Primary key: `(subject, phase)`. `forget` deletes by `subject` alone. `remembered_many` reads the rows of many subjects for one phase in one query, whatever the number of subjects. A row it can't read is an error for that subject only and must not fail the others.

The table refers to no item, on purpose: a result outlives the item it came from, so `remove` and `remove_unchanged` never touch it.

## JSON shapes

The JSON columns hold the serde form of the crate's types, so their rustdoc (on docs.rs) is the full shape. In short:

- Times inside JSON are RFC 3339 strings in UTC (for example `"2031-01-01T00:00:00.000001Z"`).
- `PhaseState` is an object tagged by `state`: `{"state": "pending"}`, `{"state": "in_phase", "name": …, "step": …, "run_id": …, "resume": …, "memo": …}` or `{"state": "done", "closed_by_person": …, "at": …}`. Its `step` is tagged by `kind`: `waiting`, `running`, `gated` (with an optional `gate`) or `done`. `memo` is there only when the phase has something to keep: `{"fingerprint": …, "forced": …, "parked": …, "starts": …, "gate_pool": …}`. The first three are about a remembered phase: the fingerprint its run saw at its start, whether a person's retry forced the phase, and whether the item's park is a remembered answer. `starts` is there for any phase whose run had a failed start or was started again, until an engine takes the run: `{"failed": …, "settled": …, "at": …}`, how many of its starts failed, whether the last one is already accounted for, and when it was made. `gate_pool` is the key of the pool in which the phase's run gives the item's place back while it waits at a gate for a person; it is left out when the run keeps its place. Rows written before version 4 have no `memo`, and `starts` and `gate_pool` came later with no schema change.
- `ItemRef` is `{"item": "<id>"}` or `{"external": {"kind": …, "id": …}}`.
- `ParkReason` is tagged by `reason`; `RetryOption` by `option` (`resume_from`, `run_phase_again`, `start_over`, `close_as_done`). An `attempts_exhausted` reason lists the attempts, each `{"claimant": {"kind": …, "id": …}, "run_id": …, "started": …, "ended": …, "end": {"end": "failed", "why": …}}` or with `"end": {"end": "expired"}`. An `after_ended` reason is `{"reason": "after_ended", "item": …, "end": …, "other_reason": …}`, with `end` one of `other_failed`, `other_left` and `other_needs_person`. `other_reason` is the other item's whole `ParkReason` as it was when the hold ended (the Rust field is `reason`, which is taken here by the tag), so it nests when that item was itself parked as `after_ended`. It is left out when the other item left the queue, and rows written before it existed don't have it; it came with no schema change.
- `RememberedOutcome` is tagged by `outcome`: `{"outcome": "advance", "note": …}`, with `note` left out when there is none, or `{"outcome": "park", "kind": …, "reason": …}`.
- `BeingFixed` is `{"note": …, "by": …, "since": …, "until": …}`.
- A send-back's `details` is whatever JSON the host gave (`SendBackReason::details`).

A backend stores these documents as the crate gives them. It needn't understand them.

## Runner tables

These five tables belong to `runkon_queue::RunnerStore`, which the runner (`runkon_queue::Runner`) uses and a host that only uses the queue core needn't implement. The first two came with schema version 2, `runkon_queue_runner_pause` with version 3, `runkon_queue_gate_deaths` with version 5, and `runkon_queue_hold_log` with version 11; version 8 added the column `start_holds`. A backend implements `RunnerStore` on them and checks it with `runkon_test_support::runner_store_conformance!`. Each `RunnerStore` method is one atomic step, like a `QueueStore` method.

### `runkon_queue_runner`

The one runner allowed per database: its lease, its stop flag, its pool holds, the items whose start the host holds, and what was asked of it. The table holds at most one row, keyed `id = 'runner'`. A row stays after its runner stops, so `RunnerStore::runner` can report the last runner.

| Column | Type | Meaning |
|---|---|---|
| `id` | text | Always `runner`. Primary key. |
| `runner_id` | id | The runner that holds or last held the lease. |
| `label` | text | The host's label for it (for example a host name and process id), for messages naming the live runner. |
| `token` | id | The lease token, fresh each time the lease is acquired. Every heartbeat and release is fenced on `token` and `generation`. |
| `generation` | integer | Bumped each time a runner acquires the lease. |
| `started_at` | timestamp | When this runner acquired the lease. |
| `heartbeat_at` | timestamp | Its last heartbeat. |
| `lease_until` | timestamp | When its lease runs out. A runner is live while `stopped_at` is null and `lease_until` is after `now`; another runner may take over once it isn't. |
| `stopped_at` | timestamp, nullable | When the runner released the lease. |
| `stop_requested` | boolean (integer 0 or 1) | Set by `request_stop` from any process; the runner sees it at its next heartbeat and stops. Cleared on release, on acquire, and by `cancel_stop` while `stop_delivered` is 0. |
| `holds` | JSON | An array of `PoolHold`s, `{"pool": …, "until": …, "reason": …}`: the pools whose grants the runner holds after a refused admission, written with each heartbeat so another process (a status command) can show why a pool waits. A runner starts with none and asks admission again. |
| `stop_delivered` | boolean (integer 0 or 1), default 0 | Set by the first heartbeat that reports `stop_requested`, in the same step: the runner acts on the stop, and `cancel_stop` no longer withdraws it. Cleared on release and on acquire. Came with version 6. |
| `drop_holds_requested` | boolean (integer 0 or 1), default 0 | Set by `drop_holds` from any process. The next heartbeat writes an empty `holds`, reports the request to the runner and clears this, in one step. Cleared on release and on acquire too. Came with version 6. |
| `start_holds` | JSON, default `[]` | An array of `StartHold`s, `{"item": …, "phase": …, "reason": …}`, in item order: the items whose start the host holds (`QueueHost::may_start`), so another process can show why each waits. Each heartbeat reports the whole list. It can name every item of a long queue and seldom changes, so write it only when it differs from the stored list, comparing the two inside the heartbeat's atomic step. The runner shortens each reason to 500 characters. Emptied on release and on acquire, and left alone by `drop_holds`. A runner that crashed leaves its list until another takes over, so a reader counts it only while the runner is live (`RunnerRecord::start_holds_at`). Came with version 8. |

### `runkon_queue_run_resumes`

How many resumes of a run the runner found dead (its process gone, its lease run out) count towards the cap. A resume after a death at a gate for a person is left out while it is in `runkon_queue_gate_deaths`, and for good once the run is back at a gate. The count survives a runner restart, so the cap (`RunnerConfig::max_resumes`) holds across restarts, including for runs started outside the queue. A row is keyed by the root run of a run tree. The runner deletes it when a queue item's phase run completes; a run outside the queue keeps its row, which a host may clear with `clear_resumes`.

| Column | Type | Meaning |
|---|---|---|
| `run_id` | text | The run's id in the runkon-flow run store. Primary key. Not a reference: the run tables are another crate's. |
| `resumes` | integer | Resumes counted so far. Never negative. |
| `last_resumed_at` | timestamp | When the latest was counted. |

### `runkon_queue_gate_deaths`

The run trees that died while they waited at a gate for a person, so the resume after it isn't counted unless it fails to bring the tree back to a gate. It is kept in the store because marking a dead run `needs_resume` clears its wait, and another runner may take over before the resume. A row is keyed by the root run of a run tree. `set_gate_death` writes or deletes it without touching the count; `record_resume` and `clear_resumes` delete it in the same atomic step that changes the count.

| Column | Type | Meaning |
|---|---|---|
| `run_id` | text | The root run's id in the runkon-flow run store. Primary key. Not a reference, as in `runkon_queue_run_resumes`. |
| `state` | enum | `waiting`: it died at the gate and hasn't been resumed since. `resumed`: it was resumed without counting it, and hasn't been seen back at a gate yet. |
| `recorded_at` | timestamp | When the state was stored. |

### `runkon_queue_runner_pause`

The runner's pause, set by `RunnerStore::set_paused` from any process: the runner starts nothing new (except what `allow` permits) but keeps polling. It is kept apart from `runkon_queue_runner` so it can be set with no runner row, and so acquiring or releasing the lease never touches it: it survives a runner restart. The table holds at most one row, keyed `id = 'pause'`; clearing the pause deletes the row. A pause whose `until` has passed counts as cleared, though its row stays until the next `set_paused`. Every `RunnerRecord` a backend returns carries the pause in `paused`.

| Column | Type | Meaning |
|---|---|---|
| `id` | text | Always `pause`. Primary key. |
| `reason` | text | Why, in the host's words. Never empty. |
| `since` | timestamp | When it was set. |
| `until` | timestamp, nullable | When it lifts by itself; null holds until cleared. Always after the `now` it was set at. |
| `allow` | text | What may still start: `nothing`, or `finish_phases` (phases marked finishing). |
| `allow_started_runs` | boolean (integer 0 or 1), default 0 | Whether suspended runs that already started may be granted places and resume. With `allow` it gives the four `PauseAllow` values: 0 is `Nothing` or `FinishPhases`, 1 is `StartedRuns` or `StartedRunsAndFinishPhases`. Came with version 6. |

### `runkon_queue_hold_log`

When the runner held each pool: one row per stretch of time a pool was in the runner's `holds`, from the heartbeat that first stored a hold on it to the one that stopped storing it. `holds` itself is overwritten at each heartbeat; this keeps the history, so a reader of run history can tell a run's wait for a usage limit (its pool wait while the pool was held) from a wait for a place. Read with `RunnerStore::hold_log(pool, since, until)`, which gives a pool's rows that overlap `[since, until)`, by `since`. Came with version 11.

| Column | Type | Meaning |
|---|---|---|
| `id` | id | Primary key, a ULID the crate makes. |
| `pool` | text | The pool's key. |
| `reason` | text | The hold's reason, as of the heartbeat that opened the row. |
| `since` | timestamp | The `now` of the heartbeat that first stored a hold on the pool. |
| `ended_at` | timestamp, nullable | The `now` of the write that ended it; null while the pool is held. |

Indexes: `(pool, since)`, for `hold_log`, and `(ended_at, pool)` over the rows where `ended_at` is null, to find the open entries without reading the whole log (version 14).

Rows are written in the same atomic step as the runner's own writes, from their `now`:

- A heartbeat compares the holds it stores with the stored ones, by pool. A pool that entered gets a row (unless it has an open one); a pool that left has its open row closed. A pool still held keeps its row, also when its reason changed, so unchanged holds write nothing.
- The heartbeat after `drop_holds` stores no holds, so it closes every row.
- `release_runner`, and `acquire_runner` when it takes over from a runner whose lease ran out, close every open row.

`RunnerStore::records_hold_log` says whether a store keeps the log: `false` by default, `true` for both built-in stores (for SQLite, once migrated to version 11; until then the runner's writes log nothing). Both methods have defaults, so a host's own `RunnerStore` compiles unchanged.

## The wake counter

The queue store raises the database's wake counter, `runkon_wake` (described in `storage/pool-tables.md`), in the same transaction as each write that can let an item start, and only when the write changed a row:

- `enqueue` and `enqueue_at`, when an item was stored or moved;
- `reposition`, when an item moved;
- `update`, when it clears a park, clears or changes an `after` hold, reopens a done item, or changes the item's dependencies or position;
- `remove` and `remove_unchanged`, when an item was removed (an `after` hold on it can end);
- `set_paused`, when a pause is set, replaced or cleared;
- `drop_holds`, when it asked the runner to drop its holds.

The heartbeat, `claim`, `renew_claim`, `attach_run`, `end_claim`, `reap_expired_claims`, `remember` and the resume counts don't raise it. Version 9's migration creates the table, if missing.

## `runkon_queue_schema_versions`

One row per schema migration applied to the store.

| Column | Type | Meaning |
|---|---|---|
| `version` | integer | Primary key. |
| `description` | text | |
| `applied_at` | timestamp | Written by the crate from the wall clock when the migration is recorded. Informational: no contract compares it. |

The store's queue schema version is the highest `version`. Version 1 is the item tables; version 2 adds the runner tables, and `migrate` on a version-1 database adds them without touching its items; version 3 adds `runkon_queue_runner_pause`, version 4 adds `runkon_queue_results`, version 5 adds `runkon_queue_gate_deaths`, version 6 adds the columns `stop_delivered` and `drop_holds_requested` to `runkon_queue_runner` and `allow_started_runs` to `runkon_queue_runner_pause`, version 7 adds the column `unique_key` to `runkon_queue_items`, with its unique index, version 8 adds the column `start_holds` to `runkon_queue_runner`, version 9 adds `runkon_wake`, the wake counter shared with the pool and workflow tables, version 10 adds `runkon_queue_base_conflicts`, version 11 adds `runkon_queue_hold_log` with its index, version 12 adds the column `phase` to `runkon_queue_after`, version 13 adds `runkon_queue_send_backs`, and version 14 adds the partial index on the hold log's open entries; `migrate` on an older database adds each table, column and index without losing a row. The defaults of version 6's columns leave a stored runner and pause with their meaning, and items stored before version 7 have no key until the host sets one with `update`. A runner stored before version 8 has no start holds until its next heartbeat, items stored before version 10 have no base conflict, `after` holds stored before version 12 have no phase, and items stored before version 13 have no send-backs. The index needs its column, so a migration adds the column first. This build expects `runkon_queue::QUEUE_SCHEMA_VERSION`. `SchemaStore::schema_version` reports both, with no stored version when the table is missing. Opening a store refuses a stored version newer than the build's, and never migrates. `SchemaStore::migrate` is explicit, run by the host at startup, and idempotent; it refuses a newer schema and changes nothing. A backend with no persisted schema (the in-memory store) reports the expected version as stored, and its `migrate` does nothing.

These tables are versioned apart from runkon-flow's (`runkon_flow_schema_versions`) and runkon-pool's (`runkon_pool_schema_versions`), so the three crates migrate independently. A host may keep all three in one database and share one connection between their stores; no queue store method joins a transaction of another store.
