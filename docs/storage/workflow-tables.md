# runkon-flow workflow tables

This describes the data a runkon-flow workflow store keeps, without any one database's syntax. A backend for another database (Postgres, a hosted store) writes its own schema from this page, implements the store traits in `runkon_flow::traits::persistence` (`RunStore`, `StepStore`, `FanOutStore`, `LeaseStore`, `GateDecisionStore`) and `runkon_flow::traits::schema::SchemaStore`, and is done when `runkon_test_support::flow_store_conformance!` passes against it. The SQLite backend's DDL (`CANONICAL_SCHEMA_DDL` in `runkon-flow/src/persistence_sqlite.rs`) is one rendering of these tables.

`runkon-test-support` is not published to crates.io. To run the suite, depend on it from the runkon repository, at the tag of the runkon-flow release you use, along with the `chrono` and `ulid` crates that the macro's expansion names:

```toml
[dev-dependencies]
runkon-test-support = { git = "https://github.com/runkon/runkon", tag = "runkon-flow-v<version>" }
chrono = "0.4"
ulid = "1"
```

The guarantees every backend gives (atomic methods, compare-and-set on owner token and generation, idempotent calls, times from the caller, crate-made ids) are in the *Backend contract* section of `runkon_flow::traits::persistence`.

## Logical types

| Type | Meaning |
|---|---|
| id | Text. A ULID (26 characters) made by the crate, never by the database: no sequences, auto-increment or row ids. |
| timestamp | A UTC time. The crate writes it from the caller's `now` on every insert and update, so no column needs a time default, and a backend never fills one from its own clock. The SQLite backend stores RFC 3339 text, and `lease_until` as `YYYY-MM-DD HH:MM:SS`. |
| text | Free text. |
| integer | A 64-bit signed integer. |
| real | A 64-bit floating-point number. |
| boolean | True or false (SQLite: `0`/`1`). |
| json | Text holding JSON in the shape given. |
| enum | Text from a fixed set of values, given per column. A backend may enforce the set (SQLite uses a `CHECK`). |

"Null" below means the column may be empty. A default is the value a row has when the crate doesn't name the column on insert.

## What a host may add

A host that keeps these tables in its own database may keep things of its own in them, and runkon-flow's migrations keep them. This holds for `create_canonical_schema` and `SchemaStore::migrate` on the SQLite store, and is what a backend for another database promises its hosts:

- A host may add columns (nullable, or with a default), indexes and triggers to these tables. It adds no `CHECK` on runkon-flow's columns, and doesn't change or drop them.
- Host columns should start with a prefix of the host's own (`myhost_…`, say), so that a later runkon-flow column can't have the same name.
- runkon-flow adds columns, tables and indexes, or rebuilds a table in place from its stored text (the SQLite store does this to widen an older `CHECK` of its own). A rebuild keeps the rows, the host's columns, indexes and triggers. runkon-flow never drops a column it doesn't know.
- `migrate` runs outside a transaction, before the host's own later migrations of these tables.

**A `CHECK` that would refuse a value runkon-flow writes is an error.** Before it writes anything, the SQLite store reads the stored `CREATE` text of `workflow_runs` and `workflow_run_steps`, widens runkon-flow's own older `CHECK` texts as versions 2 and 3 do, and compares the values each `CHECK` on `workflow_runs.status`, `workflow_run_steps.status` and `workflow_run_steps.role` allows with the values listed for that column below.

- Accepted: a `CHECK` that allows more values than runkon-flow's, lists them in another order or with other whitespace, case or comments, and a column with no `CHECK`. A `CHECK` on a host column is the host's own and isn't compared.
- Refused: a `CHECK` that lacks a value runkon-flow writes. The error, `EngineError::Persistence`, names the table, the column and the missing values.
- Refused: a `CHECK` on one of these columns that isn't a plain `column IN ('a', 'b', …)` list (`length(role) > 0`, `status IN (…) OR status IS NULL`, `NOT IN`). The error gives the `CHECK`'s text.

On an error nothing is written: no table, no column, and no version that wasn't recorded before. To fix it, widen the `CHECK` in the host's own migration to admit the values below (or drop it), then migrate again.

## `workflow_runs`

One row per workflow run, child runs included.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `id` | id | no | | Primary key. |
| `workflow_name` | text | no | | The workflow's name. |
| `parent_run_id` | text | yes | | The host's id for what started the run (not a reference to another workflow run). |
| `status` | enum | no | `pending` | `pending`, `running`, `completed`, `failed`, `cancelled`, `waiting`, `needs_resume`, `cancelling`, `stopped` (`WorkflowRunStatus`). |
| `dry_run` | boolean | no | false | |
| `trigger` | text | no | empty | What started the run. |
| `started_at` | timestamp | no | | Set by `create_run` from its `now`. |
| `ended_at` | timestamp | yes | | Set from `now` by a status write that applies a terminal status, and by `cancel_ended_run`, which turns a `failed` or `stopped` run no engine holds `cancelled` with its `error`; cleared by `reopen_ended_run`. |
| `result_summary` | text | yes | | |
| `definition_snapshot` | text | yes | | The workflow definition the run was started from. |
| `inputs` | json | yes | | An object of string inputs. Written by hosts. |
| `parent_workflow_run_id` | id | yes | | The parent workflow run of a child run, in the same store. Waits propagate to ancestors along it. |
| `iteration` | integer | no | 0 | |
| `blocked_on` | json | yes | | What a `waiting` run waits on: the serialized `WaitingOn` (`Person` or `Automatic` gate wait, `Resource` pool wait, or `Paused` for a paused tree, each with its `run_id` and `since`, and a gate wait with the `step_id` of the gate's step row). Empty unless the run is `waiting`. |
| `total_duration_ms` | integer | yes | | Written by hosts. |
| `error` | text | yes | | |
| `dismissed` | boolean | no | false | Written by hosts. |
| `workflow_title` | text | yes | | Taken from the definition snapshot on create. |
| `owner_token` | text | yes | | The engine holding the run's lease. |
| `lease_until` | timestamp | yes | | When the lease expires. Must be orderable against the backend's encoding of a caller's `now`, since `acquire_lease` compares the two. |
| `generation` | integer | no | 0 | Bumped each time the lease changes owner. Fences step and run writes. |
| `pause_requested_by` | text | yes | | Who asked for a pause of the run's tree (`RunStore::request_pause`), on the root run only. Set from the request until the resume (`clear_pause_request`) or until the run ends: a terminal status write clears all three pause columns. |
| `pause_reason` | text | yes | | Why, when they said. |
| `pause_requested_at` | timestamp | yes | | When the pause was asked. A run with a request whose `blocked_on` isn't a `Paused` wait hasn't paused yet. |

Indexes:

- `status`: listing active runs (`list_active_runs`) and finding runs to recover.
- `parent_workflow_run_id`: walking to a run's children for the ancestor-wait recompute, and finding a child run.
- `(workflow_name, id)`: `list_runs` with a workflow name, in id order.
- `(parent_workflow_run_id, id)`: `list_runs` for roots only (an empty parent) or for the children of one run, in id order.
- `(status, id)`: `list_runs` with statuses, in id order. Several statuses are read one at a time, each up to the limit, and merged, so a page doesn't read every matching run.

`RunFilter::input_equals` is matched on the `inputs` JSON of each run the other filters leave (`json_each`), with no index of its own: a rare input value still reads the runs between its matches, so a reader bounds the scan with `RunFilter::created_since`. A run with malformed `inputs` doesn't match. `created_since` is `id >= ?` on the run id (a ULID, which carries the creation time): a range read of the primary key that never touches runs before the window.

The primary key on `id` serves `list_runs` with no other filter: it reads the newest ids first and stops at the limit, and with a cursor it starts at the cursor.

### Listing runs

`RunStore::list_runs(filter, after, limit)` lists every run the filter matches, ended ones included, in descending order of `id`. Ids are ULIDs the crate makes from the real clock, so runs made in the same millisecond keep a fixed order, set by the random part of their ids; this order can differ from `started_at`, which comes from the caller's `now`. The cursor is a run id: the next page is the runs with `id < after`, so the last id of a full page reads the next one, and a run created later never shows twice or pushes an older run off a page. A limit of 0 or above `LIST_RUNS_LIMIT` (500), or a cursor that isn't a ULID, is refused.

The filter holds statuses (any, when empty), an exact workflow name, roots only or the children of one run (by `parent_workflow_run_id`), and whether dismissed runs count: runs with `dismissed` set are left out unless the filter asks for them. A list leaves `definition_snapshot` out of each row and returns whether the run has one instead; `get_run` reads it.

A backend for another database needs an index for each filter, ordered by `id`, as the ones above are, so a page of a filtered list doesn't read the whole table.

Each listed run also carries its own usage totals (`RunSummary::cost_usd`, `input_tokens`, `output_tokens`, `cache_read_tokens` and `cache_write_tokens`): the sums of its `workflow_step_usage` rows, its child runs' not included. A run with no rows has none (null, not 0). They are read for the whole page at once, not once per run: the SQLite backend joins the page to one grouped read of `workflow_step_usage` restricted to the page's ids, which uses the table's `run_id` index, and a backend for another database needs that index too.

## `workflow_run_steps`

One row per step attempt of a run.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `id` | id | no | | Primary key. |
| `workflow_run_id` | id | no | | References `workflow_runs.id`. |
| `step_name` | text | no | empty | |
| `role` | enum | no | `agent` | `actor`, `reviewer`, `gate`, `workflow`, `script`, `foreach`, `agent`, `loop`. |
| `can_commit` | boolean | no | false | |
| `condition_expr` | text | yes | | |
| `status` | enum | no | `pending` | `pending`, `running`, `completed`, `failed`, `skipped`, `waiting`, `timed_out`, `stopped` (`WorkflowStepStatus`). |
| `child_run_id` | id | yes | | The child workflow run a step started. |
| `position` | integer | no | 0 | Order within the run. |
| `started_at` | timestamp | yes | | Set from `now` when the step is inserted running or updated to `running` or `waiting`. |
| `ended_at` | timestamp | yes | | Set from `now` by a terminal update, a gate answer, or a cancel that settles a waiting step. |
| `result_text` | text | yes | | |
| `condition_met` | boolean | yes | | |
| `iteration` | integer | no | 0 | |
| `parallel_group_id` | text | yes | | |
| `context_out` | text | yes | | |
| `markers_out` | text | yes | | |
| `retry_count` | integer | no | 0 | |
| `gate_type` | text | yes | | The gate's kind, for gate steps only. |
| `gate_prompt` | text | yes | | |
| `gate_timeout` | text | yes | | `"{seconds}s"`, or `NULL` on a gate step with no time limit (`timeout = none`). |
| `gate_approved_by` | text | yes | | Who approved or rejected the gate. `approve_gate` and `reject_gate` write it only to a row of the named run with a `gate_type` whose status is `waiting`, in the same statement. |
| `gate_approved_at` | timestamp | yes | | Set from `now` by `approve_gate` only; a gate is approved exactly when this is set. |
| `gate_feedback` | text | yes | | |
| `structured_output` | text | yes | | |
| `output_file` | text | yes | | For a script step, its log path: recorded when the attempt starts, cleared by `set_step_progress` when the attempt ends with nothing to log. |
| `gate_options` | json | yes | | An array of `{"value", "label"}` objects. |
| `gate_selections` | json | yes | | An array of the selected option values. |
| `fan_out_total` | integer | yes | | |
| `fan_out_completed` | integer | yes | | Read as 0 when empty. |
| `fan_out_failed` | integer | yes | | Read as 0 when empty. |
| `fan_out_skipped` | integer | yes | | Read as 0 when empty. |
| `step_error` | text | yes | | |
| `progress` | json | yes | | A script step's newest progress, `{"doing", "done"?, "total"?}` (`StepProgress`). Written by `set_step_progress` while the step runs; cleared by an update to `running` or `waiting`, kept by a terminal update. A value that doesn't parse reads as none. Added in schema version 4. |
| `last_output_at` | timestamp | yes | | When a script step last printed anything, RFC 3339. Written and cleared with `progress`. Added in schema version 4. |
| `script_file` | text | yes | | The file a script step's attempt ran: the canonical path of a file found through the lookup, or the worktree path of a `run` found in the worktree as written. `NULL` for other steps and for a shell command. Written at insert from `NewStep::script`. Added in schema version 6. |
| `script_layer` | text | yes | | The layer `script_file` was found in: `worktree`, `repo` or `fallback:<i>` (the index of the fallback root). Written with `script_file`. Added in schema version 6. |
| `failure_cause` | json | yes | | Why a failed attempt failed, when the failure has a cause of its own (`StepFailureCause`), such as `{"kind":"turn_limit","turns":40,"limit":40}` for an agent stopped at its turn limit. Written as it is by a terminal update (`StepUpdate::failure_cause`, so an update without one clears it); cleared by an update to `running` or `waiting` and by `bulk_recover_steps`. A value that doesn't parse, or a cause the build doesn't know, reads as none. Added in schema version 11. |
| `script_wait` | json | yes | | What a running script step says it waits for (`ScriptWait`): `{"kind":"person","message","since_at"}`, or `{"kind":"quiet","message","since_at","until"}` with `until` `null` when the script doesn't know it. Written by `set_step_progress` while the step runs; cleared by an update to `running` or `waiting`, by a terminal update and by `bulk_recover_steps`, so a step that ended has none. A value that doesn't parse, or a kind the build doesn't know, reads as none. Added in schema version 12. |
| `progress_at` | timestamp | yes | | When a script step's `progress` last changed, RFC 3339, by the engine's clock: it moves only when `doing`, `done` or `total` differs from the progress before, from a progress line or a progress event, and never takes an event's own `at`. `NULL` for a script that reported no progress and for other steps. Written by `set_step_progress` with `progress`; cleared by an update to `running` or `waiting`, kept by a terminal update. A row from before version 13 has none. Added in schema version 13. |

`set_step_progress` writes `output_file`, `progress`, `progress_at`, `last_output_at` and `script_wait` together, replacing all five (a `NULL` clears a column), fenced by the run's generation, and only on a row whose `status` is `running`; on any other row it writes nothing and succeeds. See [`../script-steps.md`](../script-steps.md).

Indexes:

- `workflow_run_id`: a run's steps (`get_steps`), and the steps a cancel settles.
- `(status, gate_type)`: finding waiting gate steps.
- `child_run_id`: the step that started a given child run.

## `workflow_run_step_fan_out_items`

One row per item a `foreach` step dispatches.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `id` | id | no | | Primary key. |
| `step_run_id` | id | no | | References `workflow_run_steps.id`. |
| `item_type` | text | no | | |
| `item_id` | text | no | | |
| `item_ref` | text | no | empty | |
| `child_run_id` | id | yes | | The child run dispatched for the item. |
| `status` | enum | no | `pending` | `pending`, `running`, `completed`, `failed`, `skipped` (`FanOutItemStatus`). |
| `dispatched_at` | timestamp | yes | | Set from `now` when the item starts running. |
| `completed_at` | timestamp | yes | | Set from `now` when the item reaches a terminal status. |
| `context` | json | yes | | An object of string values. |

Uniqueness: `(step_run_id, item_type, item_id)`. Inserting an item that already exists writes nothing, which makes `insert_fan_out_item` idempotent.

Index: `(step_run_id, status)`, for a step's items, optionally by status (`get_fan_out_items`).

## `workflow_step_usage`

One row per agent step attempt that completed with a token or cost metric: what the attempt used, as its executor reported it. Added in schema version 8.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `id` | id | no | | Primary key. |
| `run_id` | id | no | | References `workflow_runs.id` with `ON DELETE CASCADE`: deleting a run deletes its usage rows, so a host that deletes runs needn't clear them first. A write for a run that doesn't exist is refused. |
| `step_id` | id | no | | The `workflow_run_steps.id` of the attempt's step row. Not a foreign key. |
| `attempt` | integer | no | | The attempt, counted from 0. |
| `model` | text | yes | | The model the step asked for: the workflow's override, or else the agent's own `model:`. Not a model a runtime reported back. Null when neither names one. |
| `input_tokens` | integer | yes | | |
| `output_tokens` | integer | yes | | |
| `cache_read_tokens` | integer | yes | | |
| `cache_write_tokens` | integer | yes | | Tokens written to the prompt cache. |
| `cost_usd` | real | yes | | The cost in US dollars, as the executor priced it. Null when the executor reports tokens but no price: runkon keeps no price table. |
| `recorded_at` | timestamp | no | | Set from the caller's `now` when the row is written. |

Index: `run_id`, for a run's rows (`StepStore::step_usage`), a run tree's sums (`run_usage`), and the totals `list_runs` reads.

When rows are written: the engine writes one after an agent step attempt's terminal update (a `call` agent, an `on_fail` agent, a `parallel` branch), from the executor's metric metadata, when the attempt reports any token or cost value. A failed attempt writes none; a retried step that then completes writes one row, with the number of its completed attempt. Script, gate and `foreach` steps write none, and neither does a `call workflow` step: its child run's own agent steps write theirs in the child run. Usage is reporting data: the write isn't fenced by the lease, and a failed write is logged and never fails the step or the run.

Reading it back: `StepStore::step_usage(run_id)` gives a run's rows in order of `recorded_at`, then `id`. `run_usage(run_id, include_children)` sums a run's rows and, with `include_children`, its descendants' by `parent_workflow_run_id`, walked breadth-first at most 64 levels down; deeper runs are left out with a warning. Each sum is of the non-null values, null when every value is null; a run (or tree) with no rows has no usage at all. The three methods have defaults on `StepStore` (the write does nothing; the reads give nothing), so a host's own store compiles unchanged. `run_usage_many(run_ids, include_children)` does the same for several runs in one pass (the SQLite backend reads the trees' edges a level at a time and each run's usage in chunked `IN` lists), and `get_steps_many(run_ids)` and `RunStore::child_runs(parent_ids)` read the step rows and the direct children of several runs at once; each has a default that calls the single-run method for every id.

A host that runs its own migrations on these tables (`from_shared_connection`) adds the table and its index from `CANONICAL_SCHEMA_DDL`. Until it does, the SQLite store lists runs with no totals, reads no usage, and the engine logs a warning for each usage write it can't make.

## `workflow_run_waits`

One row per wait of a run that isn't a gate: time the run spent waiting for a pool place, on an outside source, or stopped before a resume. A reader of run history takes these out of a run's working time. Gate waits are not recorded here: a gate's own step row holds its times. Added in schema version 9.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `id` | id | no | | Primary key. |
| `run_id` | id | no | | The run that waited. References `workflow_runs.id` with `ON DELETE CASCADE`: deleting a run deletes its wait rows. A write for a run that doesn't exist is refused. |
| `step_id` | id | yes | | The `workflow_run_steps.id` of the step that waited, when its row existed when the wait began. Not a foreign key. Null for pool waits: a step takes its place before its row is written. |
| `kind` | enum | no | | `pool` (waiting for a place in a resource pool), `external` (waiting on an outside source) or `stopped` (the gap between a run's end and its resume). |
| `detail` | text | no | | The pool's key for `pool`, the source for `external`, and the status the run had ended with (`failed` or `stopped`) for `stopped`. |
| `started_at` | timestamp | no | | When the wait began, from the caller's clock: a pool wait's `since`, a gap's old `ended_at`. |
| `ended_at` | timestamp | yes | | When it ended, from the caller's `now`; null while it lasts. |

Index: `run_id`, for the rows of a set of runs (`RunStore::run_waits`).

When rows are written, each in the same transaction as the write it belongs to:

- **Pool waits.** `set_run_waiting` with a `WaitingOn::Resource` wait of the run itself opens a `pool` row from the wait's `since`, unless the run has an open one already. An ancestor that shows the wait of a descendant gets no row. An applied `update_run_status` or `update_run_status_fenced` closes the run's open `pool` rows at its `now`: the resume's `running` write, a cancel, an end. So does an applied `cancel_ended_run`. The engine also records the wait of a step in an `always` block, which waits in-process for its place instead of suspending (`open_run_wait`, then `close_run_wait` however the wait ends), and closes any `pool` row still open when it resumes the run.
- **Resume gaps.** `reopen_ended_run_at`, which `FlowEngine::resume` calls, writes a closed `stopped` row from the run's old `ended_at` to its `now` when it reopens a `failed` or `stopped` run. A completed or cancelled run isn't reopened and gets none. The older `reopen_ended_run` writes no row.
- **External waits.** Written through `open_run_wait` and `close_run_wait`. Nothing in runkon writes them yet; the kind is there for steps that hold an external source.

Waits are reporting data: `open_run_wait` and `close_run_wait` aren't fenced by the lease, and the engine logs a failed write without failing the step or the run. The five methods (`records_waits`, `open_run_wait`, `close_run_wait`, `run_waits`, `reopen_ended_run_at`) have defaults on `RunStore` (no rows, `records_waits() == false`), so a host's own store compiles unchanged.

A host that runs its own migrations on these tables (`from_shared_connection`) adds the table and its index from `CANONICAL_SCHEMA_DDL`. Until it does, the SQLite store reports `records_waits() == false`, reads no waits, refuses `open_run_wait`, and every other write works as before.

## The wake counter

The workflow store raises the database's wake counter, `runkon_wake` (described in `storage/pool-tables.md`), in the same transaction as each write that can let something start, and only when the write changed a row: a terminal status written to a run (it ended), `set_run_waiting` (it suspended or paused), a pause request stored or cleared (`request_pause`, `clear_pause_request`), and a recorded `approve_gate` or `reject_gate`. A host that owns these tables (`from_shared_connection`) or writes run state itself creates the table (`runkon_pool::create_wake_table`) and calls `runkon_pool::raise_wake` in the same transaction as those writes; without it, the queue runner learns of them at its next interval.

## `runkon_flow_schema_versions`

One row per schema migration applied to the store.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `version` | integer | no | | Primary key. |
| `description` | text | no | | |
| `applied_at` | timestamp | no | | Written by the crate when the migration is recorded. Informational: no contract compares it. |

Versions so far:

| Version | Change |
|---|---|
| 1 | The canonical tables. |
| 2 | Widen `workflow_run_steps.role` for the roles the engine writes. |
| 3 | Admit `stopped` in both status columns and `loop` in `workflow_run_steps.role`. |
| 4 | Add the nullable `workflow_run_steps.progress` and `last_output_at` columns. Only columns the table lacks are added; no existing column or row changes. A host that runs its own migrations on these tables adds the two columns itself (`progress TEXT NULL`, `last_output_at TEXT NULL`) before running this build: the SQLite store reads them with every step and writes them while a script step runs. |
| 5 | Add the `workflow_runs` indexes `list_runs` reads by: `(workflow_name, id)`, `(parent_workflow_run_id, id)` and `(status, id)`. Only indexes the table lacks are created (`IF NOT EXISTS`); no column or row changes. |
| 6 | Add the nullable `workflow_run_steps.script_file` and `script_layer` columns. Only columns the table lacks are added; no existing column or row changes. A host that runs its own migrations on these tables adds the two columns itself (`script_file TEXT NULL`, `script_layer TEXT NULL`) before running this build: the SQLite store reads them with every step and writes them when a script step's attempt starts. |
| 7 | Create `runkon_wake`, the wake counter, with its one row at 0, unless the pool or queue migration created it already. |
| 8 | Create `workflow_step_usage` and its `run_id` index (`IF NOT EXISTS`); no existing table, column or row changes. A host that runs its own migrations adds them itself from `CANONICAL_SCHEMA_DDL`. |
| 9 | Create `workflow_run_waits` and its `run_id` index (`IF NOT EXISTS`); no existing table, column or row changes. A host that runs its own migrations adds them itself from `CANONICAL_SCHEMA_DDL`. |
| 10 | Add the nullable `workflow_runs.pause_requested_by`, `pause_reason` and `pause_requested_at` columns with `ALTER TABLE ADD COLUMN`. Only columns the table lacks are added; no existing column, constraint or row changes. A host that runs its own migrations on these tables adds the three columns itself (`TEXT NULL` each, as in `CANONICAL_SCHEMA_DDL`) before running this build: the SQLite store reads them with every run. |
| 11 | Add the nullable `workflow_run_steps.failure_cause` column with `ALTER TABLE ADD COLUMN`, only when the table lacks it; no existing column, constraint or row changes. A host that runs its own migrations on these tables adds it itself (`failure_cause TEXT NULL`, as in `CANONICAL_SCHEMA_DDL`) before running this build: the SQLite store reads it with every step. |
| 12 | Add the nullable `workflow_run_steps.script_wait` column with `ALTER TABLE ADD COLUMN`, only when the table lacks it; no existing column, constraint or row changes. A host that runs its own migrations on these tables adds it itself (`ALTER TABLE workflow_run_steps ADD COLUMN script_wait TEXT;`, as in `CANONICAL_SCHEMA_DDL`) before running this build: the SQLite store reads it with every step and writes it while a script step runs. |
| 13 | Add the nullable `workflow_run_steps.progress_at` column with `ALTER TABLE ADD COLUMN`, only when the table lacks it; no existing column, constraint or row changes, and a row from before has none. A host that runs its own migrations on these tables adds it itself (`ALTER TABLE workflow_run_steps ADD COLUMN progress_at TEXT;`, as in `CANONICAL_SCHEMA_DDL`) before running this build: the SQLite store reads it with every step and writes it while a script step runs. |

The `CHECK` comparison of "What a host may add" is not a version: it runs on every `migrate`, records nothing, and changes nothing in a database runkon-flow made.

The store's schema version is the highest `version`. This build expects `runkon_flow::traits::schema::FLOW_SCHEMA_VERSION`. `SchemaStore::schema_version` reports both, with no stored version when the table is missing. Opening a store refuses a stored version newer than the build's, and never migrates. `SchemaStore::migrate` is explicit, run by the host at startup, and idempotent. A backend with no persisted schema (the in-memory store) reports the expected version as stored, and its `migrate` does nothing.
