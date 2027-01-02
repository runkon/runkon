# Changelog — runkon-flow

## 0.31.0 — Breaking

- **Changed (breaking):** ten functions deprecated since 0.7.1-alpha to 0.25.0-alpha are removed; a host that still calls one gets a compile error and moves to the replacement. Nothing stored changes, and no workflow file has to change.
  - `engine::ResumeContext::step_map`: build a context with `ResumeContext::from_steps`; nothing replaces reading the map.
  - `engine::should_skip`: use `claim_completed_step`.
  - `engine::restore_step` and `engine::restore_completed_step`: use `claim_completed_step` with `restore_step_row`.
  - `engine::restore_call_workflow_step`: use `claim_completed_step` with `restore_call_workflow_step_row`.
  - `dsl::validate_script_steps`, `dsl::make_script_resolver` and `dsl::make_layered_script_resolver`: use `check_script_steps` with `make_layered_script_lookup`, described in `docs/script-steps.md`.
  - `dsl::default_skills_dir`: no replacement; a run doesn't search a skills dir.
  - in runkon-flow-executors, `output::find_flow_output_start`: use `runkon_flow::helpers::find_flow_output_block`.

  A host that restores a step itself changes `if should_skip(&state, "build", 0) { restore_step(&mut state, "build", 0); }` to `if let Some(row) = claim_completed_step(&mut state, "build", 0) { restore_step_row(&mut state, &row, "build", 0); }`. Unlike the removed functions, `claim_completed_step` advances the occurrence counter, so a repeated step is restored from its own row.

## 0.30.0 — Breaking

- **Added:** each attempt of a script step gets a private events file (0600, in a 0700 directory made for the step), named in `RUNKON_EVENTS_FILE` with its format in `RUNKON_EVENTS_FORMAT` (`jsonl-1`, see runkon-events). The engine follows it while the script runs: progress events do what a `<<<PROGRESS>>>` line does (the newest of either wins), and waits become the step's `script_wait`. stdout and stderr stay the log, and `<<<PROGRESS>>>`, `<<<FLOW_OUTPUT>>>` and `FLOW_STOP` work as before. A rejected event never fails the step: the log gets one line that counts them and gives the first reason. The file is rotated at 1 MiB, so a script that writes events without end can't fill the disk, and it is removed when the attempt ends. The two variables are set last, so a step's `env` can't redirect them.
- **Added:** `ScriptWait` (`Person { message, since_at }` or `Quiet { message, since_at, until }`, JSON tagged by `kind`, with an OpenAPI schema under `utoipa`), `WorkflowRunStep::script_wait`, and `EngineEvent::StepWaitChanged { step_name, wait }`, emitted after the wait is written, once per change; `None` comes before the step's `StepCompleted` when a wait was sent. The same wait sent again changes nothing and keeps its `since_at`; progress doesn't end a wait. The wait is written with the progress, at most once per `PROGRESS_INTERVAL`, and a new wait for a person at once.
- **Changed (breaking):** `StepProgressUpdate` has a new field `script_wait: Option<ScriptWait>`, and `WorkflowRunStep` a new field `script_wait`. Add `script_wait: None` to struct literals. A custom `StepStore` stores `StepProgressUpdate::script_wait` in `set_step_progress` by the rules `progress` has (replaced as given, `None` clears it), and clears it on an update to `running` or `waiting` and also on a terminal update and any other write that ends a step row.
- **Changed (breaking):** SQLite schema v12 adds the nullable `workflow_run_steps.script_wait` column with `ALTER TABLE ADD COLUMN`, only when the table lacks it, and `STEP_COLUMNS` and `CANONICAL_SCHEMA_DDL` have it. `SchemaStore::migrate` adds it; a host that runs its own migrations on these tables (`from_shared_connection`) runs `ALTER TABLE workflow_run_steps ADD COLUMN script_wait TEXT;` before running this build.

- **Added:** `RunContext::event_command()`, the executable that scripts call to report events (default `None`), and `NoopRunContext::with_event_command`. When the host gives a command, every attempt of a script step gets its path in `RUNKON_EVENT`, typically the host's own binary calling `runkon_events::command::run`; without one, `RUNKON_EVENT` is unset, even when the engine's own environment has it. A host that gives no command sees no change.
- **Changed:** A step's `env`, the workflow inputs and the env provider can't set `RUNKON_EVENT`, `RUNKON_EVENTS_FILE` or `RUNKON_EVENTS_FORMAT`; the engine skips them, with a warning for `env` and the inputs, and sets its own values last.

- **Added:** `WorkflowRunStep::progress_at`, when a script step's `progress` last changed (RFC 3339, the engine's time). It moves only when `doing`, `done` or `total` differs from the progress before, from a `<<<PROGRESS>>>` line or a progress event; the same progress again leaves it, and an event's own `at` can't move it. A script that only prints moves `last_output_at` and leaves `progress_at`, so a host can tell a stall from a heartbeat. `None` for a script that reported no progress and for other steps; a retry and a resumed step start without it, and an ended step keeps it.
- **Changed (breaking):** `StepProgressUpdate` has a new field `progress_at: Option<DateTime<Utc>>`, and `WorkflowRunStep` a new field `progress_at: Option<String>`. Add `progress_at: None` to struct literals. A custom `StepStore` stores `StepProgressUpdate::progress_at` in `set_step_progress` as RFC 3339, replaced as given like the other four values (`None` clears it), clears it on an update to `running` or `waiting`, and keeps it on a terminal update, as it does `progress`.
- **Changed (breaking):** SQLite schema v13 adds the nullable `workflow_run_steps.progress_at` column with `ALTER TABLE ADD COLUMN`, only when the table lacks it, and `STEP_COLUMNS` and `CANONICAL_SCHEMA_DDL` have it. `SchemaStore::migrate` adds it; a host that runs its own migrations on these tables (`from_shared_connection`) runs `ALTER TABLE workflow_run_steps ADD COLUMN progress_at TEXT;` before running this build.

- **Fixed:** a step whose process was ended by SIGTERM, SIGINT or SIGHUP, or a script that exits 143, 130 or 129, is no longer recorded at once: the engine waits 10 seconds first, so an engine that the same shutdown stops has written nothing, the step stays `running` and the run is resumed from it. An engine still there after the wait records the step as failed, as before, with the signal in its error (`Script 'check' was ended by signal 15 (SIGTERM)`). A cancel, a time limit and a lost lease are still recorded at once. What such a script printed doesn't count, the `FLOW_STOP:` marker included: a script that exits 143, 130 or 129 with the marker now fails (10 seconds later) instead of stopping its run.
- **Added:** `StepFailureCause::Signal { signal }` (JSON `{"kind":"signal","signal":15}`, with an OpenAPI schema under `utoipa`): an agent step whose runtime reports that a signal ended the agent's process without a result is waited for the same way, and a step that failed after the wait has it as its `failure_cause`.
- **Added:** in runkon-flow-executors, `AgentError::Signal { signal }`, mapped from runkon-runtimes' `PollError::Signalled` and turned into `EngineError::StepFailed` with `StepFailureCause::Signal`.

## 0.29.0 — Breaking

- **Changed:** with the `utoipa` feature, the tagged enums are a `oneOf` of named variant schemas with a `discriminator` that maps each tag value to its schema: `WaitingOn` of `WaitingOnPerson`, `WaitingOnAutomatic`, `WaitingOnResource` and `WaitingOnPaused` (on `type`), `StepFailureCause` of `StepFailureCauseTurnLimit` (on `kind`), and `SuspensionKind` of `SuspensionKindPool` and `SuspensionKindPaused` (on `type`). The `pool` of `WaitingOnResource` and `SuspensionKindPool` refers to the `PoolKey` schema, a string. `WorkflowRun.waiting_on`, `WorkflowRun.pause`, `RunSummary.waiting_on`, `RunSummary.pause`, `WorkflowRunStep.progress` and `WorkflowRunStep.failure_cause` are `anyOf` their schema or `null` instead of a `oneOf` with a `null` branch. The description of every enum (`WorkflowRunStatus`, `WorkflowStepStatus`, `RunWaitKind` and `GateKind` included) says a client must accept a value it doesn't know. The JSON and the Rust API don't change; a client generated from the schemas gets the new type names.

- **Changed (breaking):** a `call workflow` or `foreach` input whose whole value is one `{{name}}` placeholder without a value (a parent variable, or an `item.<key>` in `foreach`) is no longer passed to the child as the text `{{name}}`. It is left out, so the child's declaration decides, as when the caller leaves the input out: its `default`, `false` for a boolean, no value, or the error `child workflow 'review-pr': required input 'scope' has no value: {{review_scope}} is not set in the parent` for a `required` input. A placeholder with text around it becomes empty (`"for {{review_scope}}"` gives `for `), as in a script's `env`. A variable set to empty text is still a value, text that isn't a placeholder (`{{...}}`, a lone `{{`) is kept, and substituted values are never scanned again. A child workflow or script that looked for the literal `{{…}}` text must check for an empty or absent input instead.
- **Changed (breaking):** `ChildWorkflowInput` has a new field `unset_inputs: Vec<UnsetInput>`, the inputs the parent names whose variable has no value; they are not in `inputs`. A host that builds `ChildWorkflowInput` with a struct literal adds `unset_inputs: Vec::new()`, and one that destructures it handles the field. A child runner applies the child's declarations with the new `ChildWorkflowInput::fill_declared_inputs(&child_def)` (or reads `unset_inputs` itself), and can refuse a child it can't run without one of them.
- **Added:** `engine::UnsetInput { input, variable }`, `ChildWorkflowInput::fill_declared_inputs`, which applies a child's input declarations and names the parent's variable in a required-input error, and `engine::substitute_child_inputs`, the substitution both executors use. `resolve_child_inputs` follows the same rule and now takes the child's `&WorkflowDef` instead of its input declarations, returns `Result<_, EngineError>`, and gives the same required-input error (a caller passes `&child_def` and handles `EngineError`).

## 0.28.1 — Fixed

- **Fixed:** `runkon-flow-executors`' `run_agent_with_output_correction` and `run_agent_step` record a resumed Claude session's cost once, as the session's total, instead of adding it again with each output correction (a step with two corrections was recorded at about three times its cost). A correction that runs in a new session still adds its own cost, and turns, duration and tokens are still summed per attempt. A resumed attempt that reports less than the session's earlier cost can't include it, so it is counted as that attempt's own cost, as an older Claude Code reported it.

## 0.28.0 — Breaking

- **Added:** a step whose agent is stopped at its turn limit (`max_turns`) has a cause of its own, `StepFailureCause::TurnLimit { turns, limit }`, with the turns counted and the limit. An executor reports it with the new `EngineError::StepFailed { message, cause }`; the engine stores it on the failed step row (`WorkflowRunStep::failure_cause`) and on the run's failure (`RunFailureCause::cause`, read from the stored rows, so it is there after an engine restart too). The error text stays `turn_cap_reached: N turns`.
- **Changed:** a `call` step, and a call of a `parallel` block, retries a stop at the turn limit once in a row at most: when the attempt after such a stop stops at the limit too, the step fails with that cause whatever `retries` (or `call_retries`) are left. An attempt that fails for another reason in between starts the count again, `retries = 0` fails on the first stop, and `on_fail` applies as to any failure. A run resumed from a pause that came when a retry was due continues the count; a failed run that is resumed starts it again. Other failures are retried as before. The `on_fail` agent's `retry_count` input is the retries actually made.
- **Added:** runkon-flow-executors' `AgentError::TurnLimit { turns, limit }` (text `turn_cap_reached: N turns`), which `run_agent_with_output_correction` returns when the runtime gives `PollError::TurnCapReached`, also for an output correction run; `AgentError::failure_cause()`; and `impl From<AgentError> for EngineError`, which makes `TurnLimit` an `EngineError::StepFailed` with its cause and every other variant an `EngineError::Workflow` with the error's text. A host's executor can return `Err(agent_error.into())` to give the engine the cause. A correction run stopped at the limit now fails with the turn limit's text instead of `output correction failed: …`.
- **Changed (breaking):** `EngineError` has a new variant `StepFailed { message, cause }`. Add an arm where you match on `EngineError`, and treat it as a failure, like `Workflow`.
- **Changed (breaking):** `WorkflowRunStep` has a new field `failure_cause: Option<StepFailureCause>`, `StepUpdate` a new field `failure_cause` (set it with `StepUpdate::with_failure_cause`), and `RunFailureCause` a new field `cause`. Add `failure_cause: None` or `cause: None` to struct literals. A store of your own writes `StepUpdate::failure_cause` with a terminal update as it writes `step_error` (an update without one clears it) and clears it on an update to `running` or `waiting`; `flow_store_conformance!` checks it.
- **Changed (breaking):** SQLite schema v11 adds the nullable `workflow_run_steps.failure_cause` column with `ALTER TABLE ADD COLUMN`, and `STEP_COLUMNS` and `CANONICAL_SCHEMA_DDL` have it. A host that runs its own migrations on these tables (`from_shared_connection`) adds `failure_cause TEXT NULL` before running this build.
- **Added:** `EngineError::failure_cause()`, the structured cause of a `StepFailed` (none for any other error), and `StepUpdate::new(generation, status)`, an update that sets nothing else, to build a literal from with `..StepUpdate::new(g, s)` so the next field of `StepUpdate` doesn't touch every call site.

- **Changed:** the docs of `max_turns` (on the call node and on `ClaudeActionParams`) say what a turn is: one agent message as the runtime counts it, not a line of the agent's output, and the agent gets that many whole turns. With the Claude runtime (runkon-anthropic) a limit now allows about twice as many stream lines as before, so a host that tuned its number should lower it to keep the old stopping point.

- **Fixed:** two connections that migrate the same older database at once (`SchemaStore::migrate` or `create_canonical_schema`) no longer fail with `duplicate column name`: the column adds of v4, v6, v10 and v11 read the table and add the missing columns in one write transaction, so the second connection waits and then finds them. A database that lacks no column is migrated without taking the write lock for them, and inside a transaction the caller opened the columns are added in that transaction.

## 0.27.0 — Breaking

- **Changed (breaking):** `create_canonical_schema`, and so `SchemaStore::migrate` on `SqliteWorkflowPersistence`, now refuses with `EngineError::Persistence` a `workflow_runs` or `workflow_run_steps` table whose CHECK on `workflow_runs.status`, `workflow_run_steps.status` or `workflow_run_steps.role` lacks a value runkon-flow writes, or can't be read as a plain `column IN ('a', …)` list. The error names the table, the column and the missing values, or gives the CHECK's text, and nothing is written: no table, column or schema version. Before, such a table was left as it was, the version recorded all the same, and the first insert it refused failed. A host whose tables carry a narrower CHECK widens it in its own migration to admit the values in `docs/storage/workflow-tables.md` (or drops it) before calling either. A wider list, another order or other whitespace, or no CHECK, is still accepted, and a database runkon-flow made is unchanged.
- **Added:** the contract for what a host may add to the workflow tables (columns that are nullable or have a default, indexes and triggers, under a prefix of its own, and no CHECK on runkon-flow's columns), and what runkon-flow's migrations do to them, in `docs/storage/workflow-tables.md` ("What a host may add") and the rustdoc of `create_canonical_schema` and `SchemaStore`.

## 0.26.0 — Breaking

- **Changed:** A `foreach` step reads its items' outputs with one `StepStore::get_steps_many` call instead of one `get_steps` call per item; the SQLite store reads them in chunks of 500 run ids. The aggregate output is unchanged. A host store that wraps another should forward `get_steps_many`, or it falls back to one `get_steps` per run.
- **Added:** `test_helpers::CountingPersistence` forwards `get_steps_many`, fails it like `get_steps` under `set_step_reads_failing`, and counts both reads with `get_steps_calls()` and `get_steps_many_calls()`.

- **Added:** `executors::gate::gate_resolver_actor`, which builds the `gate_resolver:<gate_type>` actor the engine records when a `GateResolver` decides a gate.

- **Added:** `RunStore::cancel_ended_run(run_id, error, now)`, the other way out of an ended status beside `reopen_ended_run`: one guarded write that makes a `failed` or `stopped` run `cancelled`, with `error` and `ended_at = now`, only while no engine holds its lease (`owner_token` unset or `lease_until` before `now`). In the same write it settles the run's waiting steps, closes its open `pool` waits, recomputes its ancestors' waits and raises the wake, as an applied cancel does. It returns `Ok(false)`, writing nothing, for any other status or a held run, and errors for a missing run. A cancelled run stays final, so a resume after it is refused. Both built-in stores implement it and `flow_store_conformance!` checks it. The default returns an `EngineError::Persistence`, so a host's own store compiles unchanged; implement it to let `runkon-ops` cancel a run the host plans to resume.

- **Added:** pausing a run tree at its next step. `RunStore::request_pause` stores a `PauseRequest { by, reason, requested_at }` on the root run, and `clear_pause_request` takes it back; `pause_request` reads the one that holds for any run of the tree. The engine reads it at each step boundary, at each poll of a waiting gate, before a retry and between the branches of `parallel` and the items of `foreach`, and never stops a step that is running. It then starts nothing more, sets the run `waiting` on `WaitingOn::Paused`, gives back its places and lease, emits `EngineEvent::RunPaused { run_id, by, reason, step }`, and returns a `WorkflowResult` whose `suspended` has the pause kind. A pause runs no `on_fail`, retry or `always` step; the `always` block itself is never paused. A gate that waited keeps its waiting row and can still be answered. `FlowEngine::resume` of a paused root clears the request, emits `EngineEvent::RunUnpaused { by }` after `RunResumed`, and goes on from the step it paused before; a gate answered while the run was paused is honoured. `runkon_flow::pause::pause_now` pauses at once a tree no engine holds, taking it out of every pool's line.
- **Added:** SQLite schema v10 adds the nullable `workflow_runs.pause_requested_by`, `pause_reason` and `pause_requested_at` columns with `ALTER TABLE ADD COLUMN`; no constraint or row changes. A terminal status write clears them, and storing or clearing a request raises the wake counter.
- **Changed (breaking):** `WaitingOn` has a new variant `Paused { run_id, by, reason, step, since }`, which `WaitingOn::most_pressing` ranks ahead of every other wait. Add an arm where you match on `WaitingOn`.
- **Changed (breaking):** `RunSuspension::pool` is replaced by `kind: SuspensionKind`, either `Pool { pool }` or `Paused { by, reason }`. Read the pool with `RunSuspension::pool()`, which is `None` for a pause, and build a pool suspension with `kind: SuspensionKind::Pool { pool }`. The `EngineError::Suspended` text now names the kind.
- **Changed (breaking):** `WorkflowRun` and `RunSummary` have a new field `pause: Option<PauseRequest>` (`#[serde(default)]`). Add `pause: None` to struct literals.
- **Changed (breaking):** `RunStore` has two new required methods, `request_pause` and `clear_pause_request`, and a provided `pause_request`. A store of your own implements both; a wrapper forwards them. A terminal status write must also clear the run's request, and `set_run_waiting` with `Paused` opens no pool wait row.
- **Changed (breaking):** `RUN_COLUMNS` and `CANONICAL_SCHEMA_DDL` have the three pause columns. A host that runs its own migrations on these tables (`from_shared_connection`) adds them (`TEXT NULL` each) before running this build.

- **Fixed:** `SqliteWorkflowPersistence` starts every writing transaction with SQLite's write lock (`BEGIN IMMEDIATE`, or a savepoint inside a transaction the host opened on the shared connection). A reopen (`reopen_ended_run`, `reopen_ended_run_at`), and every other method that reads before it writes, now waits for the busy timeout when another connection writes, instead of failing at once with "database is locked". `update_step` and `acquire_lease` now run their statements in one transaction, so `acquire_lease` returns the generation its own write produced, and `batch_update_fan_out_items` works on a connection inside a host's transaction.

- **Fixed:** on Linux, a script step whose environment variable (`NAME=value`) is longer than the kernel's limit for one environment string (32 pages, 131,072 bytes with 4 KiB pages) no longer fails with "Argument list too long". The value is written, byte for byte, to a file in a private temporary directory (0700, file 0600) outside the working directory, and the script gets `NAME_FILE` with the file's absolute path instead of `NAME`. This covers the step's `env`, workflow inputs (`FLOW_…`) and the script env provider's variables. The file is kept for every retry and removed when the step ends. A step that already sets `NAME_FILE`, or whose too-large variable is one the engine protects (such as `PATH` or `GH_TOKEN`), fails before it starts with an error naming the variables. Values under the limit, and all values on other systems, are passed as before.
- **Changed:** when a script step can't start because its whole environment is too large, the error now names the largest variables and their sizes in bytes, never their values.

- **Changed:** The default `WorkflowExecConfig::lease_ttl_secs` is now 120 seconds (it was 30); `lease_refresh_interval` stays 10 seconds. The run of an engine that died can now be taken over after up to 120 seconds; set `lease_ttl_secs` to keep the old value.
- **Fixed:** A lease renewal that fails with a store error (such as SQLite's busy timeout on a slow disk) no longer cancels the run at once. The refresh thread retries every second until the lease it last renewed runs out, and only then cancels the run with `LeaseLost`, logging how long renewals had been failing and the last error. A renewal that finds another owner still cancels the run at once.

## 0.25.0 — Breaking

- **Changed:** `dsl::make_script_resolver`, `dsl::make_layered_script_resolver` and `dsl::validate_script_steps` are deprecated: build the lookup with `make_layered_script_lookup(working_dir, repo_path, fallback, config_dir)` and check with `check_script_steps(def, &lookup)`, which decide each `run` as the run does (shell commands included) and report the file and layer each step runs. `dsl::default_skills_dir` is deprecated too: neither a run nor `check_script_steps` searches the skills dir, so a script found only there would pass the old check and then fail the run. The deprecated functions still work and will be removed in a later breaking release.

- **Added:** `dsl::ScriptExtensions`, the endings a script found by its name without the ending may have: the defaults in `SCRIPT_ENDINGS` plus extras a host adds with `ScriptExtensions::with_extras(["kts"])`. Extras only add, are kept in lower case and aren't repeated; an empty one, or one with a `.`, `/` or whitespace, is refused with the new `dsl::ScriptExtensionError`, which names it. The run gets the list from the new `RunContext::script_extensions()`, whose default is `SCRIPT_ENDINGS`; a host with extras overrides it. `NoopRunContext::with_script_extensions` sets it in tests.
- **Added:** every script step sees the run's endings in `RUNKON_SCRIPT_EXTENSIONS`: space-separated, lower case, without dots, the defaults first. A value the step's own `env` sets wins.
- **Changed (breaking):** `dsl::find_script` and `dsl::make_layered_script_lookup` take a trailing `&ScriptExtensions`. Pass the run context's `script_extensions()` so `check_script_steps` agrees with the run, or `&ScriptExtensions::default()` for the old behaviour. `resolve_script_path`, `resolve_script_path_checked` and the deprecated string resolvers keep their signatures and use the default list.

## 0.24.0 — Breaking

- **Added:** runs' waits that aren't gates are stored in a new `workflow_run_waits` table: `pool` (waiting for a place in a resource pool), `external` (waiting on an outside source) and `stopped` (the gap between a failed or stopped run's end and its resume), each with its run, an optional step, a detail (the pool key or the ended status), `started_at` and `ended_at`. A reader of run history, such as runkon-stats, takes them out of a run's working time. See `docs/storage/workflow-tables.md`.
- **Added:** `RunStore::records_waits()`, `open_run_wait(wait)`, `close_run_wait(wait_id, now)`, `run_waits(run_ids)` and `reopen_ended_run_at(run_id, token, generation, now)`, with new types `types::RunWaitKind`, `NewRunWait` and `RunWaitRow`. Each has a default (no rows, `records_waits() == false`; `reopen_ended_run_at` calls `reopen_ended_run`), so a host's own store compiles unchanged; both built-in stores implement them, and `flow_store_conformance!` checks them. The test helpers `set_run_inputs` on both built-in stores (feature `test-utils`) set a run's inputs, as a host does.
- **Changed:** The SQLite schema is now version 9 (`FLOW_SCHEMA_VERSION = 9`), which creates `workflow_run_waits` and its index `idx_workflow_run_waits_run (run_id)`. Run `SchemaStore::migrate`. A host that mirrors `CANONICAL_SCHEMA_DDL` in its own migrations adds the table and index; until it does, the SQLite store records no waits and reports `records_waits() == false`. `workflow_run_waits.run_id` references `workflow_runs(id)` with `ON DELETE CASCADE`. A build older than this one refuses a database this one migrated.
- **Changed:** Both built-in stores now record pool waits in the writes that exist: `set_run_waiting` with the run's own `WaitingOn::Resource` wait opens a `pool` row from its `since`, and an applied `update_run_status` or `update_run_status_fenced` closes it at its `now`. The engine resumes a failed or stopped run with `reopen_ended_run_at`, which records the gap since the run ended, records the in-process pool wait of an `always` step, and closes a pool wait still open when it resumes a run. A failed wait write is logged and never fails the step or the run.
- **Added:** `RunStore::child_runs(parent_ids)`, `StepStore::get_steps_many(run_ids)` and `StepStore::run_usage_many(run_ids, include_children)`: the direct children, the step rows and the summed usage of several runs in one call, for a reader that walks many run trees (runkon-stats). Each has a default that calls the single-run method for each id, so a host's own store compiles unchanged; both built-in stores read all the ids together (SQLite in chunked `IN` lists), and `flow_store_conformance!` checks them. The summaries `child_runs` returns need not carry usage totals.
- **Added:** `RunFilter::input_equals(name, value)` and the field `RunFilter::input`: `list_runs` returns only runs whose input `name` is exactly `value`, matched by the store (SQLite reads it with `json_each`, so it reads no index; a run with malformed inputs doesn't match). Both built-in stores implement it. A host's own `list_runs` should honour the field, which is why `RunFilter` is `#[non_exhaustive]`.
- **Added:** `RunStore::get_runs(run_ids)`: several runs' summaries in one call. The default calls `get_run` for each id; both built-in stores read all the ids together, and `flow_store_conformance!` checks it.
- **Added:** `RunFilter::created_since(time)` and the field `RunFilter::created_since`: `list_runs` returns only runs created at or after `time`, as a lower bound on the run id (a ULID), so a reader of a window reads no run before it. `RunFilter::created_since_floor()` gives the smallest id of that bound, for a host's own `list_runs`. Both built-in stores implement it.

- **Added:** a run whose own place is in an external pool (`runkon_pool::PoolSpec::external`) records an `external` wait in `workflow_run_waits` for each step that uses the place, with the step's row and the pool's key as its detail. It opens when the step's row is written (or reused, for a resumed `foreach` or `call workflow`) and closes at the next step boundary or when the run gives the place back, at its end or suspension, cancelled included. A place a host acquires itself, the gate place and an inherited place record nothing. An open `external` wait an engine that died left behind is closed when the run starts again.
- **Changed:** an agent step never gives back a place in an unlimited pool during long tool calls (`LongToolCalls::GiveBackAfter`): it frees nothing there.

- **Fixed:** A run cancel (or a lost lease) now stops a running script step: SIGTERM to the script's process group, then SIGKILL after 10 s. The attempt is recorded cancelled (`failed`, `step_error = "cancelled"`) with its output so far, is not retried, and the step's pool place is freed then, not when the script would have ended. A cancel written to the store is seen within about a second. See `docs/script-steps.md`.
- **Changed:** On Unix, script steps run in their own process group. A step `timeout` now stops the whole group (SIGTERM, then SIGKILL after 10 s) instead of killing only the `sh` child at once, so processes the script started no longer outlive it or hold the step open. A Ctrl-C in the host's terminal no longer reaches a script directly. On Windows the script's process is still killed at once, as before.

## 0.23.0 — Breaking

- **Added:** each agent step attempt's tokens and cost are stored in a new `workflow_step_usage` table: one row per attempt that completed with a token or cost metric, with its run, step row, attempt, the model it asked for, input, output, cache-read and cache-write tokens, `cost_usd` (null when the executor reports tokens but no price) and `recorded_at`. The engine writes it after the step's terminal update; failed attempts, script, gate and `call workflow` steps write none, and a failed write is logged and never fails the step or the run. Prices stay with the executor. See `docs/storage/workflow-tables.md`.
- **Added:** `StepStore::record_step_usage(run_id, step_id, attempt, usage, now)`, `step_usage(run_id)` and `run_usage(run_id, include_children)`, which sums a run and, on request, its descendants (at most 64 levels down). Each has a default (the write does nothing, the reads give nothing), so a host's own store compiles unchanged; both built-in stores implement them, and `flow_store_conformance!` checks them. New types `types::StepUsage`, `StepUsageRow` and `UsageTotals`, and the metadata key `constants::metadata_keys::MODEL`, which the shared Claude/Gemini agent step in runkon-flow-executors now sets to the model the step asked for.
- **Changed:** The SQLite schema is now version 8 (`FLOW_SCHEMA_VERSION = 8`), which creates `workflow_step_usage` and its index `idx_workflow_step_usage_run (run_id)`. Run `SchemaStore::migrate`. A host that mirrors `CANONICAL_SCHEMA_DDL` in its own migrations adds the table and index; until it does, the SQLite store lists runs without totals and records no usage. `workflow_step_usage.run_id` references `workflow_runs(id)` with `ON DELETE CASCADE`; a host that mirrors the DDL should declare the same, or delete a run's usage rows before the run when it enforces foreign keys. A build older than this one refuses a database this one migrated.
- **Changed (breaking):** `RunSummary` has five new fields, `cost_usd`, `input_tokens`, `output_tokens`, `cache_read_tokens` and `cache_write_tokens`: the run's own usage totals (its child runs' not included), which `list_runs` fills for the whole page at once, and `None` for a run with no usage rows. A caller that builds `RunSummary` with a struct literal adds them (`None`), or builds it with `RunSummary::from(&run)`.

- **Added:** `runkon_flow::graph`, a workflow drawn as a graph from its parsed tree alone (no store, no runs): `WorkflowGraph::from_def(&def, &GraphOptions, Option<&dyn WorkflowResolver>)` gives nodes, edges and subgraphs (`GraphNode`, `GraphEdge`, `Subgraph` and their kind enums), which serialize. `GraphOptions` has `depth` (draw `call workflow` children in place, through the resolver), `collapse_do` and `focus` (one step or block; an unknown name is `GraphError::UnknownStep`). A child that can't be loaded is drawn as an error node, and a cycle is drawn once and marked. `WorkflowGraph::with_validation(&ValidationReport)` marks the steps with errors and puts errors about the whole workflow in a note node.
- **Added:** `runkon_flow::render::mermaid(&WorkflowGraph)`, which draws the graph as a Mermaid `flowchart TD` for GitHub and Obsidian: node ids from step names so a small change to a `.wf` file gives a small diff, every label escaped, and `optional`, `cycle` and `error` classes. See "Drawing a workflow" in the README.
- **Added:** `ValidationError::new(message)`, `.with_hint(hint)` and `.at_step(step)`.
- **Changed (breaking):** `ValidationError` has a new public field, `step: Option<String>`: the name of the step the error is about (a call's step key, or the name of a `call workflow`, gate, `foreach` or script step), filled by `validate_workflow_semantics`, the script step checks and `FlowEngine::validate_report`. It is `None` for errors about the whole workflow or a loop, condition or `stop`. A caller that builds `ValidationError` with a struct literal adds `step: None`, or uses `ValidationError::new`.

## 0.22.0 — Breaking

- **Added:** `traits::persistence::ACTIVE_RUNS_LIMIT` (500), the most runs `RunStore::list_active_runs` returns, newest first; a backend may return fewer only when fewer match. The SQLite backend uses it as its `LIMIT`.

- **Changed (breaking):** `RunStore` has a new required method, `list_runs(filter, after, limit)`, which lists every run the filter matches, ended ones included, newest first by id. The last run id of a page is the cursor for the next (runs with `id < after`), and runs made in the same millisecond keep a fixed order. A `limit` of 0 or above `LIST_RUNS_LIMIT`, or a cursor that isn't a ULID, is an `EngineError::Persistence`. Both built-in stores implement it. A host with its own `RunStore` must implement it too; `runkon-test-support`'s `flow_store_conformance!` checks it, and its new optional `dismiss:` argument checks the handling of dismissed runs.
- **Added:** `traits::persistence::RunFilter`, the runs `list_runs` returns: statuses, a workflow name, roots only or the children of one run (`RunParent`), and whether dismissed runs count (left out by default). Build it with `RunFilter::new()` and its methods; it is `#[non_exhaustive]`.
- **Added:** `types::RunSummary`, a run as `list_runs` returns it: every field of `WorkflowRun` except `definition_snapshot`, which a list leaves out, with `has_definition_snapshot` saying whether the run has one. Read the snapshot with `get_run`.
- **Added:** `traits::persistence::LIST_RUNS_LIMIT` (500), the largest `limit` `list_runs` accepts.
- **Changed:** The SQLite schema is now version 5 (`FLOW_SCHEMA_VERSION = 5`; version 4 is #388's step progress columns), which adds the `workflow_runs` indexes `idx_workflow_runs_workflow_name_id (workflow_name, id)`, `idx_workflow_runs_parent_id (parent_workflow_run_id, id)` and `idx_workflow_runs_status_id (status, id)` that `list_runs` reads by. `migrate` and `create_canonical_schema` add them. A host that mirrors `CANONICAL_SCHEMA_DDL` in its own migrations adds the same indexes. A build older than this one refuses a database this one migrated.

- **Changed (breaking):** `GateDecisionStore::approve_gate` and `reject_gate` take the run id as their first argument, and write only when the step is a gate (`gate_type` set) of that run and is `waiting`, checked in the same write. So an answer that names the wrong run, an earlier gate already answered, or a step suspended for a pool place (also `waiting`, but not a gate) changes nothing. Callers pass the run id of the gate's own step. A backend author adds the run and gate checks to the guarded write; `runkon-test-support`'s `flow_store_conformance!` and the built-in contract tests check them.
- **Changed (breaking):** `GateAnswer` is `#[non_exhaustive]` and has two new variants for an answer that changed nothing: `OtherRun` (the step is a step of another run) and `NoGate` (the run has no gate step with that id). A missing step is now `GateAnswer::NoGate` and no longer an error. A `match` on `GateAnswer` needs a `_` arm.
- **Added:** `RunSummary::lease_expired`, as `WorkflowRun::lease_expired`.

- **Added:** an agent `call` step can give its pool place back while its agent only waits for long tool calls, and takes it back with `PoolStore::reinstate` the moment a call ends or a new one starts, so the agent never waits. Off by default: turn it on with `FlowEngineBuilder::long_tool_calls(LongToolCalls::GiveBackAfter(d))` or `PoolConfig::with_long_tool_calls`. The place goes back while every open call has run longer than `d` and none runs a subagent; only a place the run holds itself for one agent step is given back (not a `parallel` block's, a parent's or the gate place). `status` doesn't list the run meanwhile. See `docs/resource-pools.md`.
- **Added:** `extensions::ToolCallReporter` and `ToolCallListener`: the engine puts a reporter in `ActionParams.extensions` for a step that may give its place back, and an agent executor reports its agent's tool calls to it. runkon-flow-executors' `with_tool_call_reporter` does this for an agent run through runkon-runtimes; without it nothing changes.
- **Changed (breaking):** `WorkflowExecConfig` gets `long_tool_calls: Option<LongToolCalls>`, which overrides the engine's setting for a run and its children (`None`, the default, uses the engine's). A struct literal that names every field needs it, or `..Default::default()`.

- **Added:** a script step's log is written while the script runs, chronologically with a `--- stdout ---` or `--- stderr ---` header at each stream switch, kept under about 64 KiB by rewriting it from its newest half. When the attempt ends it is rewritten in the same two-section form as before. A script killed by its timeout leaves what it printed. See `docs/script-steps.md`.
- **Added:** a script reports progress with a `<<<PROGRESS>>> {"doing": "…", "done": n, "total": m}` line on stdout or stderr. The newest is stored on the step as `WorkflowRunStep.progress` (`types::StepProgress`), with the time of the script's last output as `WorkflowRunStep.last_output_at`, at most once per `constants::PROGRESS_INTERVAL` (2 s), and emitted as `EngineEvent::StepProgress`. Progress is display only; an invalid line is ordinary output and never fails the step. New constants: `PROGRESS_MARKER`, `PROGRESS_INTERVAL`, `PROGRESS_DOING_MAX_CHARS` (200), `PROGRESS_LINE_MAX_BYTES` (1024).
- **Changed (breaking):** `StepStore` has a new required method, `set_step_progress(step_id, StepProgressUpdate)`. A host with its own store implements it: replace `output_file`, `progress` and `last_output_at` with the values given (`None` clears), fence the write by the run's generation (`LeaseLost` on a stale one), change only a `running` row and return `Ok(())` on any other, and error on a missing step. Its `update_step` must also clear `progress` and `last_output_at` on an update to `running` or `waiting`, and keep them on a terminal update.
- **Changed (breaking):** `WorkflowRunStep` has two new fields, `progress` and `last_output_at`. Struct literals add them or use `..Default::default()`.
- **Changed (breaking):** SQLite schema version 4 (`FLOW_SCHEMA_VERSION = 4`) adds the nullable `workflow_run_steps.progress` and `last_output_at` TEXT columns, and `constants::STEP_COLUMNS` names them. Run `SchemaStore::migrate`. A host that owns the workflow tables and runs its own migrations adds the two columns itself before upgrading (see `docs/storage/workflow-tables.md`).
- **Changed:** a script step's log path is recorded on its row when the attempt starts instead of when it ends, and is cleared again when the attempt logs nothing. Valid progress lines no longer reach the step's captured output, so they don't appear in the fallback `context`.

- **Added:** a script step can name its file without the ending: a `run` that contains a `/` and has no ending (`scripts/verify`) finds `scripts/verify` or `scripts/verify.<ending>`. The search roots are checked in the same order as before and the first with a match wins, so a repo's `verify.py` overrides a shared `verify.sh`. In one folder the exact file wins; two files with an ending are an error naming both, at `validate` and at run time. Only one ending from `dsl::SCRIPT_ENDINGS` matches (case-insensitive), so backup, hidden and data files and folders never match, and the executable bit doesn't count. Every match must stay inside its folder, symlinks included. See `docs/script-steps.md`.
- **Added:** `dsl::ScriptLayer`, `ResolvedScript`, `ScriptLookupError`, `find_script`, `script_search_layers` and `make_layered_script_lookup`, and `dsl::check_script_steps` with `ScriptStepReport` and `ScriptStepTarget`. A host calls `check_script_steps` with `make_layered_script_lookup` to validate script steps and report which file and layer each step will run. Both decide a `run` as the run does, so a shell command is neither an error nor a target.
- **Changed (breaking):** `NewStep` has a new field, `script: Option<ScriptSource>` (`traits::persistence::ScriptSource { file, layer }`): the file a script step's attempt runs and its layer. Struct literals add `script: None`. A custom store persists it in the same insert that creates the row, as it does `gate`. `WorkflowRunStep` has two new fields, `script_file` and `script_layer`; struct literals add them or use `..Default::default()`.
- **Changed (breaking):** SQLite schema version 6 (`FLOW_SCHEMA_VERSION = 6`) adds the nullable `workflow_run_steps.script_file` and `script_layer` TEXT columns, and `constants::STEP_COLUMNS` names them. Run `SchemaStore::migrate`. A host that owns the workflow tables and runs its own migrations adds the two columns itself before upgrading (see `docs/storage/workflow-tables.md`).
- **Changed:** a `run` with a `/` and no ending that used to fail as not found now runs a matching `<name>.<ending>`, and one whose folder holds two such files fails naming both. `resolve_script_path_checked`, `make_script_resolver` and `make_layered_script_resolver` use the same lookup. A name with an ending, and a shell command such as `make`, behave as before.
- **Changed (breaking):** the `Err` of a `validate_script_steps` resolver is now the whole message, reported as `Script step '<name>': <message>`. `make_script_resolver` and `make_layered_script_resolver` say why: not found with the paths searched, two matches, an absolute path, or a file that can't be used. A host with its own resolver that returned only the searched paths includes the `'<run>' not found. Searched:` text itself.
- **Changed:** the error of a script step whose file is missing reads `'<run>' not found. Searched: <paths>`, the same as at `validate`.

- **Changed (breaking):** SQLite schema version 7 (`FLOW_SCHEMA_VERSION = 7`; version 6 is #389's step script columns) creates `runkon_wake`, the wake counter the queue runner waits on. Run `SchemaStore::migrate`; a build older than this one refuses the migrated database. A host that owns the workflow tables creates it with `runkon_pool::create_wake_table` (see `docs/storage/workflow-tables.md`).
- **Added:** `InMemoryWorkflowPersistence::with_wake(counter)`, raising a shared `runkon_pool::WakeCounter`.
- **Changed:** the SQLite store raises `runkon_wake`, and the in-memory store its counter, in the same write as a terminal run status, a `set_run_waiting` that applied and an `approve_gate` or `reject_gate` that recorded an answer; `approve_gate` and `reject_gate` now write in a savepoint. On a database with no `runkon_wake` they raise nothing. A host that writes run state itself calls `runkon_pool::raise_wake` in the same transaction. The `sqlite` feature now enables `runkon-pool/sqlite`.
- **Fixed:** a thread that saw a `CancellationToken` cancelled while another thread was cancelling it could read `ParentCancelled` instead of the reason given.

## 0.21.0 — Breaking

- **Added:** with the `utoipa` feature, `GatePlace` derives `ToSchema`. The feature now turns on `runkon-pool`'s `utoipa` feature too.

- **Fixed:** a pool's size counts at every step boundary, also when the next step needs the pool whose place the run holds. The run keeps the place while the pool has no more holders than its size now. Otherwise it gives the place back and suspends, or waits in-process in an `always` block, and goes on once there is room. So with the size set to 0, no run starts another step on the pool, and with a smaller size only as many runs give way as are over it. Before, a run whose steps followed each other on one pool went on whatever its size. A step that runs is never stopped, and a place a parent run holds for a child run stays held until the child ends. With an unchanged size, consecutive steps still share one place.
- **Fixed:** the place in `WorkflowExecConfig::gate_place` follows the same rule before each step, while no other run of the tree works.
- **Fixed:** a place kept for the next step takes that step's name, so `PoolStore::status` names the step that runs now, and no longer the step that took the place or `<start>`.
- **Changed (breaking):** the engine calls the new `PoolStore::reacquire` of `runkon-pool`, so a pool store of your own must implement it.

- **Fixed:** a run that waits in its process for a pool place, or for its `gate_place`, sees the host's shutdown flag (`WorkflowExecConfig::shutdown`) within 50 ms. It leaves the pool's line and ends cancelled with `CancellationReason::EngineShutdown`, also when the wait is in an `always` block. Before, it went on waiting until it got a place, so a host that set the flag and joined the run's thread hung.
- **Fixed:** a run that waits at a gate sees the shutdown flag within 50 ms too, and a cancelled token as fast instead of after a whole `poll_interval`. The flag ends the run cancelled, and a cancelled run can't be resumed: a host that wants to resume a run at its open gate after a restart must not set the flag for that run.
- **Changed:** a run whose `call workflow` or `foreach` child was ended by an engine shutdown ends cancelled with `EngineShutdown`, and doesn't start the child again. Before, it counted the child as failed, retried it and ended failed, so it could be resumed; now it can't.
- **Changed (breaking):** the engine no longer sets `WorkflowExecConfig::shutdown`, which parent, child and other runs may share: `FlowEngine::cancel_run`, a lost lease and dropping the engine cancel only their own run. An executor that stopped because it saw the flag must implement `ActionExecutor::cancel`, which the engine now also calls for the branches of a `parallel` block and for the steps of a child run whose parent is cancelled.

## 0.20.0 — Breaking

- **Changed (breaking):** `GateWait` has the new public field `step_id: Option<String>`, the id of the gate's step row. Add it to struct literals and to patterns that name every field. The engine always sets it; a value stored before this change reads as `None`. A store backend that rebuilds an ancestor's own gate wait from its waiting row sets it to that row's id.
- **Added:** `GateWait::is_same_gate`, which tells whether two waits are at the same gate, by `step_id`. A later round of the same step is another gate, and a gate resumed after a takeover is the same one. When either wait has no `step_id`, it compares `run_id`, `gate_name` and `since`.

- **Fixed:** A resumed gate's time limit counts from when the gate began to wait (its waiting row's `started_at`) instead of starting again at each resume, so time with no engine running counts. A gate whose limit passed meanwhile times out right after the resume, by its `on_timeout` rule and without polling its resolver; a decision already recorded is used instead. Gates already waiting past their limit time out on their first resume after the upgrade. A row with no readable `started_at` counts from the resume.
- **Fixed:** A gate rejected while no engine was running is rejected when its run is resumed, by its `on_reject` rule. Before, the rejection was lost and the gate asked again. Resuming a run that already failed on a rejection still asks again.
- **Changed:** A gate past its time limit applies `on_timeout` only after it has read that no decision is recorded. If that read fails several times in a row, the gate returns the persistence error instead.

- **Changed (breaking):** `WorkflowExecConfig` has the new public field `gate_place: Option<GatePlace>`. Add it to struct literals that name every field; `None` keeps today's behaviour.
- **Added:** `GatePlace` (`pool`, `holder`, `priority`), a pool place somebody else holds for a whole run tree, such as a queue item. With `WorkflowExecConfig::gate_place` set and a pool store, the engine gives the place back while the tree only waits at gates for a person, and takes it again for the holder before the next step that does anything. When the pool is full the run suspends with the holder in line (an `always` step waits in-process). Automatic gates keep the place. Set it on every start and resume of the root run; the engine neither renews the place nor releases it when the run ends.
- **Added:** `ChildWorkflowContext::gate_hold` and the opaque `GateHold`, through which a child run shares its root's gate place. `FlowEngine::run_child` and `FlowEngine::resume_child` copy it; a child runner that calls `FlowEngine::resume` instead loses it.

- **Added:** `types::NO_AGENT_POOL`, a value for `WorkflowExecConfig::agent_pool` (and `FlowEngineBuilder::agent_pool`) that means "no agent pool": `call` steps and `parallel` blocks with no `resource` then take no place, in the run and its children. `None` still means the engine's agent pool, also for a run with a `gate_place`, and a step's own `resource` still takes a place in the pool it names.

- **Fixed:** A `parallel` block with no call left to run, because each one completed before a resume or is skipped by its `if`, takes no pool place. Before, a call skipped by its `if` counted as one that will run, so the block could ask for a place and suspend the run for nothing, on its first pass and on every resume.
- **Fixed:** A resumed run that suspends for a place of its own gives back the places granted to descendants it hasn't resumed, also when the host set the run to running before the resume or the run last waited for its own place. Before, such a place stayed unused until its lease ran out.

## 0.19.0 — Breaking

- **Fixed:** cancelling a run during a step with `retries` no longer starts the retry. After each attempt of a `call`, `script`, `parallel` branch or `call workflow` step, including those in child runs, the engine checks whether the run (or an ancestor run) is cancelled, reading the store directly rather than waiting for the 5-second poll. If it is, no retry or `on_fail` starts, and the attempt rows of `call`, `script` and `parallel` steps, including those in child runs, are recorded `failed` with `step_error = "cancelled"`, as gate rows of a cancelled run already are. An attempt that finishes after the cancel is recorded that way too, not `completed`. The `call workflow` step's own row starts no retry but, like a `foreach` step row, is still `failed` with no `step_error`. Agent and script attempts interrupted by a cancel used to have no `step_error`; hosts that tell a cancel from a failure can read `step_error = "cancelled"`. No step status is added.

## 0.18.0 — Breaking

- **Added:** resource pools at step boundaries. `resource = "<pool key>"` (which may use the workflow's inputs, as in `merge:{{repo}}`) is allowed on `call`, `script`, `call workflow`, `parallel` and `foreach`; anywhere else it is a parse error that says where it is allowed. Give the engine a runkon-pool `PoolStore` with `FlowEngineBuilder::pool_store` (and its agent pool with `agent_pool`, default `agent`) and, before each step, a run keeps, releases or swaps its one pool place: a `call` defaults to the agent pool, a `parallel` block takes one agent place, a gate releases the place, and child runs use the places their ancestors hold. Places are renewed with the run's lease and released on every ending. Without a pool store nothing changes. See `docs/resource-pools.md`.
- **Added:** suspending a run. When the next pool is full the run goes `waiting` with `WaitingOn::Resource`, skips its `always` block, releases its places and lease, emits the new `EngineEvent::RunSuspended`, and returns a `WorkflowResult` whose `suspended` holds a `RunSuspension { run_id, pool, step, since }`. In a run tree the suspension travels up through `call workflow` and `foreach` to the root; resume the root with `FlowEngine::resume` once the place is granted, and the suspended child resumes from its waiting step. `always` steps wait in-process instead of suspending. `WorkflowExecConfig::pool_priority` (default 0) is passed to every `acquire`.
- **Added:** `FlowEngine::resume_child`, which resumes a child run carrying the pools its parent holds, and `ChildWorkflowContext::held_pools` / `never_suspend` with the `with_held_pools` and `with_never_suspend` builders. A `ChildWorkflowRunner::resume_child` built on `FlowEngine` should call `FlowEngine::resume_child` instead of `FlowEngine::resume`.
- **Changed (breaking):** new public fields and variants: `WorkflowResult::suspended`, `EngineError::Suspended`, `ExecutionState::pools`, `WorkflowExecConfig::pool_priority`, and `resource` on `CallNode`, `ScriptNode`, `CallWorkflowNode`, `ParallelNode` and `ForEachNode` (`#[serde(default)]`, so stored definition snapshots still load). Add `suspended: None`, `pools: Default::default()`, `pool_priority: 0` and `resource: None` to struct literals, handle `EngineError::Suspended` in exhaustive matches, and check `result.suspended` before `result.all_succeeded`. `run_on_fail_agent` now returns `Result<()>`, passing a suspension through.
- **Changed (breaking):** `runkon_flow::types::PoolKey` is now runkon-pool's `PoolKey` (re-exported), so a run's waits and the host's pool store use one type. Its inner field is private (use `PoolKey::new` and `as_str`) and it no longer derives `utoipa::ToSchema`; it still serializes as a plain string, so stored waits read as before.
- **Changed:** a resumed `call workflow` or `foreach` step reuses its `waiting` step row (left when its child suspended) instead of inserting a new one, and `ChildWorkflowRunner::find_resumable_child` should offer a `waiting` child run.

- **Added:** `WorkflowExecConfig::start_place`, a pool place the run takes over when it starts (after its lease is taken, before its first step) with runkon-pool's fenced `PoolStore::transfer`, so a scheduler can hand a queue item's place to the run that starts its phase without the run waiting behind it. A stale place or a store error is logged and the run takes places as usual; children never adopt it. See `docs/resource-pools.md`, *Starting a run with a place*.
- **Added:** `WorkflowExecConfig::agent_pool`, which overrides the engine's agent pool for one run and its children, so a check run's agent steps can use a `check` pool.
- **Changed (breaking):** `WorkflowExecConfig` has the new public fields `start_place` and `agent_pool`. Add `start_place: None, agent_pool: None` to struct literals, or build it with `..WorkflowExecConfig::default()`.
- **Added:** `WorkflowRun::parse_stored_time` and `WorkflowRun::lease_expired`, to read the times a persistence backend stores on a run.
- **Changed (breaking):** the persistence backend contract now fixes the formats of `started_at` and `lease_until` on `WorkflowRun`: RFC 3339, or `YYYY-MM-DD HH:MM:SS[.f]` in UTC. A backend that returns another format must change it.

## 0.17.0 — Breaking

- **Added:** `timeout = none` on `human_approval` and `human_review` gates. Such a gate has no time limit: it waits until it is answered, the run is cancelled, or its lease is lost, and it still has no limit after a resume. `none` on another gate type, or together with `on_timeout`, is a parse error that says why. A gate with no `timeout` still waits 24 hours, and `timeout = "0s"` is still a zero limit.
- **Changed (breaking):** `GateNode::timeout_secs`, `GateParams::timeout_secs` and `GateStepInfo::timeout_secs` are `Option<u64>`, where `None` means no time limit, and `GateStepInfo::timeout_text` returns `Option<String>`. Hosts that build these types wrap the value in `Some(..)`. Resolvers and hosts that read the field, or the `gate_timeout` column, treat `None` or `NULL` on a gate step as "no limit". Stored definition snapshots still load, a gate with no limit is stored as `"timeout_secs": null`, and a snapshot with no `timeout_secs` key is still an error.

- **Changed (breaking):** `RunStore::reopen_failed_run` is renamed `reopen_ended_run`, and it reopens a `stopped` run as well as a `failed` one, clearing `ended_at`, `error`, `result_summary` and the wait. `completed` and `cancelled` runs are still refused. Implementors rename the method and accept `stopped` (for SQL, `status IN ('failed', 'stopped')`); wrappers rename the delegation.
- **Fixed:** a stopped run can be resumed again, as #256 designed it and 0.16.0-alpha had stopped allowing. `FlowEngine::resume` re-runs the stopping step: a `FLOW_STOP:` script step runs again, and a `stop` whose condition still holds stops the run again. A resume that errors before the run is reopened leaves it `stopped` with its reason. `WorkflowRunStatus::is_resumable` accepts `Stopped`; `completed` and `cancelled` runs stay final, and `resume` refuses them with the same message as before. `call workflow` resumes a prior child that stopped instead of starting a new one, so resuming the parent re-runs the child's stopping step; a host's `ChildWorkflowRunner::find_resumable_child` should offer a stopped child too.

## 0.16.0 — Breaking

- **Changed (breaking):** store methods that write or compare a time take the time from the
  caller, as a last `now: chrono::DateTime<Utc>` parameter: `RunStore::create_run`,
  `update_run_status` and `update_run_status_fenced`; `StepStore::insert_step` and
  `update_step`; `FanOutStore::update_fan_out_item` and `batch_update_fan_out_items`;
  `LeaseStore::acquire_lease`; and `GateDecisionStore::approve_gate` and `reject_gate`. Hosts
  that call them pass `chrono::Utc::now()`; implementers of the store traits write and compare
  that `now` instead of reading their own clock, and wrappers forward it. The SQLite lease
  takeover check now compares `lease_until` with the caller's `now`, not the database's
  `datetime('now')`, and `lease_until` keeps its `YYYY-MM-DD HH:MM:SS` text form. Each store
  trait now documents the backend contract (atomic methods, compare-and-set on owner token and
  generation, idempotent calls, times from the caller, crate-made ULID ids).
- **Changed:** `acquire_lease` on both stores returns `EngineError::Persistence`, instead of
  accepting or panicking on it, for a `ttl_seconds` that puts the lease expiry past year 9999.
- **Added:** `traits::schema::SchemaStore` (`schema_version()` and `migrate()`), with
  `SchemaVersions` (the version this build expects and the one stored) and
  `FLOW_SCHEMA_VERSION`, implemented by both stores and in the persistence prelude. It is not
  part of `WorkflowPersistence`. `SqliteWorkflowPersistence::open_checked(conn)` wraps a shared
  connection and refuses a database whose schema is newer than the build's, without migrating.
  `migrate()` runs what `create_canonical_schema` does after the same check; call it once at
  startup. It is idempotent. A host that let runkon-flow own the tables moves from
  `from_shared_connection` plus `create_canonical_schema` to `open_checked` plus `migrate()`.
- **Changed:** `SqliteWorkflowPersistence::open` refuses a database whose schema is newer than
  the build's, and never migrates. `from_shared_connection` stays unchecked, for hosts that own
  the workflow tables and their migrations (#131). `runkon_flow_schema_versions.applied_at` is
  written by the crate instead of the column default.
- **Added:** `docs/storage/workflow-tables.md` describes the workflow tables without SQLite's
  syntax, and `runkon-test-support`'s `flow_store_conformance!` checks a store against the
  contract; a new backend is done when it passes. `runkon-test-support` is not published to
  crates.io: add it as a git dev-dependency on the runkon repository, as that page shows.

- **Changed (breaking):** run-status writes are guarded. `WorkflowPersistence::update_run_status`
  returns `RunStatusWrite` instead of `()`: nothing leaves a terminal status (`completed`,
  `failed`, `cancelled`, `stopped`) and a `cancelling` run can only become `cancelled`; a
  refused write changes nothing and returns `RunStatusWrite::Kept { status }` with the status
  the run keeps (`WorkflowRunStatus::can_transition_to` is the shared rule). Writing
  `Cancelled` also settles the run's `waiting` step rows as `failed` with
  `step_error = "cancelled"`. The SQLite backend now returns an error for a missing run, as
  the in-memory one did. Callers must handle the result (it is `#[must_use]`); a host that
  wrote a status to reopen a finished run must go through `FlowEngine::resume` instead.
- **Changed (breaking):** `WorkflowPersistence` has two new required methods:
  `update_run_status_fenced(run_id, token, generation, status, summary, error)`, the engine's
  run-status write, fenced by owner token and generation like step writes (a stale engine
  gets `EngineError::Cancelled(LeaseLost)` and writes nothing), and
  `reopen_failed_run(run_id, token, generation)`, which `resume` uses to move a `failed` run
  back to `running`. `set_run_waiting` and `clear_run_waiting` take the lease's token and
  generation and change nothing on a mismatch. Implementors must add the two methods and
  the fence; wrappers delegate them.
- **Changed (breaking):** `GateApprovalStore::approve_gate` and `reject_gate` return
  `GateAnswer` instead of `()`. They apply only to a step that is still `waiting`; otherwise
  they write nothing (not even the actor or feedback) and return
  `GateAnswer::NotWaiting { status }`. A host answering a gate should report `NotWaiting` to
  the person who answered, since the gate was already decided, timed out or cancelled.
- **Changed (breaking):** `FlowEngine::resume` refuses a run that is `completed`, `cancelled`
  or `stopped` with an `EngineError::Workflow`, and reopens a `failed` run (a resume that
  errors before it starts leaves the run `failed` with its cause). This replaces
  0.15.0's "resuming a stopped run re-runs the stopping step": a stopped run is final, so
  start a new run once its cause is fixed. A host's `ChildWorkflowRunner::find_resumable_child`
  should offer only a failed or unfinished child: given a `completed`, `cancelled` or
  `stopped` one, `call workflow` now starts a new child run instead of resuming it
  (`WorkflowRunStatus::is_resumable` is the shared rule).
- **Changed (breaking):** when a run already ended with another status before the engine
  could finish it (a host or reaper wrote it mid-run), `FlowEngine::run` and `resume` return
  an `EngineError::Workflow` naming both statuses instead of reporting their own outcome.
- **Fixed:** the engine writes `Running` when it starts or resumes a run, so a run with no
  gate no longer reads `pending` until it ends.
- **Fixed:** a run marked `cancelling` finishes `cancelled`, even when its steps succeed; the
  engine no longer overwrites a cancel or a terminal status with its own final status.
- **Fixed:** cancelling a run at a gate no longer leaves the gate's step row `waiting`.
- **Fixed:** a run taken over by another engine while it waited at a gate keeps one gate
  row: the resumed gate reuses the waiting row instead of inserting a second one.
- **Fixed:** the SQLite backend sets `ended_at` when a run ends `stopped`.

- **Changed (breaking):** `types::WaitingOn` replaces `BlockedOn`. It has three cases:
  `Person(GateWait)` for `human_approval`, `human_review` and custom resolver gates;
  `Automatic(GateWait)` for `pr_approval` and `pr_checks`, which a resolver decides; and
  `Resource { run_id, pool: PoolKey, step, since }` for a run waiting on a resource pool.
  `GateWait` carries `run_id`, `gate_name`, `kind: GateKind`, `prompt`, `options`,
  `approvals_needed` (for `pr_approval`) and `since` (RFC 3339 UTC). `WorkflowRun.blocked_on`
  is renamed `waiting_on`, and `WorkflowPersistence::set_run_waiting` takes `&WaitingOn`.
  The SQLite column is still `blocked_on`, so host schemas need no migration; values
  stored before this release still read, as `Person` or `Automatic`, with the run's own
  id and start time. A host that reads a stored `blocked_on` value itself uses
  `WaitingOn::from_stored_json`, since `Deserialize` reads only the current shape. Hosts update their matches on the wait and find the gate's step row
  by `run_id` (which names a descendant when the wait was inherited, see below) and
  `gate_name`.
- **Changed (breaking):** a gate's kind is typed. `dsl::GateKind` (`HumanApproval`,
  `HumanReview`, `PrApproval`, `PrChecks`, `Quality`, `Custom(String)`) is parsed once
  from the `.wf` gate type and serializes as the same string, so stored definition
  snapshots still load. `GateNode.gate_type` and `GateStepInfo.gate_type` are
  `GateKind`; build one with `GateKind::parse("…")` or a variant.
  `GateResolver::gate_type() -> &str` is replaced by `gate_kind() -> GateKind`, and
  `GateResolverRegistry`'s `has_type`, `get(&str)` and `registered_types` by
  `has_kind(&GateKind)`, `get(&GateKind)` and `registered_kinds`. `ON_REJECT_GATE_TYPES`
  is removed; use `GateKind::accepts_on_reject_continue`. `WorkflowRunStep::gate_kind()`
  parses a row's stored `gate_type`.
- **Changed (breaking):** a gate is approved only when its `gate_approved_at` is set
  (`gate_approval_state_from_fields`); a `completed` gate step without it is pending.
  Hosts must answer gates through `GateApprovalStore::approve_gate` rather than writing
  the step `completed`.
- **Added:** a child run's wait shows on every ancestor in the same store. While a
  child waits, its parent, grandparent and so on are `waiting` with the child's
  `WaitingOn` (a `Person` wait over an `Automatic` or `Resource` one, then the oldest
  `since`), and they are recomputed when a child's wait clears or the child ends. Only
  `running` and `waiting` ancestors change. This needs `parent_workflow_run_id` set on
  child runs. Implementors of `WorkflowPersistence` must do the same in `set_run_waiting`,
  `clear_run_waiting`, `update_run_status`, `update_run_status_fenced` and
  `reopen_failed_run`; the trait docs give the rule.
- **Added:** `types::PoolKey`, a pool name, and `WaitingOn::Resource`, so a host can
  report a run waiting for a resource pool with `set_run_waiting`.

- **Changed (breaking):** `WorkflowPersistence` is split into five store traits in
  `traits::persistence`, and is now an empty trait with a blanket impl for every type
  that implements all five. Code that holds an `Arc<dyn WorkflowPersistence>` or a
  `P: WorkflowPersistence` bound compiles unchanged. Code that calls store methods on a
  concrete store (`InMemoryWorkflowPersistence`, `SqliteWorkflowPersistence` or your own
  type) imports the trait that defines each method, or all six with
  `use runkon_flow::traits::persistence::prelude::*;`. Implementers replace
  `impl WorkflowPersistence for T` (and `impl GateApprovalStore for T`) with impls of the
  five traits, moving each method into its trait, and add `release_lease`:
  - `RunStore`: `create_run`, `get_run`, `list_active_runs`, `update_run_status`,
    `update_run_status_fenced`, `reopen_failed_run`, `set_run_waiting`,
    `clear_run_waiting`;
  - `StepStore`: `insert_step`, `update_step`, `get_steps`;
  - `FanOutStore`: `insert_fan_out_item`, `update_fan_out_item`,
    `batch_update_fan_out_items` (still with its default body), `get_fan_out_items`;
  - `LeaseStore`: `acquire_lease`, `release_lease` (new, below), `is_run_cancelled`;
  - `GateDecisionStore`: `get_gate_approval`, `approve_gate`, `reject_gate`.
- **Changed (breaking):** `GateApprovalStore` is renamed `GateDecisionStore`. The old name
  stays as an alias (`traits::GateApprovalStore`,
  `traits::gate_approval_store::GateApprovalStore`) and is removed in the next breaking
  release.
- **Added:** `LeaseStore::release_lease(run_id, token, generation)` gives up a lease
  without waiting for it to expire, for a host or engine handing a run to another engine.
  When `token` and `generation` still hold the run it clears the owner and lease expiry
  and returns `Ok(true)`, leaving the run's status and generation unchanged; the next
  `acquire_lease`, by any token, takes the run at once at the next generation, so writes
  fenced by the released lease fail with `LeaseLost`. A stale holder's release (another
  token, or an older generation) and a release of a missing run change nothing and return
  `Ok(false)`. Both backends implement it.
- **Changed (breaking):** every step kind emits `EngineEvent::StepStarted` and
  `StepCompleted`, not only `call` steps, and `StepCompleted` gains
  `status: WorkflowStepStatus` (`succeeded` stays, and is `status == Completed`). Sinks
  that build the variant or match all its fields add `status` or `..`. The rules:
  - one `StepStarted` per attempt, after the step row is written, and one
    `StepCompleted` with the terminal status (`Completed`, `Failed`, `TimedOut`,
    `Stopped`, or `Skipped` for a `call workflow` whose child stopped under
    `on_child_stop = continue`); a failed `call` now emits `StepCompleted` too. A retry
    emits `StepRetrying` and then a new `StepStarted`;
  - `script`, quality gates, dry-run gates and `call workflow` steps emit like `call`;
  - a human or custom gate emits `StepStarted` when it starts waiting and `StepCompleted`
    when the engine sees it approved, rejected or timed out. A gate resumed on its waiting
    row emits no second `StepStarted`. A waiting gate settled because its run was
    cancelled, or answered while no engine was running it, emits no `StepCompleted`;
  - a `parallel` block emits a `StepStarted` before its calls and a `StepCompleted`
    (`Completed` when `min_success` is met, `Failed` otherwise) after them, named
    `parallel(<label>, …)` from its calls; each call emits its own events;
  - a `foreach` step emits for its row (`foreach:<name>`), and each item's child run
    emits for its own steps under the child run's id, as a `call workflow` child does;
  - a step skipped by its `if`, a missing `optional` target, and a step already completed
    on resume emit nothing.

## 0.15.0 — Breaking

- **Added:** a stop outcome, separate from failure, for a workflow that refuses to go on
  on purpose. A script step stops its run by exiting non-zero with
  `FLOW_STOP: <reason>` as the last non-empty line of its stderr
  (`constants::STOP_MARKER`); a plain non-zero exit still fails. A workflow can also say
  `stop "reason"` (with `{{var}}` substitution; nest it in `if` / `unless` to make it
  conditional; not allowed inside `always`). The stopping step is recorded `stopped`, is
  never retried and ignores `on_fail`, the `always` block runs with
  `workflow_status = "stopped"`, and the run ends `WorkflowRunStatus::Stopped` with the
  reason in its `error`. The engine emits `EngineEvent::RunStopped { reason }` instead of
  `RunCompleted` and puts a `RunStopCause` in `WorkflowResult.extensions`;
  `all_succeeded` is `false`. If a step had already failed earlier in the run, the run
  still ends `failed`. A `call workflow` whose child stopped stops its parent with the
  child's reason, unless the call says `on_child_stop = continue`, which records the
  step `skipped` and goes on. Resuming a stopped run re-runs the stopping step, as for a
  failed one. A DSL `stop` records no step row, so a resume re-evaluates its condition.
- **Changed (breaking):** `WorkflowRunStatus`, `WorkflowStepStatus`, `EngineError` and
  `dsl::WorkflowNode` gain `Stopped` / `Stopped` / `Stopped(RunStopCause)` / `Stop(StopNode)`
  variants; exhaustive matches must handle them. `CallWorkflowNode` has a new
  `on_child_stop: OnChildStop` field (serde default `stop`); add it to struct literals,
  for example `on_child_stop: Default::default()`. `workflow_status` in an `always`
  block can now be `"stopped"`, and `constants::TERMINAL_STATUSES_SQL` includes
  `'stopped'`.
- **Changed (breaking):** `create_canonical_schema` records schema version 3: it rebuilds
  runkon-made `workflow_runs` and `workflow_run_steps` tables in place so their status
  CHECKs admit `'stopped'` (keeping rows, host-added columns, indexes and triggers), and
  like the v2 rebuild it must be called outside a transaction. `CANONICAL_SCHEMA_DDL`
  has the wider CHECKs. Hosts with their own schema must widen both status CHECKs to
  admit `'stopped'` themselves before upgrading, or a run that stops fails to write its
  status. A host's `ChildWorkflowRunner::find_resumable_child` should treat a stopped
  child as resumable so a resume reaches the stopping step inside it.

- **Added:** a cost ceiling on `while` and `do … while` loops. `max_cost_usd = 8` (or
  `"7.50"`, or an input template such as `"{{budget}}"`, where an empty value means no
  ceiling) caps what the loop spends, child runs included, and `on_max_cost = fail |
  continue` (default: the loop's `on_max_iter`) says what reaching it does. The spend is
  checked at each iteration boundary, never mid-step, so one iteration can overshoot.
  `fail` ends the run with a reason giving the ceiling and the spend; `continue` leaves
  the loop and adds the `over_budget` marker (`dsl::LOOP_OVER_BUDGET_MARKER`) to the
  loop's condition step, so `if review.over_budget { … }` can follow, and records a
  completed step row `<step>.<marker>:over_budget` with the new role `loop`
  (`constants::STEP_ROLE_LOOP`) so a resumed run doesn't enter the loop again. Steps
  that report no cost add nothing, and a loop without the key behaves as before. Like
  `max_iterations`, a resumed loop that failed on the ceiling starts a fresh cost budget,
  because only steps that run again count. The workflow-level `max_cost_usd` header key
  is not part of this change.
- **Changed (breaking):** `dsl::WhileNode` and `dsl::DoWhileNode` have two new fields,
  `max_cost_usd: Option<String>` and `on_max_cost: Option<OnMaxIter>` (serde default
  `None`); add `max_cost_usd: None, on_max_cost: None` to struct literals.
- **Changed (breaking):** the `workflow_run_steps.role` CHECK in `CANONICAL_SCHEMA_DDL`
  admits `'loop'`, and `create_canonical_schema`'s schema version 3 rebuild also widens
  a runkon-made steps table's role CHECK to admit it (only when the table holds
  runkon's exact earlier CHECK text; like the rest of the v3 rebuild, call it outside a
  transaction). Hosts with their own schema must also widen their role CHECK to admit
  `'loop'`, or a loop that leaves on its cost ceiling with `on_max_cost = continue`
  fails to write its step row.

## 0.14.0 — Breaking

- **Added, runkon-flow-executors:** `correction::run_agent_step`, which runs an agent step through
  `run_agent_resuming_prior` and builds its `ActionOutput`: the run's metrics plus the
  correction, recovery and `FLOW_OUTPUT` warning metadata on success, an error with the
  run's result text otherwise. The Claude (`runkon-anthropic`) and Gemini
  (`runkon-google`) executors now both call it instead of carrying their own copy, with
  no change in what they record.

- **Changed (breaking):** a block key that its construct doesn't read is now a parse
  error instead of being silently ignored: `meta`, `call`, `call workflow`, `script`,
  gates (quality gates and the others have separate key sets), `parallel` and its calls,
  `foreach`, `while` and `do … while`. The error names each unknown key, the construct
  and the keys it allows, like plain `do`'s. A typo, or a key from a newer engine read by
  an older one (conductor 0.27.5 dropped `on_reject = continue` this way), now fails at
  parse and validate time. Audit of 111 workflows across conductor's registered repos and
  the pipeline base: only creep's `cre_extract_tables.wf` (`inputs` on an agent `call`,
  already ignored) is affected.

## 0.13.1 — Fixed

- **Fixed:** with `on_reject = continue`, a gate rejected through `reject_gate` (a person
  in a host, or the engine recording a resolver's rejection) on `SqliteWorkflowPersistence`
  stayed `failed` although the run went on: the terminal-update fence refused the engine's
  `completed` write. That write may now replace a rejected gate row (`failed`, a rejecter
  in `gate_approved_by`, no `gate_approved_at`), so the gate shows completed with the
  `rejected` marker and a resume doesn't ask again. Any other terminal row is still
  never overwritten.

## 0.13.0 — Breaking

- **Added:** `InputDecl::value_when_absent` (the input's `default`, else `"false"` for a
  boolean, else none) and `dsl::fill_declared_inputs`, which applies a workflow's input
  declarations to a run's values: a missing required input is an error, any other missing
  input gets its absent value, supplied values are kept. `apply_workflow_input_defaults`
  and `resolve_child_inputs` both use it, so a workflow's own inputs and a child call's
  inputs follow one rule. No behaviour change.

- **Added:** `on_reject` on `human_approval` and `human_review` gates, mirroring
  `on_timeout`: `fail` (the default, today's behaviour) or `continue`. With `continue`, a
  rejection completes the gate step with the `rejected` marker (`markers_out`
  `["rejected"]`, result `gate rejected (continuing)`) instead of failing the run, and the
  workflow goes on. The row keeps the rejection's `gate_approved_by` and `gate_feedback`
  and has no `gate_approved_at`, which tells it from an approval; `GateResolved { approved:
  false }` is emitted as before. The feedback is readable like an approval's
  (`{{gate_feedback}}`, `{{<gate>.feedback}}`), `if <gate>.rejected` branches on it, and
  resume restores it. In a loop, a later approval or continued timeout clears an earlier
  `rejected`. `on_reject` is a parse error on quality gates, and `continue` is a parse and
  validation error on every other gate type; `if <gate>.rejected` validates only on a gate
  with `on_reject = continue`.
- **Changed (breaking):** `GateNode` has a new `on_reject: OnReject` field
  (`#[serde(default)]`, so stored definition snapshots still load). Code that builds a
  `GateNode` must set it; `Default::default()` keeps today's behaviour. New exports:
  `dsl::OnReject`, `dsl::GATE_REJECTED_MARKER`, `dsl::ON_REJECT_GATE_TYPES`.

## 0.12.0 — Breaking

- **Fixed:** an engine whose lease was taken over can no longer insert a step row.
  `insert_step` is now fenced by lease generation, like `update_step`, closing the window
  between a lease check and the next step's insert. A refused insert cancels the run with
  `LeaseLost`.
- **Changed (breaking):** `NewStep` has a new required `generation: i64` field. A host
  implementing `WorkflowPersistence` must write the row only when it equals the run's
  current `generation`, checked atomically with the insert, and return
  `EngineError::Cancelled(CancellationReason::LeaseLost)` without writing otherwise. A
  missing run stays an error. SQL backends can use
  `INSERT … SELECT … WHERE (SELECT generation FROM workflow_runs WHERE id = ?) = ?` and
  treat zero affected rows as `LeaseLost`. The built-in SQLite and in-memory backends do
  this.

- **Added:** `optional = true` on `call` and `call workflow`, for pipeline hooks. When no
  definition of the target is found in any search root, the step is recorded `skipped`
  (no child run, no markers), at run time, in dry runs and on resume. A present target
  runs like any other call, with the same inputs, resume, depth limit and
  `retries`/`on_fail`. Presence is checked again on resume, so a hook added since the
  first run does run. The key is a parse error on any other construct.
- **Added:** `ChildWorkflowRunner::child_workflow_exists`, `ActionExecutor::definition_exists`
  and `ActionRegistry::definition_exists`, which the engine asks whether an optional
  target exists. A named executor counts as present. Their defaults return an error, so a
  host must implement them before it can use optional calls; an error fails the step
  (`on_fail` applies) rather than skipping it. Also added: `dsl::collect_optional_agent_names`,
  `dsl::WorkflowLoadError` and `ValidationReport::info`, where validation lists the
  optional targets it did not find. A present optional target is still fully validated
  (inputs, cycles, depth, sub-workflow contents).
- **Changed:** `collect_agent_names` no longer includes the agent of an optional call, so
  a host's "Missing agent definitions" check passes for an unfilled hook. An `on_fail`
  agent is still included.
- **Changed (breaking):** the loader passed to `validate_workflow_semantics` and
  `detect_workflow_cycles` returns `Result<WorkflowDef, WorkflowLoadError>`, and
  `load_workflow_by_name` and `load_workflow_layered` return `WorkflowLoadError`. Map
  "not found" to `WorkflowLoadError::NotFound`; anything else is `Invalid`. `String`
  converts to `Invalid`. `ValidationReport` has a new `info` field, `ValidationContext` a
  new `agent_exists` field (`None` skips the optional-agent check), and `CallNode` and
  `CallWorkflowNode` a new `optional` field.
- **Added, runkon-flow-executors:** `find_agent`, the lookup-only half of `load_agent`
  (same search order and root-escape checks, returns `Ok(None)` when no file exists), for
  implementing `definition_exists` and `agent_exists`.

- **Added:** layered lookup across host fallback roots. A host supplies one ordered list
  (`runkon_flow::lookup::FallbackRoots`) through the new `RunContext::fallback_roots()`
  (default: empty), and `call workflow` children inherit it with the shared run context.
  The roots are searched after the worktree and repo for agents, prompt snippets, scripts
  and workflows. The first match wins, so a repo file shadows a fallback file at the same
  relative path. A fallback root mirrors a repo root (it contains `<config_dir>/`). A hit
  in a fallback root must stay inside that root, symlinks included, or the lookup fails.
  New helpers: `PipelineLayers` (with `LayerOrigin` and `ResolvedFile` for provenance),
  `load_workflow_layered`, `load_workflow_defs_layered`, `script_search_roots`,
  `make_layered_script_resolver`, `DirectoryWorkflowResolver::with_fallback_roots`,
  `resolve_script_path_checked`, `RunContext::repo_path` and `RunContext::config_dir`
  (defaulted; run-time script lookup uses them so it matches validation),
  `FlowEngineBuilder::workflow_dir_with_fallbacks` (so `FlowEngine::validate` resolves
  children through the same layers) and `NoopRunContext::with_fallback_roots`, `with_repo_path` and `with_config_dir`. Recording
  which layer a step's definition came from is not persisted yet.
- **Changed:** a script step whose non-templated `run` path is missing from the working
  directory now runs the file found through the same layers validation uses (worktree,
  repo and fallback roots, each with its `<config_dir>/scripts` subdir). A candidate that
  exists but escapes its root (or is a dangling symlink) fails the step with the path and
  cause, and so does a script-shaped `run` (relative, one token, containing `/` or ending in
  a script extension such as `.sh`) that no layer has: the error lists the roots searched.
  Other values (`make`, `echo hi`) still run as written. The script still runs with the
  worktree as its working directory, so a script from a fallback root must locate its
  siblings with `$(dirname "$0")`, not a working-directory-relative path.
- **Changed (breaking), runkon-flow-executors:** `load_agent` and
  `load_and_concat_snippets` take a `fallback_roots: &FallbackRoots` argument, and
  `BuildPromptParams` has a new required `fallback_roots` field. Pass
  `&FallbackRoots::default()` for the old behaviour. Explicit snippet paths now also
  reject `..` components and are searched in the fallback roots after the repo.
- **Changed (breaking), runkon-google:** `GeminiAgentContext` has a new required
  `fallback_roots` field. Use `FallbackRoots::default()` for the old behaviour.
- **Changed:** a host's `schema_resolver` should be built on `PipelineLayers` so schemas
  resolve repo-first and then through the fallback roots like every other pipeline file.

## 0.11.1 — Fixed

- **Fixed (security):** `load_and_concat_snippets` in `runkon-flow-executors` no longer
  follows a by-name prompt snippet (`<config_dir>/[workflows/<wf>/]prompts/<name>.md`)
  that is a symlink, or sits under a symlinked directory, resolving outside the worktree
  and the repository. Such a snippet is now an error ("... escapes the base directory"),
  the same check agent files already had. Symlinks that stay inside either base still
  work.
- **Changed:** `load_agent` rejects an agent name or workflow name that contains `/`,
  `\`, `..` or NUL with an "invalid characters" error. Before, such a name led to a
  not-found error or was caught by the containment check.

- **Fixed:** `find_run_failure_cause`, and so a failed run's `RunFailureCause` and the
  cause appended to a parent's `call workflow` error, no longer cites an earlier
  attempt's failure after a resume when the host keeps that attempt's step rows. Of
  several rows for one step occurrence it now uses the most recent (by `started_at`,
  then `retry_count`, then row id) instead of the one with the highest `retry_count`.
  A step that failed before the resume and succeeded after it is no longer reported,
  and the result no longer depends on the order the host returns rows.

- **Fixed:** when a child workflow run is user-cancelled (`Cancelled(UserRequested)`)
  under a `call workflow` or `foreach` step, the parent run now ends `cancelled` instead
  of `failed`. The step is not retried, `on_fail` does not run, later steps do not run,
  and the "Step failed after N attempts" and "finished with failures" lines no longer
  appear. A child that fails, or whose step times out, still fails the parent step. An
  external cancel during `foreach` also ends the run `cancelled`.
- **Added:** `RunCancellationCause`, which the engine puts in `WorkflowResult.extensions`
  when a run finishes cancelled.
- **Fixed:** the `RunCancelled` event's reason is the body's cancel reason (for example
  `Timeout`) when the run token itself was not cancelled, instead of always being
  `UserRequested(None)`.

## 0.11.0 — Breaking

- **Fixed:** a literal `{{` no longer pairs with the next `}}` and deletes the text
  between them. `{{` is a placeholder only when the text up to the next `}}` is a
  variable name (`[A-Za-z_][A-Za-z0-9_.-]*`, spaces trimmed). Text such as `{{...}}`,
  `{{<gate>.feedback}}`, `{{item.*}}` or a lone `{{` is now kept literally, where it used
  to be stripped along with everything up to the next `}}`. The rule applies in every
  path: agent prompts and snippets (runkon-flow-executors), script `run` and `env`, gate
  prompts, and `call workflow` and `foreach` inputs. An unknown well-formed `{{name}}`
  behaves as before.
- **Changed:** prompts that relied on the old stripping now show that text, and
  `{{ name }}` with spaces now resolves.
- **Added:** `{{#if name}} … {{else}} … {{/if}}` conditional blocks (nestable; true when
  the variable is set and non-empty; unbalanced tags are kept literally) in every
  substitution path, where the markers used to be stripped and the body always shown.
  Also added `prompt_builder::is_variable_name` and `prompt_builder::substitute_with`.

- **Fixed:** a run waiting at a gate now has status `waiting`, with `blocked_on`
  describing the gate (`human_approval`, `human_review`, `pr_approval`, `pr_checks`, or
  the new generic `gate` variant for other gate types). After approve, reject or timeout
  it returns to `running`, or to a terminal status, with `blocked_on` cleared. A resumed
  run no longer stays `waiting` after skipping an already-decided gate. A gate decision
  no longer overwrites a `cancelling` written while the gate waited. The in-memory
  backend's `update_run_status` now clears `blocked_on`, like SQLite.
- **Changed (breaking):** `WorkflowPersistence` gains the required methods
  `set_run_waiting` and `clear_run_waiting`; hosts with their own implementation must add
  them. `BlockedOn` gains the `Gate { gate_name, gate_type, prompt, options }` variant, so
  exhaustive `match`es on it must handle the new case.

- **Fixed:** a `parallel` branch whose action executor returns `Cancelled(UserRequested)`
  now cancels the run. Siblings stop before their next attempt, the block returns
  `Err(Cancelled)`, and the run ends `cancelled` instead of `failed`, without the
  `only N/M succeeded` and `finished with failures` warnings. An external cancel that
  lands while a parallel block is running also ends the run `cancelled`.

- **Fixed:** a script step's `env` that references a declared workflow input which should
  have a value (required, has a `default`, or boolean) but is missing from the run's inputs
  now fails the run at start with `unresolved variable {{name}} in env KEY of step <step>`.
  It used to reach the script as an empty string. Dry runs are checked too. Optional inputs
  with no default, and unknown names, behave as before.
- **Added:** `executors::script::check_script_env`, `check_workflow_script_env` and
  `UnresolvedEnvVar` let hosts run the check without executing anything, and
  `prompt_builder::placeholder_names` lists the `{{name}}` variables in a template.

## 0.10.0 — Breaking

- **Added:** `ScriptEnvProvider::script_log_path` (default `None`). When a host returns a
  path, a script step's stderr and the stdout outside its `FLOW_OUTPUT` block are written
  there as a log of about 64 KiB, with a `--- stderr ---` and a `--- stdout (outside
  FLOW_OUTPUT) ---` section (only non-empty ones). The oldest bytes are dropped and the
  section starts with `… [truncated N bytes]`. The log is written on success, non-zero
  exit, timeout and output-parse failure, once per attempt, and its path is recorded in
  the step row's `output_file` column. `{{prior_output_file}}` is unaffected.
- **Changed:** a failed script step's error now keeps the last 2000 characters of stderr
  instead of the first. Script output capture is bounded: stderr keeps the last 64 KiB
  and stdout the last 1 MiB, so a `FLOW_OUTPUT` block cut by that cap fails to parse.
- **Changed (breaking):** `StepUpdate` gains a public `output_file` field, persisted on
  terminal updates (`None` keeps the stored value). Hosts that build `StepUpdate` with a
  struct literal must add `output_file: None`.

- **Fixed:** a `script` step's `retries = N` and `on_fail = <agent>` were accepted and
  silently ignored. A failing script (non-zero exit, timeout, or an unparseable
  `FLOW_OUTPUT` block) is now retried up to N times, each attempt recorded as its own step
  row as for `call`. After the last failure the `on_fail` agent runs with `{{failed_step}}`,
  `{{failure_reason}}` and `{{retry_count}}` set. `on_fail = continue` is unchanged.

- **Fixed:** a `foreach` step's `inputs` values now substitute `{{item.id}}`, `{{item.ref}}`,
  `{{item.<key>}}` and the parent's `{{name}}` variables for each item before the child
  workflow starts. Before, the child got the placeholder text literally. An unknown
  `{{name}}` stays literal. The raw `item.*` input keys are still passed.

- **Fixed:** a gate's `prompt` now substitutes `{{name}}` workflow variables (inputs,
  engine variables, prior steps' FLOW_OUTPUT fields, gate feedback) when the gate starts,
  so the stored gate prompt, the resolver's `GateParams.prompt` and anything a host shows
  from them carry the resolved text. An unknown `{{name}}` stays literal.

- **Fixed:** if another engine resumed a run while the original engine was still polling a
  gate (as a host does when it approves and resumes from another process), the original
  engine could run the step after the gate a second time and leave its row `running`. A
  gate now stops polling once its lease is lost and checks that its engine still holds the
  run's lease before acting on a decision.
- **Fixed:** an engine that loses a run's lease no longer writes `Cancelled` over the
  terminal status the new owner set.

- **Fixed:** a gate decided without feedback (an approval, a rejection, a dry-run
  approval, or a timeout that continues) no longer leaves an earlier gate's feedback in
  `{{gate_feedback}}`. It is now always the most recent gate's value, also after a resume,
  and a resume now restores a gate's selections as a live run does.
- **Added:** `{{<gate-name>.feedback}}` reads a specific gate's feedback, or its joined
  selections, and is empty when that gate had neither.
- **Changed (breaking):** `ExecutionState` has a new public field, `gate_feedback_by_gate`.
  Hosts that build it with a struct literal must add `gate_feedback_by_gate:
  Default::default()`.

- **Added:** `meta { trigger = scheduled }` takes a schedule: `every = "<duration>"` or
  `cron = "<5-field cron>"` (exactly one), and an optional `timezone`. It is validated at
  parse time and exposed as `WorkflowDef::schedule` (`Schedule` / `ScheduleSpec`). runkon
  never runs it; the host does.
- **Changed:** a scheduled trigger without a schedule, with both `every` and `cron`, or a
  schedule field on a `manual` or `pr` workflow is a parse error naming the workflow. The
  "not implemented in v1" warning is no longer logged for `scheduled`.
- **Changed (breaking):** `WorkflowDef` gains a public `schedule: Option<Schedule>` field.
  Hosts that build `WorkflowDef` with a struct literal must add `schedule: None`.
  Serialised defs without the field still deserialise.

## 0.9.0 — Breaking

- **Changed (breaking):** `runkon-flow-executors`' `agent_loader` no longer hard-codes the
  `.conductor/` directory. Agents and prompt snippets are searched under a configurable
  root, the new validated `ConfigDir` type, which defaults to `.runkon`
  (`DEFAULT_CONFIG_DIR`). `load_agent` and `load_and_concat_snippets` take a `&ConfigDir`,
  and `BuildPromptParams` has a new required `config_dir` field. The search order is
  unchanged (workflow-local, then shared; worktree before repo). To keep the old layout,
  pass `ConfigDir::new(".conductor")?`. `ConfigDir::new` rejects empty, absolute, `.` and
  `..` paths.
- **Changed:** "agent not found" and "prompt snippet not found" errors list the paths
  actually searched under the configured root, and the base directories.

- **Changed (breaking):** removed `FlowEngineBuilder::script_env_provider()`, deprecated
  since 0.7.1-alpha. It had no effect; script steps take their provider from
  `RunInput.script_env_provider` / `ChildRunInput.script_env_provider`. To upgrade,
  delete the call.
- **Added:** `FlowEngine::validate_with(def, &ActionRegistry, &ItemProviderRegistry)`
  validates a workflow against the registries a host passes to `RunInput` /
  `ChildRunInput`, using the engine's gate resolvers and workflow resolver. It is the
  same check `run_workflow` / `run_child` apply, so executors no longer need to be
  registered on the builder just for pre-flight validation.
- **Changed (docs):** the ownership split is now documented. The builder holds the
  engine-wide hooks (gate resolvers, workflow resolver, event sinks); `RunInput` /
  `ChildRunInput` hold the per-run registries. The builder's `.action()`,
  `.action_fallback()` and `.item_provider()` serve `validate()` only.

- **Added:** a `require_output` option on `call` and on each `call` inside `parallel`
  (`require_output = true|false`). When it is in effect and the executor reports
  `metadata_keys::OUTPUT_WARNING` (the agent ended without a parseable `<<<FLOW_OUTPUT>>>`
  block), the attempt fails with the warning as its error, and `retries` / `on_fail`
  (or, in `parallel`, per-call `retries` and `fail_fast` / `min_success`) apply.
  `require_output` on a `script` step is a parse error.
- **Added:** `CallNode::require_output` and `ParallelNode::call_require_output`, both
  serde-defaulted. Code that builds these structs with literals must add
  `require_output: None` / `call_require_output: HashMap::new()`.
- **Changed (behaviour):** a step with an output schema (`output = …`, including one
  from a `do` block or a `parallel` block) now fails by default when its executor
  reports `OUTPUT_WARNING`. With the bundled executors that happens when the agent
  produced no result text; before, the step completed with empty markers and the
  warning as its `step_error`. Set `require_output = false` to keep the old behaviour.
  Hosts that worked around this in an adapter, such as conductor-ai's
  `schema_output_missing`, can drop the workaround.

- **Added:** `helpers::flow_output_block_line`, the 1-based line of a result text on
  which the `<<<FLOW_OUTPUT>>>` block that `find_flow_output_block` returns begins, so
  hosts no longer recompute it.
- **Added:** `runkon_flow_executors::{OutputError, AgentError}`. A FLOW_OUTPUT failure
  is typed as `OutputError::Missing`, `InvalidJson` or `Validation` (the last two carry
  `block_line`), and `AgentError::Output` wraps it with the number of correction
  attempts, so hosts can match on the failure instead of on the message. The message
  text is unchanged.
- **Changed (breaking):** `parse_structured_output` and `interpret_agent_output` return
  `OutputError`, and `run_agent_with_output_correction` and
  `runkon-google`'s `GeminiAgentExecutor::execute` return `AgentError`, instead of
  `String`. To keep the old behaviour, use `.map_err(|e| EngineError::Workflow(e.to_string()))`
  or `String::from(e)`.

- **Added:** on resume, the first attempt of an agent step whose earlier attempt failed
  carries `PriorStepAttempt` (the failed attempt's `child_run_id` and error) in
  `ActionParams.extensions`, so an executor can reuse that attempt's output instead of
  re-running it. A run whose only recorded steps failed now resumes with that context
  too. New metadata key `output_recovered_from_run`.
- **Fixed:** `InMemoryWorkflowPersistence::update_step` no longer clears a step's
  `child_run_id` when the update has none, matching the SQLite backend.

- **Fixed:** a `parallel` block now saves each branch's row (status, `ended_at`,
  `context_out`, `markers_out`, `structured_output`) when that branch finishes, instead
  of after the slowest sibling. A host recovery pass, such as conductor's
  `recover_stuck_steps`, can no longer mark finished branches as completed with NULL
  outputs and one shared `ended_at`. In addition, when
  `SqliteWorkflowPersistence::update_step` finds a step already `completed` with NULL
  outputs, it fills them in from the engine's write and logs a `warn`, where it used to
  drop the write at `debug`.

- **Fixed:** the canonical SQLite schema's `workflow_run_steps.role` CHECK now accepts
  every role the engine writes (`actor`, `reviewer`, `gate`, `workflow`, `script`,
  `foreach`, plus the legacy `agent`). Before, a host on runkon's own schema could not
  record a `call`, `parallel` or `script` step. The column default stays `'agent'`.
- **Breaking:** `create_canonical_schema` now creates `runkon_flow_schema_versions`. When
  it finds the pre-0.9 role CHECK, it rebuilds `workflow_run_steps` in place, keeping
  rows, indexes and host-added columns. That rebuild must run outside an open
  transaction and returns an error otherwise. Tables with a different CHECK (such as
  conductor's) are left untouched. `runkon_flow_schema_versions` is not part of
  `CANONICAL_SCHEMA_DDL`, so hosts that mirror the const get a different schema from hosts
  that call the function, and its name differs from the `runkon_flow_schema_history`
  table older conductor-ai databases carry from refinery, so the two never collide. Hosts
  that mirror `CANONICAL_SCHEMA_DDL` in their own migrations must widen the CHECK
  themselves. #131 will decide how canonical schema changes reach hosts.

## 0.8.2 — Breaking

- **Fixed:** a waiting gate now polls its registered `GateResolver`. `Approved` and
  `Rejected` results are recorded with `approve_gate` / `reject_gate` as
  `gate_resolver:<gate type>` and release or fail the gate like a manual decision. A
  recorded manual decision still wins. This makes `pr_checks` / `pr_approval` gates resolve
  on their own, including in resumed and child runs.
- **Added:** `GateResolver::poll_interval()` (default `None`, meaning the loop's
  `poll_interval`) to throttle resolver polls, and `GateResolverRegistry::get`.
- **Changed (breaking):** `ExecutionState` has a new `gate_resolvers` field. Struct literals
  need `gate_resolvers: Default::default()`; the engine fills it in on every run.

- **Fixed:** resuming a run whose `do … while` or `while` loop (with `on_max_iter = fail`)
  failed by reaching `max_iterations` now gives the loop a fresh budget of
  `max_iterations` iterations, continuing from the next iteration, instead of failing
  again at once. This also applies when the loop is in a `call workflow` child resumed
  through `ChildWorkflowRunner::resume_child`. Resumes after other failures keep the
  original budget, and `on_max_iter = continue` loops are unchanged.

## 0.8.1 — Fixed

- **Fixed:** `SqliteWorkflowPersistence::insert_step` stores `retry_count` 0 for a step
  inserted with `retry_count: None` (pending steps, including every waiting human gate),
  instead of NULL. In 0.8.0-alpha those inserts failed with
  `NOT NULL constraint failed: workflow_run_steps.retry_count` on any SQLite host, so a
  workflow that reached a gate could not continue.

## 0.8.0 — Breaking

- **Added:** a failed `call workflow` step now records the child's failing step and its
  error in its `step_error`/`result_text`, e.g.
  `Sub-workflow 'review-pr' failed: submit-review: <error>`. Nested calls chain, so the
  top-level step names the leaf step. The appended cause is truncated to 2000 characters.
  Hosts no longer need to walk `child_run_id` to show the cause.
- **Added:** `RunFailureCause { step_name, error }` is inserted into
  `WorkflowResult.extensions` when a run ends failed, and
  `engine::find_run_failure_cause` looks the cause up from a run's steps.
- **Changed:** hosts that match the exact text `Sub-workflow '<name>' failed` should match
  on the prefix instead.

- **Fixed:** human gate steps are stored with `gate_type`, `gate_prompt`, `gate_timeout`
  and the resolved `gate_options`, written in the same insert as the step. Hosts no longer
  need a persistence decorator for this, so conductor-ai's `GateMetadataPersistence` can be
  removed.
- **Fixed:** a gate whose `options` step reference cannot be resolved now fails before a
  waiting step or `GateWaiting` event is recorded, instead of leaving an orphaned row.
- **Changed (breaking):** `NewStep` has a new `gate: Option<GateStepInfo>` field. Struct
  literals must add `gate: None`. Custom `WorkflowPersistence` backends should store it:
  `gate_timeout` as `GateStepInfo::timeout_text()` (`"{secs}s"`) and `gate_options` as
  `GateStepInfo::options_json()` (a `[{"value","label"}]` JSON array). Both are derived
  by `NewStep::gate_columns()`, which backends can use directly.
- **Changed:** a `StepRef` gate option whose value is not a JSON string is now an error
  naming the gate, step, field and key, instead of being silently dropped.

## 0.7.2 — Fixed

- **`script` steps no longer inherit the host's stdin.** The step's stdin is `/dev/null`,
  so it cannot consume data meant for the host, such as an MCP server's JSON-RPC stream.
  A script that read stdin now reads EOF immediately.
- **Resume matches steps by occurrence within an iteration.** A workflow that runs the
  same `call`, `call workflow`, `gate`, `script` or `foreach` twice in one iteration
  used to skip the second run when interrupted between them, and conditions saw the
  first run's markers. The n-th time a step name runs in an iteration now matches the
  n-th recorded run of that name, so the second run executes and its markers are used.
  Existing workflows need no edits.
- **Changed:** `ResumeContext` is now `#[non_exhaustive]`, so struct-literal construction
  no longer compiles. Build it with `ResumeContext::from_steps` (pass the run's saved
  steps, of every status) or `ResumeContext::default()`.
- **Changed (breaking):** `ResumeContext::step_map` is no longer a public field, so
  `ctx.step_map[..]` no longer compiles. Call `ctx.step_map()` instead: a deprecated
  read-only accessor that returns an owned map of the latest completed row per
  `(name, iteration)`. Writing to it has no effect, and resume no longer reads it.
- **Added:** `engine::claim_completed_step`, `engine::restore_step_row` and
  `engine::restore_call_workflow_step_row`. An executor claims a step once per run of it,
  then restores the claimed row.
- **Deprecated:** `engine::should_skip`, `restore_step`, `restore_completed_step` and
  `restore_call_workflow_step`. They act on the next unclaimed run and never advance it.

## 0.7.1 — Fixed

- **A one-line `<<<FLOW_OUTPUT>>> {...}` with no end marker is no longer ignored.**
  `find_output_block_marker` now matches a line that starts with an opening marker,
  followed by anything. A script step that prints this form fails with "could not be
  parsed (invalid JSON or missing <<<END_FLOW_OUTPUT>>>)" instead of completing with
  `markers: []`, and an agent step gets an `OUTPUT_WARNING`. Scripts that used this form
  must print the block over three lines with `<<<END_FLOW_OUTPUT>>>`.
- **Output-block markers count only at the start of a line.** A `<<<FLOW_OUTPUT>>>` or
  `<<<END_FLOW_OUTPUT>>>` quoted inside the block (for example in a JSON string value)
  was taken for the real start or end, so valid output was rejected. Both markers may
  be indented, but nothing else may precede them on their line. This applies to
  `parse_flow_output` and to `runkon-flow-executors`' `extract_output_block` /
  `parse_structured_output`, which now share the new `helpers::find_flow_output_block`.
- **Added:** `helpers::find_flow_output_block` (the contents of the last complete block)
  and `helpers::find_block_start` (the offset of the last real start marker).
- **Deprecated:** `runkon_flow_executors::output::find_flow_output_start`. Use
  `runkon_flow::helpers::find_flow_output_block`, which also finds the end marker.
- **Deprecated:** `FlowEngineBuilder::script_env_provider()`. The engine never used it, and
  script steps always got the provider from `RunInput.script_env_provider` /
  `ChildRunInput.script_env_provider`. A host that set it only on the builder was getting
  `NoOpScriptEnvProvider` behaviour; pass the provider in `RunInput` instead. It will be
  removed in the next breaking release.

- **Added:** `metadata_keys::OUTPUT_CORRECTION_ATTEMPTS`. Agent executors set it on a step
  when its structured output needed in-session corrections before passing validation.

## 0.7.0 — Breaking

- **Script steps receive workflow inputs as `FLOW_<NAME>` instead of `CONDUCTOR_<NAME>`.**
  The prefix comes from the new `ScriptEnvProvider::input_env_prefix()`, which defaults
  to `DEFAULT_INPUT_ENV_PREFIX` (`"FLOW_"`). To keep the old names, override it to return
  `"CONDUCTOR_"`. Existing `ScriptEnvProvider` implementations still compile; only the
  runtime prefix changes.
- **An invalid input prefix refuses the run.** The prefix must be empty, or an ASCII
  letter or `_` followed by letters, digits or `_`. The engine checks it before taking
  the lease or running any step, and returns `EngineError::Workflow`.
- **Input-derived env var names can't set security-sensitive variables** (`PATH`,
  `GH_TOKEN`, `LD_PRELOAD`, …), matching the existing rule for the `env = { ... }` block.
- **Added:** `ScriptEnvProvider::input_env_prefix()`, `validate_input_env_prefix` and
  `DEFAULT_INPUT_ENV_PREFIX`, re-exported from the crate root.
- **Added:** `metadata_keys::OUTPUT_WARNING`. When a completed `call` or `parallel` step's
  executor sets it, the engine logs a warning and stores the message as the step's
  `step_error`. The agent executors in `runkon-anthropic` and `runkon-google` set it
  when an agent ends without a parseable `<<<FLOW_OUTPUT>>>` block.
