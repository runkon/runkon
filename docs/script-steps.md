# Script steps: live log and progress

A `script` step runs a shell command. While it runs, its output reaches the step's log as
it comes, and the script can say how far it is with progress lines. The first part of
this page is for people who write scripts; the second is for hosts that embed
runkon-flow.

## For script authors

### The log

When the host keeps logs for script steps, the log is written while the script runs, not
only when it ends. A script that runs for 15 minutes shows its output at minute 1.

While the script runs, the log is chronological. Each run of lines from one stream starts
with a header:

```
--- stdout ---
building
--- stderr ---
warning: cache miss
--- stdout ---
built 12 targets
```

When the script ends, on every outcome (success, non-zero exit, timeout, stop), the log
is rewritten in its final form: a `--- stderr ---` section, then a
`--- stdout (outside FLOW_OUTPUT) ---` section, only the non-empty ones.

- **Size.** The log is capped at about 64 KiB. While the script runs, a log that would
  pass the cap is rewritten from its newest half, after a `… [truncated N bytes]` line, so
  a script that prints without end keeps a small file. The final log keeps the newest
  bytes of each section, with the same note when bytes were dropped.
- **Killed scripts.** A script killed by its `timeout`, or whose engine stops, leaves what
  it printed until then.
- **Kept out of the log:** the `<<<FLOW_OUTPUT>>>` … `<<<END_FLOW_OUTPUT>>>` block, and
  valid progress lines. A block that never closes is logged after all.
- A script that prints nothing, or only blank lines, leaves no log.

### Progress

A script reports how far it is by printing a line of its own, on stdout or stderr:

```
<<<PROGRESS>>> {"doing": "UI tests", "done": 43, "total": 74}
```

- `doing` is short text. `done` and `total` are optional non-negative integers. Other
  fields are ignored.
- The newest line replaces the one before. Print as often as you like: the engine stores
  the progress and tells the host about it at most every 2 seconds, and the last one
  always arrives.
- Progress is for display only. No condition, marker, output or retry reads it.
- A retry, and a run resumed at the step, start without progress. A step that ended keeps
  its last progress.

A line counts as progress only when all of these hold:

- `<<<PROGRESS>>>` is at the very start of the line (no leading spaces);
- the line is at most 1024 bytes, not counting its line ending;
- it is valid UTF-8;
- the rest of the line is one JSON object with a string `doing`.

`doing` is stripped of control characters and cut to 200 characters. A valid progress
line is left out of the step's captured output and its log. Any other line, a malformed
progress line included, is ordinary output: it stays in the log and in the output the
step's `context` falls back to, and it never fails the step. A JSON value spread over
several lines is never progress.

In shell:

```sh
total=$(wc -l < tests.txt)
n=0
while read -r t; do
  n=$((n + 1))
  printf '<<<PROGRESS>>> {"doing": "%s", "done": %d, "total": %d}\n' "$t" "$n" "$total"
  run_test "$t"
done < tests.txt
```

Quote `doing` as JSON: a name with a `"` or `\` in it makes the line invalid, and it is
then logged as ordinary output.

### Outputs and stopping

Nothing else changes. A script still passes markers and context to later steps with a
`<<<FLOW_OUTPUT>>>` block on stdout, and still stops its run on purpose by exiting non-zero
with `FLOW_STOP: <reason>` as the last non-empty line of its stderr
(`runkon_flow::constants::STOP_MARKER`). Progress lines on either stream don't change
which line is last.

## For hosts

### The log path

`ScriptEnvProvider::script_log_path` chooses where an attempt's log goes. The path is
recorded in the step row's `output_file` when the attempt starts, before the script runs,
so a host can show the log of a running step. The file is created on the script's first
output (0600 on unix, in directories created 0700). When the attempt ends with nothing to
log, no file is left and `output_file` is cleared again.

### Progress and last output time

Two columns of `workflow_run_steps`, read on `WorkflowRunStep`:

- `progress` (`Option<StepProgress>`): the newest progress.
- `last_output_at` (`Option<String>`, RFC 3339): when the script last printed anything,
  progress lines included. A running step whose `last_output_at` stands still has printed
  nothing since; a hung script and a slow one can be told apart without reading the log.

The executor writes both, with the log path, through `StepStore::set_step_progress`: when
something changed, at most once per `runkon_flow::constants::PROGRESS_INTERVAL`
(2 seconds), the first change at once, and always once more before the step's terminal
update. A failed write is logged and never fails the step.

`EngineEvent::StepProgress { step_name, progress }` is emitted after a write that carries
new progress, so at most once per interval per step, and the last progress always before
the step's `StepCompleted`.

### Custom stores

`StepStore::set_step_progress(step_id, StepProgressUpdate { generation, output_file,
progress, last_output_at })` is a required method. A store that implements it must:

- **replace** the three columns with the values given (`None` clears a column, unlike
  `StepUpdate::output_file`);
- **fence** the write by the run's generation, as `update_step` does, and return
  `EngineError::Cancelled(CancellationReason::LeaseLost)` on a stale one;
- change the row **only while its status is `running`**, and return `Ok(())` without a
  change otherwise, so a late write never touches an ended step;
- return an error for a missing step.

Its `update_step` must clear `progress` and `last_output_at` on an update to `running` or
`waiting`, and keep them on a terminal update.

### Schema version 4

The SQLite store's schema version 4 adds the two nullable columns to
`workflow_run_steps`. `SchemaStore::migrate` adds them, and only those the table lacks. A
host that owns the workflow tables and runs its own migrations adds them itself before
running this build:

```sql
ALTER TABLE workflow_run_steps ADD COLUMN progress TEXT;
ALTER TABLE workflow_run_steps ADD COLUMN last_output_at TEXT;
```

`runkon_flow::constants::STEP_COLUMNS` names both columns, so a query built from it needs
them too. The tables are described in [`storage/workflow-tables.md`](storage/workflow-tables.md).
