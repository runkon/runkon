# Script steps: finding the script, live log, progress and events

A `script` step runs a shell command or a script file. A file can be named without its
ending, so an override can be written in another language. While the step runs, its
output reaches the step's log as it comes, and the script can say how far it is with
progress lines, and what it waits for with events. The first part of this page is for people who write scripts; the second
is for hosts that embed runkon-flow.

## For script authors

### Finding the script

A step's `run` is either a shell command or the name of a script file:

```
script verify { run = "scripts/verify" }      # a script file, found by name
script lint   { run = "scripts/lint.sh" }     # exactly this file
script build  { run = "make" }                # a shell command
script greet  { run = "echo hi" }             # a shell command
```

A `run` names a file when it is one plain token (no spaces or shell characters), relative,
without `..`, and either contains a `/` or ends in a common script ending such as `.sh`.
`make`, `echo hi` and `python3.11` stay shell commands. A missing file is an error; a
shell command is left to the shell.

**Search order.** The file is looked for in these folders, in order, and the first folder
with a match wins:

1. the worktree, then its `<config_dir>/scripts` (`.conductor/scripts` by default);
2. the repository, then its `<config_dir>/scripts` (skipped when it is the worktree);
3. each fallback root, then its `<config_dir>/scripts`.

So a repo's `scripts/verify.sh` overrides a shared one with the same name.

**A name without the ending.** A `run` that contains a `/` and whose last part has no
ending, such as `scripts/verify`, finds `scripts/verify` or `scripts/verify.<ending>`:

- **The folders decide first.** The first folder with any match wins. A repo's
  `verify.py` wins over a shared `verify.sh`, so an override can be in another language.
- **In one folder, the exact file wins.** A `verify` with no ending wins over
  `verify.sh` beside it. Among endings there is no order: two of them in one folder,
  such as `verify.sh` and `verify.py`, are an error that names both and stops `validate`
  and the run:

  ```
  Script step 'verify': 'scripts/verify' matches more than one file in '/repo/scripts':
  verify.py, verify.sh; rename or remove all but one, or name the ending in `run`
  ```

- **Only one ending, and only a program's.** The ending must be one of `sh`, `bash`,
  `zsh`, `ksh`, `fish`, `py`, `rb`, `pl`, `php`, `js`, `mjs`, `cjs`, `ts`, `lua`, `tcl`,
  `r`, `jl`, `nu`, `ps1`, `swift`, `exs`, `groovy` and `awk`, in any case
  (`runkon_flow::dsl::SCRIPT_ENDINGS`). So backups (`verify.sh.bak`, `verify.old`),
  names with two endings (`verify.test.sh`) and data files (`verify.md`, `verify.toml`,
  `verify.json`) never match. A script in a language not on the list is run by naming its
  ending in `run`, or found by name when the host adds its ending (see
  [Adding script endings](#adding-script-endings)).
- **Hidden files and folders never match.** `.verify.sh` doesn't, and neither does a
  folder named `verify` or `verify.sh`.
- **The `/` is required.** `run = "verify"` is a shell command, as before, so a
  `make.py` at the repo root never turns `run = "make"` into a script.
- **A name with an ending is exactly that file,** as always: `scripts/verify.sh` never
  finds `scripts/verify.sh.py`.

**The executable bit doesn't count.** Whether a file matches depends only on its name, so
the match is the same on every platform and in every checkout. Archives, some git setups
and copied fallback roots drop the bit, and Windows has none. If it counted, a repo's
override that lost its `+x` would silently fall through to a shared script, and the wrong
script would run. As it is, `validate` reports a matched file that isn't executable, with
a `chmod +x` hint, and the run fails at the file.

**`RUNKON_SCRIPT_EXTENSIONS`.** Every script step gets the run's endings in this
variable: space-separated, lower case, without dots, the default ones first and then any
the host added (`sh bash zsh … groovy awk kts`). Code that finds sibling scripts by name
the same way, such as a shell library, can read it instead of keeping its own copy of
the list. A value the step's own `env` sets wins; the host's env provider and workflow
inputs can't change it.

**Staying inside the folder.** A match, exact or by ending, must stay inside the folder
it was found in. A symlink that points out of it is an error, never skipped.

**Resume.** The file is looked up each time the step starts, a resumed run included,
under the same rules and against the files as they are then. A step that completed before
the resume isn't run again. If the files changed in between, a resumed step runs what the
lookup finds now: a newly added override wins, a removed file is no longer found, and a
folder that now holds two matches is an error. Each attempt's step row records the file
it ran, so the change is visible.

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
- **Killed scripts.** A script stopped by its `timeout` or by a run cancel, or whose engine
  stops, leaves what it printed until then.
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
- Printing the same progress again doesn't count as progress: the step's `progress_at`,
  when its progress last changed, stays where it was
  ([Progress and last output time](#progress-and-last-output-time)).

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

### Events

Besides its output, each attempt of a script step gets a file of its own for typed
events, on a channel apart from stdout and stderr. Two variables name it:

| Variable | Value |
|---|---|
| `RUNKON_EVENTS_FILE` | the absolute path of the attempt's events file |
| `RUNKON_EVENTS_FORMAT` | the format the engine reads, `jsonl-1` |

#### The command

When the host gives one, a script sends its events through the event command, whose path
is in `RUNKON_EVENT`, and doesn't write the format itself. It works the same from any
language:

```sh
event() { "${RUNKON_EVENT:-true}" "$@"; }

event progress "UI tests" 43 74
event wait person "Allow access in the dialog on this Mac"
event wait quiet "CI checks" --until 20m
event wait clear
```

| Command | Meaning |
|---|---|
| `progress <doing> [<done> [<total>]]` | How far the script is |
| `wait person <message>` | It can't go on until a person does something |
| `wait quiet <message> [--until <end>]` | It expects to be quiet. `<end>` is a duration from now (`20m`, `1h`) or a time (RFC 3339) |
| `wait clear` | The wait is over |

- **`RUNKON_EVENT`** is the path of the command. The engine sets it for script steps when
  the host has one.
- **Outside a script step** the variable isn't set, so the function above runs `true`. The
  command itself, called without `RUNKON_EVENTS_FILE`, does nothing and exits 0 too. So
  one script works in both.
- It prints nothing on stdout.
- A duration is one or more whole numbers, each with a unit: `s`, `m`, `h` or `d`
  (`90s`, `20m`, `1h30m`, `2d`). A time is RFC 3339, such as `2026-12-31T18:22:11Z` or
  `2026-12-31T19:22:11+01:00`.
- A text with spaces is one argument, so quote it. `<doing>` and `<message>` lose their
  control characters, new lines included, and are cut to 200 characters, as every event
  is.

| Exit code | When |
|---|---|
| 0 | Sent, not in a script step, or **the event was lost**: a file that can't be written, or a format it doesn't know. It then says so on stderr. A script with `set -e` never stops because an event was lost |
| 2 | Wrong use: an unknown command, a missing or empty text, a count that isn't a number, an end it can't read, or an argument too many. It says on stderr what is right |

The arguments are checked first, so a wrong use exits 2 outside a script step too.

#### Writing the file yourself

When the host gives no command, a script writes the format itself. In `jsonl-1` each
event is one JSON object on a line of its own, with `at` (an RFC 3339 time in UTC),
`kind` and the kind's fields ([runkon-events](../runkon-events/README.md) has the format,
and a writer for Rust programs). Append each event with a single write:

```sh
ev() { printf '%s\n' "$1" >> "$RUNKON_EVENTS_FILE"; }
now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
ev '{"at":"'"$now"'","kind":"progress","doing":"UI tests","done":43,"total":74}'
ev '{"at":"'"$now"'","kind":"wait_person","message":"Allow access in the dialog on this Mac"}'
ev '{"at":"'"$now"'","kind":"wait_quiet","message":"CI checks","until":"2026-12-31T18:22:11Z"}'
ev '{"at":"'"$now"'","kind":"wait_clear"}'
```

#### What the events mean

- **Progress** (`progress`) does what a `<<<PROGRESS>>>` line does. The newest progress
  the engine sees, from either, wins.
- **A wait for a person** (`wait_person`) says the script can't go on until a person does
  what `message` says, such as allowing access in a dialog. The host can tell someone.
- **A quiet wait** (`wait_quiet`) says the script expects to print nothing for a while,
  for `message`, and until `until` at the latest when it knows (`null` or left out when it
  doesn't).
- **`wait_clear`** ends the wait.

A wait is a notice, nothing more: the step stays `running`, nothing is approved or
paused, and no condition, output or retry reads it.

- A wait ends when the script clears it, when another wait replaces it, and when the
  attempt ends. A retry, and a run resumed at the step, start without one.
- Progress doesn't end a wait, so a background job that prints "still running" can't hide
  that a person is needed.
- The same wait sent again (the same kind, `message` and `until`) changes nothing: the
  wait keeps the `at` of its first event as `since_at`. Another message, kind or `until`
  is a new wait.
- After `until` the wait stays until one of the ends above.

What the script writes to the file never reaches the log, and stdout and stderr stay the
log: an event printed on stdout or stderr is only log text. `<<<PROGRESS>>>`,
`<<<FLOW_OUTPUT>>>` and `FLOW_STOP` work as before, and a script that writes no events
gives the same result as before.

An event that isn't valid never fails the step: a malformed line, one over 4096 bytes
(its line ending included), or an unfinished last line with no line end. The step's log
gets one line at its end that says how many were left out, and why the first was:

```
[runkon] left out 3 events from RUNKON_EVENTS_FILE; the first, at byte 0, was malformed: not JSON: expected value at line 1 column 1
```

The file is mode 0600, in a directory made for the step (mode 0700) in the system temp
directory, and is removed when the attempt ends. A script that writes events without end
can't fill the disk: once the engine has read 1 MiB of the file, it renames it, makes a
new one at the same path, and removes the old one once it has read it to its end. No
complete event is lost. This holds for writers that open the file for each event, as
`>>` in a shell and the `runkon-events` writer do; a process that keeps the file open
goes on writing to the renamed file, which the engine reads for as long as it grows.

### The environment

A script gets the host's environment, then the variables of the host's env provider (such
as `PATH` and `GH_TOKEN`), the workflow inputs as `FLOW_<INPUT>` (or the provider's
prefix), `RUNKON_SCRIPT_EXTENSIONS` and the step's own `env`, each over the ones before.
Inputs and `env` can't set the protected variables (`PATH`, `LD_PRELOAD`, `GH_TOKEN` and
a few others). `RUNKON_EVENTS_FILE`, `RUNKON_EVENTS_FORMAT` and `RUNKON_EVENT` (the event
command, when the host gives one) are set last, over all of these: neither a step's `env`,
the inputs nor the env provider can set them, so a step can't redirect its events. Without
an event command, `RUNKON_EVENT` is unset, even when the host's own environment has it.

**A value too large for one variable arrives in a file.** Linux limits each single
environment string, `NAME=value` and its terminating NUL, to 32 pages (131,072 bytes with
4 KiB pages), whatever the total; a larger one would stop the script from starting with
"Argument list too long". So on Linux, when `NAME=value` is over that limit:

- `NAME` is not set, so a script can't mistake a cut or empty value for the real one.
- `NAME_FILE` is set to the absolute path of a file that holds exactly the value's bytes,
  with no newline added. The file is mode 0600, in a private directory (mode 0700) made
  for the step in the system temp directory, outside the working directory, so
  `git status` stays clean.
- The file is the same for every attempt of the step (`retries`), and the directory is
  removed when the step ends: passed, failed, timed out, cancelled or stopped. A process
  the script leaves running in the background loses it then.

This covers every variable the step sets: its `env`, the workflow inputs (`FLOW_BIG_FILE`
for an input `big`) and the env provider's variables. A script reads either:

```sh
if [ -n "${BIG_FILE-}" ]; then value=$(cat "$BIG_FILE"); else value=$BIG; fi
```

`$(…)` strips trailing newlines; when they matter, read the file directly, for example
with `cat "$BIG_FILE" | tool` or `tool < "$BIG_FILE"`.

The step fails before the script starts, with an error naming the variables and never
their values, when:

- the step already sets `NAME_FILE` (from any of the sources above) for a `NAME` that is
  too large; the engine doesn't overwrite it, and
- a protected variable, such as a provider's `PATH`, is too large; it is never passed
  through a file.

These failures are about the step's configuration, so they aren't retried; `on_fail`
applies. When the script still can't start because the whole environment is over the
system's total limit, the attempt fails as before, and the error names the largest
variables with their sizes in bytes, never their values.

Values in the step's `run` line and agent prompts are not covered. On other systems, which
only limit the total, every value is passed as `NAME`, as before; values under the limit
are passed as before on Linux too.

### Outputs and stopping

Nothing else changes. A script still passes markers and context to later steps with a
`<<<FLOW_OUTPUT>>>` block on stdout, and still stops its run on purpose by exiting non-zero
with `FLOW_STOP: <reason>` as the last non-empty line of its stderr
(`runkon_flow::constants::STOP_MARKER`). Progress lines on either stream don't change
which line is last. A script that exits 143, 130 or 129, or that a signal ended, is not
stopped by the marker: see [Ended by a signal](#ended-by-a-signal).

### Cancel and timeout

On Unix each script runs in its own process group, so everything it starts can be stopped
with it. A run cancel, a lost lease or the step's `timeout` stops the whole group: SIGTERM,
then up to 10 s for it to exit, then SIGKILL. A script can trap SIGTERM to clean up, within
those 10 s.

- **A cancel** is seen while the script runs: a cancel through the engine or the run's
  cancel token at once, and a run (or an ancestor) marked cancelling in the store within
  about a second. The attempt is recorded `failed` with `step_error = "cancelled"` and
  what the script printed so far, it isn't retried and `on_fail` doesn't run. The step's
  pool place is freed when the run ends, so within the grace period, not when the script
  would have ended.
- **A cancel after the script exited**, while a process it left in the background still
  holds its output, stops that process the same way.
- **A timeout** fails the attempt as before (and is retried), after stopping the group.
- **Processes that leave the group** (`setsid`, daemons, processes started through
  `launchd` or another service) aren't stopped. Once the group is stopped, the step waits at
  most 2 s for its output, so such a process can't hold the step or its place.
- **Ctrl-C.** Because a script isn't in the host's foreground process group, a Ctrl-C in
  the host's terminal no longer reaches it directly. The host's own cancel or shutdown
  stops it.
- **Windows** has no process groups: on a cancel or a timeout the script's process is
  killed at once, and processes it started are not.

### Ended by a signal

A script that SIGTERM, SIGINT or SIGHUP ended, or that exits with **143, 130 or 129**
(128 + the signal's number: 15 for SIGTERM, 2 for SIGINT, 1 for SIGHUP), is taken as ended
by a signal, maybe by a shutdown of the machine that stops the engine too. A script that
traps the signal and cleans up should exit with that code, as shells do, to say so.

- **What it printed doesn't count**: its `<<<FLOW_OUTPUT>>>` block and the `FLOW_STOP:`
  marker are not read.
- **The engine waits 10 seconds** before it records the step, and keeps nothing in the
  store about the wait.
- **The engine is stopped in that time**: nothing was recorded, the step stays `running`,
  and the run is resumed from that step, as after any other death of the engine, within
  the same limit (`max_resumes`).
- **The engine is still there after it**: the attempt fails, as any other non-zero exit
  does (it is retried, or `on_fail` runs), with the signal in its error, for example
  `Script 'check' exited with code 143 (SIGTERM)` or
  `Script 'check' was ended by signal 15 (SIGTERM)`. So a script that somebody killed by
  hand, or that kills itself, fails 10 seconds later, and a script that exits 129, 130 or
  143 for a reason of its own fails too.
- **A cancel, a lost lease or the step's `timeout`** is not waited for: there the engine
  stopped the script itself, and the attempt is recorded at once, as above. A run
  cancelled in the wait is recorded as cancelled at once too.

SIGKILL, and any other signal or exit code, fails the attempt at once, as before. An
agent step gets the same wait when its runtime reports that a signal ended the agent's
process without a result (`StepFailureCause::Signal`, `{"kind":"signal","signal":15}` in
the failed row's `failure_cause`).

## For hosts

### Checking the script

`runkon_flow::dsl::check_script_steps(def, &lookup)` checks a workflow's script steps
with the run's lookup. Build `lookup` with `make_layered_script_lookup(working_dir,
repo_path, fallback, config_dir, &exts)`, which decides each `run` as the run does: the same
folders, and the same rules for what is a shell command. It returns a `ScriptStepReport`:

- `errors`: a script name with no match (`Script step 'x': 'run' not found. Searched: …`),
  with two matches in one folder (naming both), with a file that can't be used, or, on
  unix, naming a file that isn't executable;
- `targets`: one `ScriptStepTarget { step, run, file, layer }` per step that runs a file,
  saying which file and in which layer (`ScriptLayer`). A shell command has none.

Templated `run` values (`{{…}}`) are only known at run time and are skipped.
Neither the run nor `check_script_steps` searches a skills dir: a script that exists
only in a skills dir fails both. `find_script(run, &layers, &exts)` with
`script_search_layers(…)` looks up a single name. `exts` is the run's endings
(`RunContext::script_extensions()`), so the check finds the file the run does; pass
`&ScriptExtensions::default()` for the default list.

The older string resolvers (`validate_script_steps`, `make_script_resolver`,
`make_layered_script_resolver` and `default_skills_dir`) are deprecated; use the
functions above instead.

### Adding script endings

A host can add endings to the default list, so a language that isn't on it (Kotlin
script `kts`, for example) can be found by name without a runkon release:

```rust
use runkon_flow::dsl::ScriptExtensions;

let exts = ScriptExtensions::with_extras(["kts"])?;
```

`with_extras` checks each extra when the value is built, so a lookup never meets a bad
one. An extra that is empty, or has a `.`, `/` or whitespace, is refused with a
`ScriptExtensionError` that names it (`Empty`, `HasDot`, `HasSlash`, `HasWhitespace`);
give `kts`, not `.kts`. An extra already on the list is accepted and not repeated, case
is ignored, and the list is kept in lower case.

Extras only add: the list can't be replaced. It is a safety rule that keeps stray files
from counting as scripts. A `sed -i -E` leaves `verify.sh-E` behind, a copy of the
original with its execute bit, and a rule such as "any executable `NAME.<x>`" would match
it.

The run gets the list from `RunContext::script_extensions()`, which returns the default
list unless the host overrides it, the way it gets `fallback_roots()`. Pass the same value
to `make_layered_script_lookup` or `find_script`, so `check_script_steps` gives the run's
answer. Every script step sees the list in `RUNKON_SCRIPT_EXTENSIONS`. The string
functions `resolve_script_path` and `resolve_script_path_checked`, and the deprecated
resolvers, use the default list.

### Recording the script

Each script attempt's step row records the file it ran and its layer, in two nullable
columns of `workflow_run_steps`, read on `WorkflowRunStep`:

- `script_file`: the canonical path of a file found through the lookup, or the worktree
  path of a `run` found in the worktree as written.
- `script_layer`: `worktree`, `repo` or `fallback:<i>` (the index of the fallback root).

Both are `NULL` for a shell command and a templated `run`. They are written through
`NewStep::script` (`ScriptSource { file, layer }`) in the same insert that creates the
row, as `NewStep::gate` is; a custom store must persist them there.

### Schema version 6

The SQLite store's schema version 6 adds the two nullable columns to
`workflow_run_steps`. `SchemaStore::migrate` adds them, and only those the table lacks. A
host that owns the workflow tables and runs its own migrations adds them itself before
running this build:

```sql
ALTER TABLE workflow_run_steps ADD COLUMN script_file TEXT;
ALTER TABLE workflow_run_steps ADD COLUMN script_layer TEXT;
```

`runkon_flow::constants::STEP_COLUMNS` names both columns.

### The log path

`ScriptEnvProvider::script_log_path` chooses where an attempt's log goes. The path is
recorded in the step row's `output_file` when the attempt starts, before the script runs,
so a host can show the log of a running step. The file is created on the script's first
output (0600 on unix, in directories created 0700). When the attempt ends with nothing to
log, no file is left and `output_file` is cleared again.

### Progress and last output time

Three columns of `workflow_run_steps`, read on `WorkflowRunStep` and on `StepView` of
`runkon-ops`:

- `progress` (`Option<StepProgress>`): the newest progress.
- `progress_at` (`Option<String>`, RFC 3339): when `progress` last changed. `None` for a
  script that reported none, and for any step that isn't a script.
- `last_output_at` (`Option<String>`, RFC 3339): when the script last printed anything,
  progress lines included. A running step whose `last_output_at` stands still has printed
  nothing since; a hung script and a slow one can be told apart without reading the log.

`progress_at` moves when `doing`, `done` or `total` differs from the progress before,
whether it came from a `<<<PROGRESS>>>` line or a progress event. The same progress again
leaves it. The time is the engine's, taken when it took the progress in, as for
`last_output_at`: a script's clock, or the `at` of an event, can't move it, not into the
future either. A script that is blocked but goes on printing "still running" moves
`last_output_at` every time and leaves `progress_at`, so a host can tell a stall from a
heartbeat, and two hosts on one database see the same time. A script that reported
progress at 18:02 and has only printed since:

```json
{
  "progress": { "doing": "UI tests", "done": 43, "total": 74 },
  "progress_at": "2026-12-31T18:02:11Z",
  "last_output_at": "2026-12-31T18:09:40Z"
}
```

A script that reported none, and any step that isn't a script:

```json
{ "progress": null, "progress_at": null, "last_output_at": "2026-12-31T18:09:40Z" }
```

(The SQLite and in-memory stores write the times as `chrono`'s RFC 3339, with `+00:00`
for UTC.) `progress_at` lives as `progress` does: a retry, and a run resumed at the step,
start without it, and a step that ended keeps it.

The executor writes all three, with the log path, through `StepStore::set_step_progress`: when
something changed, at most once per `runkon_flow::constants::PROGRESS_INTERVAL`
(2 seconds), the first change at once, and always once more before the step's terminal
update. A failed write is logged and never fails the step.

`EngineEvent::StepProgress { step_name, progress }` is emitted after a write that carries
new progress, so at most once per interval per step, and the last progress always before
the step's `StepCompleted`. Progress events from the script's events file count as
progress lines do.

### What a script waits for

`WorkflowRunStep::script_wait` (`Option<ScriptWait>`), and `StepView::script_wait` of
`runkon-ops`, say what a running script waits for:

```rust
/// What a running script says it waits for.
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScriptWait {
    /// A person has to do something before it can go on.
    Person { message: String, since_at: DateTime<Utc> },
    /// It expects to be quiet. `until` is the latest end it expects; `None` when it doesn't know.
    Quiet { message: String, since_at: DateTime<Utc>, until: Option<DateTime<Utc>> },
}
```

```json
{ "script_wait": { "kind": "person", "message": "Allow access in the dialog on this Mac", "since_at": "2026-12-31T18:02:11Z" } }
{ "script_wait": { "kind": "quiet", "message": "CI checks", "since_at": "2026-12-31T18:02:11Z", "until": "2026-12-31T18:22:11Z" } }
{ "script_wait": { "kind": "quiet", "message": "CI checks", "since_at": "2026-12-31T18:02:11Z", "until": null } }
{ "script_wait": null }
```

It is `null` for a script that doesn't wait, for every other kind of step, and for a step
that ended. The step's status stays `running` while it waits. Match `ScriptWait` with a
wildcard arm: more kinds may come.

The wait is written with the progress, in the same `set_step_progress` write and under the
same interval, so a script that sends many events causes few writes. A new wait for a
person is written at once, outside the interval. The last wait of a burst always arrives.
After the write, `EngineEvent::StepWaitChanged { step_name, wait }` is emitted, once per
change of the wait, in the order the script changed progress and wait. When a wait was
sent, `StepWaitChanged` with `None` follows before the step's `StepCompleted`:

```rust
match event {
    EngineEvent::StepWaitChanged { step_name, wait: Some(ScriptWait::Person { message, .. }) } =>
        notify(format!("{step_name} needs you: {message}")),
    _ => {}
}
```

Whether a quiet wait past its `until` is a stall, and whom to tell, is the host's
decision.

### The event command

The host supplies the command that scripts call to report events
([The command](#the-command)), so there is no program of runkon's own to install, and the
command always matches the engine it talks to. Give its path in `RunContext`:

```rust
/// `RunContext`: the executable that scripts call to report events. `None`, the default,
/// leaves `RUNKON_EVENT` unset.
fn event_command(&self) -> Option<PathBuf> { None }
```

`runkon-events` has the command as a function, which a host's own binary calls:

```rust
// The host's binary, called through a link named `runkon-event`:
if called_as("runkon-event") {
    std::process::exit(runkon_events::command::run(std::env::args_os().skip(1)));
}
```

`event_command` is one path without arguments, since scripts call it as one word. The
engine sets it in `RUNKON_EVENT` on every attempt of every script step, after everything
else, so a step's `env`, the workflow's inputs and the env provider can't set
`RUNKON_EVENT`, `RUNKON_EVENTS_FILE` or `RUNKON_EVENTS_FORMAT`. A host that gives no
command, and a script that doesn't call it, see no change. In tests,
`NoopRunContext::with_event_command` sets it.

### Custom stores

`StepStore::set_step_progress(step_id, StepProgressUpdate { generation, output_file,
progress, progress_at, last_output_at, script_wait })` is a required method. A store that
implements it must:

- **replace** the five columns with the values given (`None` clears a column, unlike
  `StepUpdate::output_file`); `progress_at` and `last_output_at` are stored as RFC 3339,
  and `script_wait` as the JSON of `ScriptWait`
  (`ScriptWait::to_json`, read back with `ScriptWait::from_json`);
- **fence** the write by the run's generation, as `update_step` does, and return
  `EngineError::Cancelled(CancellationReason::LeaseLost)` on a stale one;
- change the row **only while its status is `running`**, and return `Ok(())` without a
  change otherwise, so a late write never touches an ended step;
- return an error for a missing step.

Its `update_step` must clear `progress`, `progress_at`, `last_output_at` and `script_wait`
on an update to `running` or `waiting`. A terminal update keeps `progress`, `progress_at`
and `last_output_at`, and
clears `script_wait`: an ended step waits for nothing. Any other write that ends a step
row, such as a recovery, clears `script_wait` too.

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

### Schema version 12

The SQLite store's schema version 12 adds one nullable column to `workflow_run_steps`,
`script_wait`, with the JSON of `ScriptWait`. `SchemaStore::migrate` adds it, only when
the table lacks it. A host that owns the workflow tables and runs its own migrations adds
it itself before running this build:

```sql
ALTER TABLE workflow_run_steps ADD COLUMN script_wait TEXT;
```

`runkon_flow::constants::STEP_COLUMNS` names it, so a query built from it needs it too.

### Schema version 13

The SQLite store's schema version 13 adds one nullable column to `workflow_run_steps`,
`progress_at`, when the progress last changed (RFC 3339). A row from before has none.
`SchemaStore::migrate` adds it, only when the table lacks it. A host that owns the workflow
tables and runs its own migrations adds it itself before running this build:

```sql
ALTER TABLE workflow_run_steps ADD COLUMN progress_at TEXT;
```

`runkon_flow::constants::STEP_COLUMNS` names it, so a query built from it needs it too.
