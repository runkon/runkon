# Changelog — runkon-anthropic

## 0.30.0 — Breaking

- **Fixed:** the Claude runtime says when the `claude` process was ended by SIGTERM, SIGINT or SIGHUP before a result: `poll` returns `PollError::Signalled` instead of `NoResult`, so the engine can tell a shutdown from an agent that exited without a result. It reads the exit status before it stops the process group, waiting at most 2 seconds after the output ended.

## 0.28.0 — Breaking

- **Changed:** `ClaudeRuntime::poll` returns `PollError::TurnCapReached { turns, limit }` instead of `PollError::Failed("turn_cap_reached: N turns")` when the agent reaches `max_turns`, so a host can tell a stop at the turn limit from any other failure. The error text and the run row's failure text are unchanged.

- **Fixed:** `max_turns` counts one turn per assistant message (one `message.id`), not one per line of Claude Code's stream, which writes a line for each content block of a message. A helper's messages count once each, and an `assistant` line without an ID counts as one. Existing limits become about twice as generous, so a host that tuned its number should lower it, by about half, to keep the old stopping point.
- **Fixed:** `RuntimeEvent::Tokens` is sent once per message, with the message's usage, plus an increment when a later line of the same message reports more usage. Adding the events up now gives each message's usage once; before, a message's usage was sent again on each of its lines.
- **Changed (breaking):** `ClaudeLineEventParser` now holds the messages it has seen. Build it with `ClaudeLineEventParser::new()` or `ClaudeLineEventParser::default()` instead of the unit expression, and use a new parser for each run.

## 0.22.0 — Breaking

- **Added:** the Claude runtime reports its agent's tool calls: `ClaudeLineEventParser` turns `tool_use` blocks into `RuntimeEvent::ToolCallStarted` and `tool_result` blocks into `ToolCallEnded`. Calls of the tools in `SUBAGENT_TOOL_NAMES` (`Task`, `Agent`) report `runs_agent: true`, and lines from inside a subagent report none. For runkon-flow to give an agent step's pool place back during long tool calls, set `ClaudeAgentContext::event_sink` to `runkon_flow_executors::with_tool_call_reporter(sink, &params.extensions)`; without it the step keeps its place as before.

## 0.12.0 — Breaking

- **Changed (breaking):** `ClaudeAgentContext` has a new required `fallback_roots` field.
  Agents and prompt snippets are searched in these roots after the worktree and repo.
  Pass `FallbackRoots::default()` (from `runkon_flow::lookup`) for the old behaviour.

## 0.9.0 — Breaking

- **Changed (breaking):** `ClaudeAgentContext` and `runkon-google`'s `GeminiAgentContext`
  gain a required `config_dir: ConfigDir` field, the root under which agents and prompt
  snippets are searched. Set it to `ConfigDir::new(".conductor")` to keep the old layout;
  `ConfigDir::default()` is `.runkon`.

- **Changed (breaking):** `ClaudeAgentExecutor::execute` returns
  `runkon_flow_executors::AgentError` instead of `String`. `AgentError::Output` marks a
  FLOW_OUTPUT parse or validation failure and carries an `OutputError` with the line
  where the block starts; every other failure is `AgentError::Other`. The message text
  is unchanged. A host that mapped the error with `.map_err(EngineError::Workflow)`
  must use `.map_err(|e| EngineError::Workflow(e.to_string()))`.

- **Changed (breaking):** `ClaudeAgentParams` and `GeminiAgentParams` have a new
  `prior_run_id` field. When a resumed agent step's earlier attempt completed but failed
  output validation, the executor re-validates that run's output against the current
  schema and, if it still fails, resumes that session for a corrected `FLOW_OUTPUT` block.
  It no longer re-runs the agent from the start. Hosts pass
  `params.extensions.get::<PriorStepAttempt>().map(|p| p.child_run_id.clone())`, or `None`
  to keep the old behaviour.

## 0.7.2 — Fixed

- **An agent that ends with a `result` event is reported as finished even if the host
  failed to record it.** `ClaudeRuntime::poll` used to return the row that
  `RunTracker::get_run` read back. If the host's `EventSink::on_event` write for the
  result failed, that row was still `running` and the step failed with
  "completed with status Running but no result text". `poll` now builds the run from
  the drained result event when the host's row is still running, missing or unreadable,
  and logs a warning. A row the host already finished is returned unchanged.
  `runkon-google`'s `GeminiRuntime` does the same.
- **Behaviour change:** with a tracker whose `get_run` returns `Ok(None)` (such as
  `NoopTracker`), `poll` after a result event now returns `Ok` with the drained result
  instead of `Err(PollError::Failed("run ... not found in DB after drain"))`. A `get_run`
  error after a result event no longer fails `poll` either.

## 0.7.1 — Fixed

- **An agent whose structured output fails schema validation gets a chance to correct
  it.** When a completed run's `<<<FLOW_OUTPUT>>>` fails validation, the Claude executor
  resumes the same session with the validation error and asks for a corrected block
  only, up to `runkon_flow_executors::correction::MAX_OUTPUT_CORRECTION_ATTEMPTS` (2)
  times, before failing the step. The count is stored in the step metadata under
  `metadata_keys::OUTPUT_CORRECTION_ATTEMPTS`. Metrics are summed across attempts.
  Runs without a session id fail as before. `runkon-google`'s Gemini executor does
  the same.

## 0.6.0 — Breaking

- **`ClaudeRuntime`, `ClaudeRuntimeOptions`, `ClaudeArgvRequest`, `ArgvBuilder`, and
  `ClaudeLineEventParser` are now defined in `runkon_anthropic::claude_runtime`** and
  re-exported from the crate root. Previously `ClaudeRuntime` and friends lived in
  `runkon_runtimes::runtime::claude`.
- **`ClaudeRuntime` no longer requires `argv_builder` to be threaded through
  `RuntimeOptions`**; callers construct `ClaudeRuntimeOptions` directly and pass it
  to `ClaudeRuntime::new`.
- **Added:** `ClaudeLineEventParser` — implements `runkon_runtimes::LineEventParser` and
  provides Claude's `system|assistant|result` event-shape interpretation for use with
  `drain_stream_json`.
