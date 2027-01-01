# Changelog — runkon-runtimes

## 0.30.0 — Breaking

- **Changed (breaking):** `PollError` has a new variant, `Signalled { signal }`: the agent's process died of SIGTERM, SIGINT or SIGHUP without a result. The Claude, Gemini, cli and script runtimes return it instead of `NoResult` or an exit error, and mark the run failed with a text naming the signal. A host that matches `PollError` handles it; runkon-flow-executors maps it to `AgentError::Signal`.
- **Changed (breaking):** `PollError` is `#[non_exhaustive]`, so a later variant doesn't break hosts again. A `match` on it outside this crate needs a wildcard arm.
- **Added:** `process_utils::shutdown_signal`, `signal_name`, `SHUTDOWN_SIGNALS` and `stop_process_group`, `runtime::fail_signalled` (which also sends the `Failed` event to the sink), `runtime::signalled_no_result`, and the `test_support::spawn_sh_headless` test helper, and `HeadlessHandle::into_status_drain_parts`, whose `HeadlessExit` reads the agent's exit status before its process group is stopped, with `headless::no_result_signal` and `NO_RESULT_EXIT_WAIT` for a drain that ended without a result. runkon-google's Gemini runtime uses them too.

## 0.29.0 — Breaking

- **Changed:** with the `utoipa` feature, the description of the `RunStatus` schema says a client must accept a value it doesn't know. The JSON and the Rust API don't change.

## 0.28.0 — Breaking

- **Changed (breaking):** `PollError` has a new variant `TurnCapReached { turns, limit }` for an agent stopped at its turn limit (`RuntimeOptions::max_turns`): the turns counted before the stop and the limit in effect. Its text is `turn_cap_reached: N turns`, the text such a stop had as `PollError::Failed` before. Add an arm where you match on `PollError`; code that only reads the text sees no change.
- **Changed:** runkon-google's `GeminiRuntime::poll` returns `PollError::TurnCapReached { turns, limit }` instead of `PollError::Failed("turn_cap_reached: N turns")` when the agent reaches `max_turns`. The run row's failure text is unchanged.
- **Added:** `PollError::turn_cap(turns, max_turns)` and `runtime::fail_turn_cap(tracker, run_id, label, turns, max_turns)`, which a runtime calls when its drain loop stops the agent at the turn limit: it logs the stop, marks the run failed with the `turn_cap_reached: N turns` text and returns the `PollError::TurnCapReached`. The Claude and Gemini runtimes use it.

- **Changed:** `drain_stream_json` with `max_turns = Some(n)` stops at the first line of turn n+1 and returns `TurnCapReached(n)`, so the agent gets n whole turns; before, it stopped on the line that reached turn n. A host with its own `LineEventParser` gets one more turn for the same limit, and the Gemini runtime one more tool call. A parser that sees one turn across several lines returns `TurnTick` or `TurnWithEvent` only on its first line.
- **Changed:** the docs of `RuntimeEvent::Tokens` say the events are increments, to be added up; the Claude runtime no longer sends one for each stream line. The docs of `max_turns` say what a turn is.

## 0.22.0 — Breaking

- **Changed (breaking):** `RuntimeEvent` gets `ToolCallStarted { id, runs_agent }` and `ToolCallEnded { id }`, the tool calls an agent starts and ends (`runs_agent`: the call runs a subagent), and is now `#[non_exhaustive]`. A `match` on `RuntimeEvent` outside this crate needs a `_` arm.
- **Added:** `LineEventParser::extra_events`, for the events a line reports besides the one `classify` returns, such as several tool calls. `drain_stream_json` sends them to the sink before `classify`'s event. The default reports none, so existing parsers, and the `cli` and `script` runtimes, report no tool calls.

## 0.16.0 — Breaking

- **Changed:** `tracker::EventSink` is renamed `RuntimeEventSink`, so it is not confused
  with runkon-flow's engine `EventSink`. `EventSink` stays as an alias of the new name and
  is removed in the next breaking release; move impls and bounds to `RuntimeEventSink`.
  `RunEventSink` is unchanged for users: it is now implemented for every
  `RuntimeEventSink + Send + Sync` type.

## 0.7.2 — Fixed

- **`spawn_headless` (the `claude` runtime) and the `script` runtime no longer inherit
  the host's stdin.** The child's stdin is `/dev/null`, so it cannot consume data meant
  for the host, such as an MCP server's JSON-RPC stream. A `script` command that read
  stdin now reads EOF immediately.
- **Added** `headless::TerminalEventCapture` and `headless::resolve_completed_run`
  (re-exported at the crate root). The Claude and Gemini runtimes use them to report a
  finished run from the agent's own result event when the host's row disagrees.

## 0.7.1 — Fixed

- **`cli` and `script` runtimes now apply `RuntimeConfig.env`** to the spawned process
  (added to the inherited environment; config entries win). It was silently ignored
  before, so settings such as `env.MY_API_BASE = "..."` never reached the process.
- **Migration:** configs that were silently ignored may now fail the spawn with
  `RuntimeError::Config`: an `env` key that is empty or contains `=` or NUL (or a value
  containing NUL), and, for `script`, an `env` key equal to `prompt_env`
  (`FLOW_PROMPT` by default). Remove or rename those entries.
- **Docs:** `RuntimeConfig::env` now says which runtime types apply it and how.

## 0.7.0 — Breaking

- **`script` runtimes pass the prompt as `FLOW_PROMPT` instead of `CONDUCTOR_PROMPT`.**
  The name comes from the new `RuntimeConfig::prompt_env`, which defaults to
  `DEFAULT_SCRIPT_PROMPT_ENV` (`"FLOW_PROMPT"`). To keep the old name, set
  `prompt_env = "CONDUCTOR_PROMPT"` in the runtime's config.
- **An invalid `prompt_env` fails the spawn** with `RuntimeError::Config`. The name must
  be a shell variable name: an ASCII letter or `_`, then letters, digits or `_`.
- **Added:** `RuntimeConfig::prompt_env` and `config::DEFAULT_SCRIPT_PROMPT_ENV`.

## 0.6.0 — Breaking

- **`RuntimeOptions` no longer carries `argv_builder`.** Hosts that constructed
  `ClaudeRuntime` through `RuntimeOptions` must now depend on `runkon-anthropic`
  and construct `ClaudeRuntime` directly.
- **`resolve_runtime` no longer resolves the built-in `"claude"` name**, nor does it
  handle `runtime_type = "claude"` in named-config entries. Wire `ClaudeRuntime`
  via your `RuntimeResolver` implementation.
- **`drain_stream_json` now requires a `LineEventParser` argument.** The Claude-shaped
  parser lives in `runkon_anthropic::ClaudeLineEventParser`.
- **Added:** `LineEventParser` trait and `ParseSignal` enum in `runkon_runtimes::headless`,
  re-exported from the crate root.
