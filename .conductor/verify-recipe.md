# Verify recipe — runkon

These are the steps `verify-acceptance` runs to check a reviewed PR against its issue. The checks of `verify.toml` have already run before you and you get their results, so run only the single tests that show a criterion, and run everything from this worktree.

runkon is a set of library crates; it has no binary or service of its own. A criterion is shown by tests, or by a host that embeds the crates.

## Safety

- Never publish: no `cargo publish` (not even `--dry-run` against the real registry token), no `cargo login`, no tags.
- Never install anything over the user's own setup (`cargo install` and the like).
- Never push to, or delete branches or tags on, the real GitHub remote. Reads such as `gh pr view`, `gh issue view` and `git fetch` are fine.
- Agent runtimes (`runkon-anthropic`, `runkon-google`, `runkon-runtimes`) must never reach a real model API or a real `claude` binary. Use the crates' fakes and fixtures, or a stub on `PATH`. A criterion that needs a real model is `unverifiable`.
- Tests that use SQLite create their own temp databases. Never open `~/.conductor/conductor.db` or any other real database.

## Exercise what the issue names

- **Library behaviour:** run the targeted tests that show it: `cargo nextest run --workspace --features runkon-flow/test-utils,runkon-flow/sqlite <filter>`. Run from the workspace root with `--workspace` and the filter; `cargo nextest -p runkon-flow <test>` alone fails on the `test-utils` feature gating. Name each test that demonstrates a criterion. A test the PR lists as proof that already passed on this commit is read, not run again.
- **A new or changed public API:** show it compiles and behaves through a test or doc test that uses it the way a host would. When the change is breaking, check the crate's `CHANGELOG` fragment says so.
- **Host check (when the issue names a host-visible change):** a scratch copy of conductor-ai (`git archive` of its current release branch or `main` into a temp dir) with `[patch.crates-io]` pointing each `runkon-*` crate at this worktree, then `cargo build` and the conductor tests that exercise the change. Never edit the real conductor-ai checkout, and never run that build against the real `~/.conductor`: set `CONDUCTOR_HOME=$(mktemp -d)`.

- **Docs:** for a docs change, check each changed rule against the source and cite `file:line`.
- **Failure:** when the patched host build or the scenario fails, report the criterion as failed with the command and its output; don't merge.

## Pipeline changes

- A changed `.conductor/workflows/*.wf`: run `conductor workflow validate --dry-run <name>` from this worktree for each changed workflow (add `--input k=v` for required inputs). For a changed child workflow, also smoke the workflows that call it, up to the top-level ones. Put each run ID in `run_ids`.
