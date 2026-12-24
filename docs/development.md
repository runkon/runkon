# Development

## Query plan check

A query can look right and still read a whole table, because SQLite picks an index by its own rules, and only `EXPLAIN QUERY PLAN` shows it. So CI checks the plan of every SQL statement the tests of runkon-flow, runkon-pool, runkon-queue and runkon-ops run, with the [`runkon-sql-check`](../runkon-sql-check/) crate.

**How it works.**

1. The tests open their SQLite connections with the helpers of `runkon_test_support::sql` (`memory_conn`, `file_conn`, `memory_shared`, `file_shared`, or `record_sql` on a connection opened another way). With `RUNKON_SQL_RECORD_DIR` set to a folder, each connection writes the distinct statements it runs there, one file per process. Without it nothing is recorded and no file is written.
2. `check-query-plans` (the binary of the unpublished `runkon-query-plans` crate) joins the records, counts a statement once whatever its values or the length of its `IN` lists, and explains each one on an empty in-memory database that runkon-flow's, runkon-pool's and runkon-queue's own migrations make.
3. A statement fails when its plan reads all of a big table, or searches one by broad columns only although the statement gives ids. The big tables are those that grow with the history: `workflow_runs`, `workflow_run_steps`, `workflow_run_waits`, `runkon_queue_items`, `runkon_queue_attempts` and `runkon_queue_hold_log` (`runkon-query-plans/src/lib.rs`). runkon-pool's own tables keep no ended rows.
4. SQL that only test code writes is left out: the check reads the string literals of the workspace's sources, and counts the code of `tests/` folders, of `#[cfg(test)]` and `#[cfg(any(test, feature = "test-utils"))]` items, and of `runkon-test-support` as test code.

CI's required **Test** job records during its `cargo test` step and then runs the check with `--full`, and uploads the report as the `query-plan-report` artifact.

**Run it locally.**

```sh
scripts/check-query-plans.sh            # the whole suite; a stale exception is an error
scripts/check-query-plans.sh -p runkon-queue   # one crate's tests; stale exceptions aren't checked
```

The exit code is 0 when every plan passes, 1 on a violation or a stale exception, and 2 when the check couldn't run (the tests failed, a usage error). The report is in `target/query-plans/report.txt`, with the statements checked per crate.

**A violation.** The report gives the statement, the table, the plan and what to do. Fix the query when you can: for a search by a broad column, a `+` before that column (`+status = 'waiting'`) keeps SQLite off its index. A violation that needs an index gets a ticket of its own; no index is added in the same change. When the plan has to stay, paste the entry the report prints into `runkon-query-plans/query-plan-exceptions.toml` and give the reason. A statement counts by its shape, so the entry matches it with other values and other `IN` list lengths. On a full run, an entry that matches no recorded statement is an error: remove it.

**What it doesn't see.** SQL that no test runs, and plans that depend on the data: the database is empty and has no statistics, as a new database has none. A test that calls `Connection::trace` on a recorded connection stops its recording, because SQLite's legacy trace clears the profile callback the recorder uses; call `record_sql` again after it.
