# runkon-sql-check

Check the SQLite query plan of every SQL statement a test suite runs, and fail on a statement that reads all of a big table.

[![crates.io](https://img.shields.io/crates/v/runkon-sql-check.svg)](https://crates.io/crates/runkon-sql-check)
[![docs.rs](https://docs.rs/runkon-sql-check/badge.svg)](https://docs.rs/runkon-sql-check)
[![CI](https://github.com/runkon/runkon/actions/workflows/ci.yml/badge.svg)](https://github.com/runkon/runkon/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)

## What it is

A query can look right and still read a whole table, because SQLite picks an index by its own rules, and only `EXPLAIN QUERY PLAN` shows it. This crate is for tests and CI:

1. **Recording.** `record(&mut conn, "MYAPP_SQL_RECORD_DIR")` makes a `rusqlite` connection write each distinct statement it runs to the folder the variable names: one file per process, readable by its owner only, with each statement once, as its SQL text with the placeholders and never the bound values. When the variable is unset or empty it installs nothing and writes nothing. SQLite has one profile callback per connection, so a host that already has one uses `record_beside`, which records and then calls the host's.
2. **The check.** It joins the records of many processes, counts a statement once whatever its values, its `IN` list lengths or its repeated `VALUES` groups, and explains each one on an empty database the host makes. A statement fails when its plan reads all of a big table (a scan, a covering index scan or an automatic index), or searches a big table by broad columns only although the statement gives ids it could search by.
3. **What it lets through.** SQL that only test code writes, found in the string literals of the host's sources, and the entries of a checked-in exceptions file, each with a reason. On a full run of the suite an exception that matches no recorded statement is an error, so the file can't go stale. On a partial run it isn't.

The report gives each violation with its plan, what to do, and an exception entry ready to paste, then the number of statements checked per crate.

Nothing about a host is built in. The host gives, in a `CheckConfig`: the big tables, the broad columns, the id columns of each table, a function that makes the empty database, the exceptions file, and its sources with the attributes and crates that mark test code.

What it doesn't see: SQL that no test runs, and plans that depend on the data, since the database is empty and has no statistics.

## Install

```toml
[dev-dependencies]
runkon-sql-check = "0.26.0-alpha"
```

## Example

In the host's test helper, after the migrations so their SQL isn't recorded:

```rust,no_run
fn test_conn() -> rusqlite::Connection {
    let mut conn = rusqlite::Connection::open_in_memory().unwrap();
    // ... migrate ...
    runkon_sql_check::record(&mut conn, "MYAPP_SQL_RECORD_DIR");
    conn
}
```

A check binary, `src/bin/check-query-plans.rs`:

```rust,no_run
use std::process::ExitCode;

use runkon_sql_check::CheckConfig;

fn main() -> ExitCode {
    let config = CheckConfig::new(|| {
        let conn = rusqlite::Connection::open_in_memory()?;
        // The host's own migrations, on an empty database.
        conn.execute_batch(
            "CREATE TABLE events (id TEXT PRIMARY KEY, job_id TEXT NOT NULL, state TEXT NOT NULL);
             CREATE INDEX idx_events_job ON events (job_id);
             CREATE INDEX idx_events_state ON events (state);",
        )?;
        Ok(conn)
    })
    .big_tables(["events"])
    .broad_columns(["state"])
    .id_columns("events", ["id", "job_id"])
    .exceptions("query-plan-exceptions.toml")
    .sources(".")
    .record_var("MYAPP_SQL_RECORD_DIR");
    runkon_sql_check::cli::run(&config, std::env::args().skip(1))
}
```

Run the tests with the variable set, then the check:

```sh
records=$(mktemp -d)
MYAPP_SQL_RECORD_DIR="$records" cargo test --workspace
cargo run --bin check-query-plans -- --records "$records" --full --report target/query-plans.txt
```

The exit code is 0 when every plan passes, 1 on a violation or a stale exception, and 2 when the check couldn't run. An entry of the exceptions file:

```toml
[[exception]]
statement = "SELECT id FROM events ORDER BY id DESC LIMIT ?"
reason = "The newest page: it reads the primary key and stops at the limit."
```

A statement counts by its shape, so the entry matches it with other values, other whitespace and other `IN` list lengths. Fix a query rather than add an entry: for a search by a broad column, a `+` before that column (`+state = 'done'`) keeps SQLite off its index.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.
