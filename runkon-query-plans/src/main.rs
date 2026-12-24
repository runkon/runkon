//! Checks the query plan of every SQL statement that runkon's tests recorded. Run it through
//! `scripts/check-query-plans.sh`; what it checks is in docs/development.md, "Query plan check".
//!
//! Usage: `check-query-plans --records <dir>... [--full] [--report <file>] [--verbose]`.
//! Exit code: 0 when every plan passes, 1 on a violation or a stale exception, 2 when the check
//! couldn't run.

use std::process::ExitCode;

fn main() -> ExitCode {
    let config = runkon_query_plans::config(&runkon_query_plans::workspace_root());
    runkon_sql_check::cli::run(&config, std::env::args().skip(1))
}
