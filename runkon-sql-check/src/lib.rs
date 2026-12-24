//! Check the SQLite query plan of every SQL statement a test suite runs.
//!
//! A query can look right and still read a whole table, because SQLite picks an index by its
//! own rules, and only `EXPLAIN QUERY PLAN` shows it. This crate has two parts:
//!
//! - **Recording** ([`record()`]): the host's tests make their connections write each distinct
//!   statement to the folder an environment variable names. Without the variable nothing is
//!   installed and nothing is written.
//! - **The check** ([`check()`], or [`cli::run`] for a binary): it joins the records of many
//!   processes, keys each statement (values become `?`, and `IN (…)` lists and repeated
//!   `VALUES` groups count as one), explains it on an empty database the host makes, and fails
//!   on a plan that reads all of a big table, or searches one by broad columns only although
//!   the statement gives ids. It leaves out SQL that only test code writes, applies a
//!   checked-in exceptions file, and reports each violation with an entry ready to paste.
//!
//! The host gives everything about its schema in a [`CheckConfig`]: the big tables, the broad
//! columns, the id columns, the empty database, the exceptions file and its sources.
//!
//! What it doesn't see: SQL that no test runs, and plans that depend on the data, since the
//! database is empty and has no statistics.

mod config;
mod error;
mod exceptions;
mod origin;
pub mod record;
mod report;
mod rules;
mod sql;

pub mod cli;

#[cfg(test)]
mod tests;

pub use config::CheckConfig;
pub use error::{BoxError, Error, Result};
pub use exceptions::Exceptions;
pub use origin::Origins;
pub use record::{record, record_beside, record_statement};
pub use report::Report;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use error::io;
use report::Violation;
use rules::{Outcome, Planner};

/// The key that identifies a statement: its text with one spelling of the whitespace, `?` for
/// every value and placeholder, and one entry in each `IN` list and `VALUES` list. An exception
/// matches a recorded statement when their keys are equal.
pub fn statement_key(sql: &str) -> String {
    sql::key(sql)
}

/// Join the records of many processes: the distinct statements in every `.jsonl` file in
/// `dirs`. No statement at all is an error, which names `var`, so that a recording that broke
/// can't pass.
pub fn read_records(dirs: &[PathBuf], var: &str) -> Result<BTreeSet<String>> {
    let mut statements = BTreeSet::new();
    for dir in dirs {
        for entry in std::fs::read_dir(dir).map_err(io(dir))? {
            let path = entry.map_err(io(dir))?.path();
            if path.extension().is_none_or(|e| e != "jsonl") {
                continue;
            }
            let text = std::fs::read_to_string(&path).map_err(io(&path))?;
            for (i, line) in text.lines().enumerate() {
                let sql = serde_json::from_str(line).map_err(|e| Error::Record {
                    path: path.clone(),
                    line: i + 1,
                    message: e.to_string(),
                })?;
                statements.insert(sql);
            }
        }
    }
    if statements.is_empty() {
        return Err(Error::NoRecords(var.to_owned()));
    }
    Ok(statements)
}

/// Check the recorded `statements`. With `full`, the whole suite was recorded, so an exception
/// that matches none of them is an error.
pub fn check(
    config: &CheckConfig,
    statements: &BTreeSet<String>,
    exceptions: &Exceptions,
    origins: &Origins,
    full: bool,
) -> Result<Report> {
    // Statements that differ only in their values count as one, but each text is explained: a
    // literal can decide the plan.
    let mut by_key: BTreeMap<String, Vec<&str>> = BTreeMap::new();
    for text in statements {
        let tokens = sql::tokenize(text);
        if sql::is_explainable(&tokens) {
            by_key.entry(sql::key_of(&tokens)).or_default().push(text);
        }
    }

    let planner = Planner::new(config)?;
    let mut report = Report::new(by_key.len(), display(config.exceptions_path()));
    for (key, texts) in &by_key {
        *report
            .per_crate
            .entry(origins.crate_of(key).to_owned())
            .or_default() += 1;
        let reason = exceptions.reason(key);
        let mut problem = None;
        for text in texts {
            match planner.check(text) {
                Outcome::Passes => {}
                Outcome::Skipped => {
                    report.not_explained += 1;
                    break;
                }
                Outcome::Fails(p) => {
                    problem = Some(p);
                    break;
                }
            }
        }
        match (problem, reason) {
            (Some(_), Some(reason)) => report.excepted.push((key.clone(), reason.to_owned())),
            (None, Some(_)) => report.needless_exceptions.push(key.clone()),
            (None, None) => {}
            (Some(problem), None) => {
                let violation = Violation {
                    key: key.clone(),
                    problem,
                };
                if origins.is_test_only(key) {
                    report.only_in_tests.push(violation);
                } else {
                    report.violations.push(violation);
                }
            }
        }
    }
    if full {
        report.stale_exceptions = exceptions
            .keys()
            .filter(|key| !by_key.contains_key(*key))
            .cloned()
            .collect();
    }
    Ok(report)
}

fn display(path: &Path) -> String {
    path.display().to_string()
}
