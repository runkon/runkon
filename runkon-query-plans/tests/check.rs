//! The `check-query-plans` binary that CI runs: a recorded violation fails it with exit code 1
//! and an exception entry ready to paste, a clean record passes, and a check that can't run
//! has exit code 2. The fixtures' SQL is only in `tests/fixtures`, so that the scan of the
//! sources doesn't take it for a test's statement.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use runkon_sql_check::{check, read_records, Exceptions, Origins};

/// nextest sets the variable when it runs the tests from an archive, where the path known at
/// compile time doesn't exist.
fn binary() -> PathBuf {
    std::env::var_os("NEXTEST_BIN_EXE_check-query-plans")
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_check-query-plans").into())
        .into()
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

/// Run the binary on the records of `fixture`, without `--full`: the fixtures hold a few
/// statements, so the checked-in exceptions would be stale.
fn run(fixture_name: &str, report: &Path) -> Output {
    Command::new(binary())
        .arg("--records")
        .arg(fixture(fixture_name))
        .arg("--report")
        .arg(report)
        .output()
        .unwrap()
}

#[test]
fn a_violation_fails_the_check_with_an_entry_to_paste() {
    let dir = tempfile::tempdir().unwrap();
    let report = dir.path().join("report.txt");
    let out = run("violation", &report);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let stdout = String::from_utf8(out.stdout).unwrap();
    for part in [
        "error: query plan: ",
        "reads all of workflow_runs",
        "runkon-query-plans/query-plan-exceptions.toml",
        "[[exception]]\nstatement = ",
        "1 violations",
    ] {
        assert!(stdout.contains(part), "no {part:?} in:\n{stdout}");
    }
    let report = std::fs::read_to_string(report).unwrap();
    assert!(report.contains("statements checked per crate"), "{report}");
}

#[test]
fn a_clean_record_passes_the_check() {
    let dir = tempfile::tempdir().unwrap();
    let out = run("clean", &dir.path().join("report.txt"));
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("0 violations"), "{stdout}");
}

#[test]
fn a_check_that_cannot_run_has_its_own_exit_code() {
    let out = Command::new(binary()).arg("--full").output().unwrap();
    assert_eq!(out.status.code(), Some(2), "{out:?}");

    let empty = tempfile::tempdir().unwrap();
    let out = Command::new(binary())
        .arg("--records")
        .arg(empty.path())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains(runkon_query_plans::RECORD_VAR), "{stderr}");
}

/// The checked-in exceptions parse, the migrations make a database the check accepts, and
/// the scan reads runkon's sources: the same violation passes once it has an exception.
#[test]
fn the_config_builds_and_an_exception_lets_the_violation_pass() {
    let root = runkon_query_plans::workspace_root();
    let config = runkon_query_plans::config(&root);
    let checked_in = Exceptions::load(config.exceptions_path()).unwrap();
    assert!(!checked_in.is_empty());

    let records = read_records(&[fixture("violation")], runkon_query_plans::RECORD_VAR).unwrap();
    let origins = Origins::scan(&config).unwrap();
    let failing = check(&config, &records, &checked_in, &origins, false).unwrap();
    assert!(!failing.passed(), "{}", failing.text(true));

    let violation = records
        .iter()
        .find(|s| s.contains(" LIKE "))
        .expect("the fixture's violation");
    let text = format!(
        "[[exception]]\nstatement = {}\nreason = \"a fixture\"\n",
        serde_json::to_string(violation).unwrap()
    );
    let allowed = Exceptions::parse(&text).unwrap();
    let report = check(&config, &records, &allowed, &origins, false).unwrap();
    assert!(report.passed(), "{}", report.text(true));
}

/// The test helpers record with the variable the binary names.
#[test]
fn the_record_variable_is_the_test_helpers_one() {
    assert_eq!(
        runkon_query_plans::RECORD_VAR,
        runkon_test_support::sql::SQL_RECORD_VAR
    );
}
