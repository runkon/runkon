//! The check on a fixture schema of its own: two big tables, `jobs` and its `events`, with the
//! broad columns `state` and `kind`, and a small table `settings`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use crate::origin::UNKNOWN_CRATE;
use crate::rules::{Problem, Reason};
use crate::sql::{self, key};
use crate::*;

const SCHEMA: &str = "
CREATE TABLE settings (id TEXT PRIMARY KEY, value TEXT);
CREATE TABLE jobs (id TEXT PRIMARY KEY, name TEXT NOT NULL, state TEXT NOT NULL,
                   parent_id TEXT, ended_at TEXT);
CREATE INDEX idx_jobs_state ON jobs (state);
CREATE INDEX idx_jobs_parent ON jobs (parent_id);
CREATE TABLE events (id TEXT PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs (id),
                     state TEXT NOT NULL, kind TEXT, note TEXT);
CREATE INDEX idx_events_job ON events (job_id);
CREATE INDEX idx_events_state_kind ON events (state, kind);
";

fn config() -> CheckConfig {
    CheckConfig::new(|| {
        let conn = rusqlite::Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA)?;
        Ok(conn)
    })
    .big_tables(["jobs", "events"])
    .broad_columns(["state", "kind"])
    .id_columns("events", ["id", "job_id"])
    .exceptions("fixture-exceptions.toml")
    .record_var("FIXTURE_SQL_RECORD_DIR")
}

/// The events of `ids` jobs that are done, with `plus` before the broad column.
fn done_events(ids: usize, plus: &str) -> String {
    format!(
        "SELECT job_id, note FROM events WHERE job_id IN ({}) AND {plus}state = 'done'",
        vec!["?"; ids].join(", ")
    )
}

fn statements(sql: &[&str]) -> BTreeSet<String> {
    sql.iter().map(|s| s.to_string()).collect()
}

fn run(sql: &[&str], exceptions: &Exceptions, origins: &Origins, full: bool) -> Report {
    check(&config(), &statements(sql), exceptions, origins, full).unwrap()
}

/// Check `sql` with no exceptions and no sources, so that everything counts as the host's.
fn check_all(sql: &[&str]) -> Report {
    run(sql, &Exceptions::default(), &Origins::default(), true)
}

fn problem(sql: &str) -> Option<Problem> {
    let mut report = check_all(&[sql]);
    assert!(report.violations.len() <= 1);
    report.violations.pop().map(|v| v.problem)
}

fn exceptions(entries: &[(&str, &str)]) -> std::result::Result<Exceptions, String> {
    let text: String = entries
        .iter()
        .map(|(statement, reason)| {
            format!(
                "[[exception]]\nstatement = {}\nreason = {}\n",
                toml::Value::String(statement.to_string()),
                toml::Value::String(reason.to_string())
            )
        })
        .collect();
    Exceptions::parse(&text)
}

fn write(root: &Path, path: &str, text: &str) {
    let path = root.join(path);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

// ── The rules ───────────────────────────────────────────────────────────────

#[test]
fn a_full_read_of_a_big_table_fails() {
    for (sql, table) in [
        ("SELECT * FROM events", "events"),
        // Through a covering index.
        ("SELECT COUNT(*) FROM jobs", "jobs"),
        ("SELECT e.note FROM events AS e", "events"),
        ("SELECT e.note FROM settings s, events e", "events"),
        ("UPDATE jobs SET name = 'x' WHERE name = 'y'", "jobs"),
        ("DELETE FROM jobs WHERE ended_at < ?1", "jobs"),
        (
            "INSERT INTO settings (id) SELECT id FROM jobs WHERE name = ?",
            "jobs",
        ),
        (
            "WITH a AS (SELECT id FROM jobs WHERE name = ?) SELECT * FROM a",
            "jobs",
        ),
    ] {
        let found = problem(sql).unwrap_or_else(|| panic!("passes: {sql}"));
        assert_eq!(
            (found.table.as_str(), found.reason),
            (table, Reason::FullRead),
            "{sql}"
        );
    }
}

#[test]
fn a_full_read_of_a_small_table_passes() {
    let report = check_all(&["SELECT * FROM settings", "SELECT COUNT(*) FROM settings"]);
    assert!(report.passed(), "{}", report.text(true));
    assert_eq!(report.checked(), 2);
}

#[test]
fn a_search_by_a_broad_column_with_ids_given_fails_and_one_by_id_passes() {
    for ids in [1, 2, 20] {
        let found = problem(&done_events(ids, "")).expect("the search by state fails");
        assert_eq!(found.table, "events");
        assert_eq!(found.reason, Reason::BroadSearch);
        assert!(problem(&done_events(ids, "+")).is_none(), "{ids} ids");
    }
}

#[test]
fn searches_and_small_tables_pass() {
    let report = check_all(&[
        "SELECT * FROM settings",
        "SELECT * FROM events WHERE job_id = ?",
        "SELECT * FROM jobs WHERE id = :id",
        "SELECT * FROM events e WHERE e.job_id IN (?, ?)",
        // No ids are given, and few rows have the state.
        "SELECT * FROM events WHERE state = 'running'",
        // The events' jobs come from another broad search, so no ids are given here either.
        "SELECT e.id, j.name FROM events e JOIN jobs j ON j.id = e.job_id \
         WHERE e.kind IS NOT NULL AND e.state = 'waiting' AND j.state IN (?, ?, ?)",
        "UPDATE jobs SET name = 'x' WHERE id = ?",
    ]);
    assert!(report.passed(), "{}", report.text(true));
    assert_eq!(report.not_explained, 0);
}

/// One recorded length of a list stands for all of them.
#[test]
fn a_list_is_also_explained_with_other_lengths() {
    let sql = "DELETE FROM t WHERE a IN (?1, ?2) AND b IN ('x')";
    let variants = sql::variants(sql, &sql::tokenize(sql));
    assert_eq!(variants.len(), 3);
    assert_eq!(variants[1], "DELETE FROM t WHERE a IN (?) AND b IN ('x')");
    assert_eq!(variants[2].matches('?').count(), 25);
}

/// An empty `IN ()` is a list for the key and for the variants alike.
#[test]
fn an_empty_list_is_one_list_for_the_key_and_the_variants() {
    let empty = "DELETE FROM t WHERE a IN ()";
    let one = "DELETE FROM t WHERE a IN (?)";
    assert_eq!(
        sql::key_of(&sql::tokenize(empty)),
        sql::key_of(&sql::tokenize(one))
    );
    let variants = sql::variants(empty, &sql::tokenize(empty));
    assert_eq!(variants.len(), 3);
    assert_eq!(variants[1], "DELETE FROM t WHERE a IN (?)");
}

#[test]
fn a_statement_that_cannot_be_explained_fails_only_for_a_big_table() {
    let found = problem("SELECT no_such_column FROM jobs").unwrap();
    assert!(matches!(found.reason, Reason::NotExplained(_)));

    let report = check_all(&["SELECT no_such_column FROM settings"]);
    assert!(report.passed());
    assert_eq!(report.not_explained, 1);
}

#[test]
fn other_statements_are_not_checked() {
    let report = check_all(&[
        "PRAGMA foreign_keys = ON",
        "EXPLAIN QUERY PLAN SELECT * FROM jobs",
        "INSERT INTO events (id) VALUES (?)",
        "BEGIN IMMEDIATE",
    ]);
    assert!(report.passed());
    assert!(report.summary().starts_with("0 statements checked"));
}

#[test]
fn no_table_is_big_unless_the_host_says_so() {
    let config = CheckConfig::new(|| {
        let conn = rusqlite::Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA)?;
        Ok(conn)
    });
    let report = check(
        &config,
        &statements(&["SELECT * FROM events", "SELECT COUNT(*) FROM jobs"]),
        &Exceptions::default(),
        &Origins::default(),
        true,
    )
    .unwrap();
    assert!(report.passed(), "{}", report.text(true));
}

#[test]
fn a_database_with_statistics_or_an_error_is_refused() {
    let with_statistics = CheckConfig::new(|| {
        let conn = rusqlite::Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA)?;
        conn.execute_batch("ANALYZE")?;
        Ok(conn)
    });
    let failing = CheckConfig::new(|| Err("no database".into()));
    for config in [with_statistics, failing] {
        let result = check(
            &config,
            &statements(&["SELECT 1"]),
            &Exceptions::default(),
            &Origins::default(),
            true,
        );
        assert!(matches!(result, Err(Error::Database(_))));
    }
}

// ── The key ─────────────────────────────────────────────────────────────────

#[test]
fn other_values_and_list_lengths_count_as_one_statement() {
    let same = [
        "SELECT a FROM t WHERE b IN (?, ?) AND c = 'x' LIMIT 5",
        "SELECT a\n  FROM t -- the rows\n WHERE b IN (?1) AND c = :c LIMIT ?",
        "SELECT a FROM t /* all */ WHERE b IN ('x', 'y', 'z') AND c = 'it''s' LIMIT 1e3;",
        "SELECT a FROM t WHERE b IN () AND c = @c LIMIT $n",
    ];
    for sql in same {
        assert_eq!(key(sql), "SELECT a FROM t WHERE b IN (?) AND c = ? LIMIT ?");
        assert_eq!(statement_key(sql), key(sql));
    }
    let report = check_all(&same);
    assert!(report.summary().starts_with("1 statements checked"));

    // A recorded statement of a big table, with other values and lists of other lengths.
    let report = check_all(&[
        "SELECT * FROM jobs WHERE id IN (?, ?) AND name = 'a'",
        "SELECT * FROM jobs WHERE id IN (?1, ?2, ?3, ?4) AND name = 'b'",
        "SELECT * FROM jobs WHERE id IN (?) AND name = ?",
    ]);
    assert_eq!(report.checked(), 1, "{}", report.text(true));

    assert_eq!(
        key("INSERT INTO t (a, b) VALUES (?, 1), (?, 2), (?, 3)"),
        key("INSERT INTO t (a,b) VALUES (?1, ?2)")
    );
}

#[test]
fn another_shape_changes_the_key() {
    assert_eq!(
        key("SELECT 1 WHERE +state = 'x'"),
        "SELECT ? WHERE +state = ?"
    );
    assert_ne!(
        key("SELECT 1 WHERE +state = 1"),
        key("SELECT 1 WHERE state = 1")
    );
    assert_ne!(key("SELECT \"a\" FROM t"), key("SELECT \"b\" FROM t"));
    assert_ne!(
        key("INSERT INTO t VALUES (?, ?)"),
        key("INSERT INTO t VALUES (?)")
    );
}

/// The report prints a key as the exception's statement, so reading one back must not change it.
#[test]
fn the_key_of_a_key_is_the_key() {
    for sql in [
        done_events(3, "+").as_str(),
        "SELECT COUNT(*), a - -1, - -b, x'00' || c ->> '$.d' FROM main.\"t u\" WHERE a <> -1.5",
        "UPDATE t SET a = a + 1 WHERE (b, c) IN (SELECT 1, +2) OR d NOT IN (?, ?)",
    ] {
        assert_eq!(key(&key(sql)), key(sql));
    }
}

// ── Exceptions ──────────────────────────────────────────────────────────────

#[test]
fn an_exception_with_a_reason_lets_its_statement_pass() {
    let recorded = ["SELECT * FROM jobs WHERE name IN (?, ?)"];
    // Another spelling of the same statement.
    let allowed = exceptions(&[(
        "SELECT *\n  FROM jobs WHERE name IN ('a')",
        "the jobs of one name, a small set",
    )])
    .unwrap();
    let report = run(&recorded, &allowed, &Origins::default(), true);
    assert!(report.passed(), "{}", report.text(true));
    assert!(report.violations.is_empty());
    assert_eq!(report.excepted.len(), 1);
}

#[test]
fn a_bad_exceptions_file_is_an_error() {
    let sql = "SELECT * FROM jobs";
    assert!(exceptions(&[(sql, " ")]).unwrap_err().contains("no reason"));
    assert!(exceptions(&[("", "why")]).is_err());
    assert!(exceptions(&[(sql, "one"), ("SELECT  * FROM jobs;", "two")])
        .unwrap_err()
        .contains("two exceptions"));
    assert!(Exceptions::parse("[[exception]]\nstatement = 'x'").is_err());
    assert!(
        Exceptions::parse("[[exception]]\nstatement = 'x'\nreason = 'y'\nowner = 'z'").is_err()
    );

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("exceptions.toml");
    assert!(matches!(Exceptions::load(&path), Err(Error::Io { .. })));
    std::fs::write(&path, "[[exception]]\nstatement = 'x'").unwrap();
    assert!(matches!(
        Exceptions::load(&path),
        Err(Error::Exceptions { .. })
    ));
}

#[test]
fn a_stale_exception_is_an_error_on_a_full_run_only() {
    let recorded = ["SELECT * FROM settings"];
    let stale = exceptions(&[("SELECT * FROM jobs", "gone")]).unwrap();
    let origins = Origins::default();

    let full = run(&recorded, &stale, &origins, true);
    assert!(!full.passed());
    assert!(full
        .text(false)
        .contains("error: stale query plan exception: SELECT * FROM jobs"));

    let partial = run(&recorded, &stale, &origins, false);
    assert!(partial.passed(), "{}", partial.text(true));
}

#[test]
fn an_exception_whose_statement_passes_is_only_noted() {
    let sql = "SELECT * FROM jobs WHERE id = ?";
    let needless = exceptions(&[(sql, "was slow")]).unwrap();
    let report = run(&[sql], &needless, &Origins::default(), true);
    assert!(report.passed());
    assert!(report.text(false).contains("note: "));
}

// ── The report ──────────────────────────────────────────────────────────────

#[test]
fn a_violation_names_the_statement_the_table_the_plan_and_the_fix() {
    let report = check_all(&[&done_events(2, "")]);
    let text = report.text(false);
    for part in [
        "error: query plan: SELECT job_id, note FROM events",
        "events by a column with few different values",
        "statement: SELECT job_id",
        "idx_events_state_kind",
        "write `+` before the broad column",
        "add this to fixture-exceptions.toml with a reason",
        "[[exception]]\nstatement = ",
    ] {
        assert!(text.contains(part), "no {part:?} in:\n{text}");
    }
    assert_eq!(
        text.lines().last(),
        Some("1 statements checked, 1 violations, 0 exceptions used, 0 left out (only in tests)")
    );

    // The printed entry works once it has a reason.
    let start = text.find("[[exception]]").unwrap();
    let end = text.find("\nstatements checked per crate").unwrap();
    let entry = &text[start..end];
    let allowed = Exceptions::parse(&entry.replace("reason = \"\"", "reason = \"known\"")).unwrap();
    let report = run(&[&done_events(2, "")], &allowed, &Origins::default(), true);
    assert!(report.passed(), "{}", report.text(true));
}

#[test]
fn the_report_counts_the_statements_of_each_crate() {
    let origins = Origins::of_sources(
        "store",
        &["const A: &str = \"SELECT * FROM jobs WHERE id = ?\";"],
    );
    let report = run(
        &[
            "SELECT * FROM jobs WHERE id = 'a'",
            "SELECT * FROM events WHERE job_id = ?",
        ],
        &Exceptions::default(),
        &origins,
        true,
    );
    let counts: Vec<(&str, usize)> = report
        .per_crate()
        .iter()
        .map(|(k, v)| (k.as_str(), *v))
        .collect();
    assert_eq!(counts, [("store", 1), (UNKNOWN_CRATE, 1)]);
    let text = report.text(false);
    assert!(text.contains("statements checked per crate"), "{text}");
    assert!(text.contains("  store: 1\n"), "{text}");
}

// ── The origin ──────────────────────────────────────────────────────────────

const SOURCE: &str = r##"
//! "SELECT comment FROM jobs"
const PLAIN: &str = "SELECT both FROM jobs";
fn load<'a>(x: &'a str) -> char {
    let quote = '"';
    let sql = format!("SELECT {COLS} FROM jobs \
                       WHERE {filter}");
    let raw = r#"SELECT "raw" FROM jobs"#;
    '\''
}

#[cfg(test)]
fn helper(
    table: &str,
) -> i64 {
    count(&format!("SELECT COUNT(*) FROM {table}"));
}

fn after() {
    run("DELETE FROM jobs");
}

#[cfg(test)]
mod tests {
    fn t() {
        run("SELECT both FROM jobs; SELECT test_only FROM jobs WHERE id = 'x'");
        run("DELETE FROM jobs");
        run(&format!("SELECT {cols} FROM jobs WHERE {x} = 1"));
    }
}
"##;

#[test]
fn only_sql_that_is_in_test_code_alone_is_left_out() {
    let origins = Origins::of_sources("store", &[SOURCE]);
    for (sql, test_only) in [
        ("SELECT test_only FROM jobs WHERE id = ?", true),
        ("SELECT COUNT(*) FROM events", true),
        // In both.
        ("SELECT both FROM jobs", false),
        ("DELETE FROM jobs", false),
        // A template of the host's code and one of a test match.
        ("SELECT a FROM jobs WHERE b = 2", false),
        ("SELECT a, b FROM jobs WHERE c = 1 AND d = 2", false),
        ("SELECT \"raw\" FROM jobs", false),
        // Nowhere, so unclear.
        ("SELECT comment FROM jobs", false),
        ("SELECT other FROM jobs, settings", false),
    ] {
        assert_eq!(origins.is_test_only(&key(sql)), test_only, "{sql}");
    }

    let recorded = ["SELECT COUNT(*) FROM events", "DELETE FROM jobs"];
    let report = run(&recorded, &Exceptions::default(), &origins, true);
    assert_eq!(report.only_in_tests.len(), 1);
    assert_eq!(report.violations.len(), 1);
    assert!(report
        .text(true)
        .contains("left out, only in tests: SELECT COUNT"));
}

/// Files of test modules, `tests/` folders, test attributes the host adds and test crates are
/// test code.
#[test]
fn the_scan_finds_test_files() {
    let root = tempfile::tempdir().unwrap();
    let root_path = root.path();
    write(root_path, "krate/Cargo.toml", "");
    write(
        root_path,
        "krate/src/lib.rs",
        "mod store;\n#[cfg(any(test, feature = \"test-helpers\"))]\npub mod helpers;\n",
    );
    write(
        root_path,
        "krate/src/store.rs",
        "const A: &str = \"SELECT a FROM t\";\n#[cfg(test)]\nmod tests;\n",
    );
    write(
        root_path,
        "krate/src/store/tests.rs",
        "// \nrun(\"SELECT b FROM t\");",
    );
    write(
        root_path,
        "krate/src/helpers/deep/x.rs",
        "run(\"SELECT c FROM t\");",
    );
    write(root_path, "krate/tests/api.rs", "run(\"SELECT d FROM t\");");
    write(root_path, "support/Cargo.toml", "");
    write(root_path, "support/src/lib.rs", "run(\"SELECT e FROM t\");");
    let hosted = config()
        .sources(root_path)
        .test_attribute("#[cfg(any(test, feature = \"test-helpers\"))]")
        .test_crate("support");
    let origins = Origins::scan(&hosted).unwrap();
    assert!(!origins.is_test_only("SELECT a FROM t"));
    assert_eq!(origins.crate_of("SELECT a FROM t"), "krate");
    for column in ["b", "c", "d", "e"] {
        assert!(
            origins.is_test_only(&format!("SELECT {column} FROM t")),
            "{column}"
        );
    }
    assert_eq!(origins.crate_of("SELECT e FROM t"), "support");

    // Without the host's attribute and test crate, the helpers count as the host's.
    let origins = Origins::scan(&config().sources(root_path)).unwrap();
    assert!(!origins.is_test_only("SELECT c FROM t"));
    assert!(!origins.is_test_only("SELECT e FROM t"));

    let empty = tempfile::tempdir().unwrap();
    assert!(matches!(
        Origins::scan(&config().sources(empty.path())),
        Err(Error::NoSources(_))
    ));
}

// ── The records ─────────────────────────────────────────────────────────────

#[test]
fn the_records_of_several_processes_are_joined() {
    let one = tempfile::tempdir().unwrap();
    let two = tempfile::tempdir().unwrap();
    std::fs::write(
        one.path().join("1-1.jsonl"),
        "\"SELECT 1\"\n\"SELECT\\n 2\"\n",
    )
    .unwrap();
    std::fs::write(one.path().join("2-1.jsonl"), "\"SELECT 1\"\n").unwrap();
    std::fs::write(one.path().join("notes.txt"), "not a record").unwrap();
    std::fs::write(two.path().join("3-1.jsonl"), "\"SELECT 3\"\n").unwrap();
    let dirs = [one.path().to_path_buf(), two.path().to_path_buf()];
    assert_eq!(
        read_records(&dirs, "FIXTURE_SQL_RECORD_DIR").unwrap(),
        statements(&["SELECT 1", "SELECT\n 2", "SELECT 3"])
    );
}

#[test]
fn missing_or_broken_records_are_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let dirs = [dir.path().to_path_buf()];
    let empty = read_records(&dirs, "FIXTURE_SQL_RECORD_DIR").unwrap_err();
    assert!(
        empty.to_string().contains("FIXTURE_SQL_RECORD_DIR"),
        "{empty}"
    );
    let missing: [PathBuf; 1] = [dir.path().join("missing")];
    assert!(matches!(read_records(&missing, "V"), Err(Error::Io { .. })));
    std::fs::write(dir.path().join("1-1.jsonl"), "SELECT 1\n").unwrap();
    assert!(matches!(
        read_records(&dirs, "V"),
        Err(Error::Record { line: 1, .. })
    ));
}

// ── Neutral ─────────────────────────────────────────────────────────────────

/// The crate's sources, README and manifest name no host: everything about a host comes from
/// its config.
#[test]
fn the_crate_names_no_host() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = vec![root.join("README.md"), root.join("Cargo.toml")];
    for entry in std::fs::read_dir(root.join("src")).unwrap() {
        files.push(entry.unwrap().path());
    }
    // Spelled in pieces, so this file doesn't hold the words it looks for.
    let words: Vec<String> = [
        ["con", "ductor"].concat(),
        ["CON", "DUCTOR"].concat(),
        ["workflow", "_runs"].concat(),
        ["agent", "_run"].concat(),
    ]
    .into();
    for file in files {
        let text = std::fs::read_to_string(&file).unwrap();
        for word in &words {
            assert!(
                !text.contains(word.as_str()),
                "{} names {word}",
                file.display()
            );
        }
    }
}
