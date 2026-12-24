//! Opt-in record of the SQL a process runs, for the check.
//!
//! The host names an environment variable, such as `MYAPP_SQL_RECORD_DIR`, and sets it to an
//! absolute folder for a test run. Each process then creates one file in that folder, at its
//! first statement, readable by its owner only, and writes each distinct statement to it once,
//! as a line holding one JSON string. The SQL has its placeholders, never the bound values.
//! When the variable is unset or empty, no callback is installed and no file is made.
//!
//! Recording uses the connection's profile callback ([`Connection::profile`]). SQLite has one
//! per connection, so a host that already has one uses [`record_beside`], or calls
//! [`record_statement`] from its own. SQLite's legacy trace clears the profile callback's flag:
//! a [`Connection::trace`] call after [`record`] stops the recording on that connection.
//!
//! The callback is a plain `fn`, so the recorder is one for the whole process. It reads the
//! variable named by the first call of this module and keeps its folder from then on.

use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::Duration;

use rusqlite::Connection;

/// A host's own profile callback, as [`record_beside`] takes it.
pub type ProfileFn = fn(&str, Duration);

struct Recorder {
    var: String,
    dir: PathBuf,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    seen: HashSet<String>,
    file: Option<std::fs::File>,
    /// The folder can't be written; the warning was printed.
    failed: bool,
}

static RECORDER: OnceLock<Option<Recorder>> = OnceLock::new();
static HOST: OnceLock<ProfileFn> = OnceLock::new();

/// The process's recorder, made from `var` at the first call; `None` when the variable is unset
/// or empty.
fn recorder(var: &str) -> Option<&'static Recorder> {
    RECORDER
        .get_or_init(|| {
            let dir = std::env::var_os(var).filter(|v| !v.is_empty())?;
            Some(Recorder {
                var: var.to_owned(),
                dir: dir.into(),
                state: Mutex::default(),
            })
        })
        .as_ref()
}

/// The recorder, once a call made it.
fn installed() -> Option<&'static Recorder> {
    RECORDER.get().and_then(Option::as_ref)
}

/// Create this process's file, readable by its owner only. It must be new, so a link planted
/// in its place isn't followed.
fn create_file(dir: &Path) -> std::io::Result<std::fs::File> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let name = format!("{}-{nanos}.jsonl", std::process::id());
    let mut opts = std::fs::OpenOptions::new();
    opts.append(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(dir.join(name))
}

impl Recorder {
    /// Write `sql` unless this process already did. Each line is written at once, because tests
    /// kill child processes.
    fn record(&self, sql: &str) {
        // A blocking lock: a statement left out here would make its exception look stale.
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.failed || state.seen.contains(sql) {
            return;
        }
        state.seen.insert(sql.to_owned());
        if let Err(e) = self.write(&mut state, sql) {
            state.failed = true;
            // Not `eprintln!`: it panics when stderr is closed.
            let _ = writeln!(
                std::io::stderr(),
                "runkon-sql-check: {}: cannot write to {}: {e}",
                self.var,
                self.dir.display()
            );
        }
    }

    fn write(&self, state: &mut State, sql: &str) -> std::io::Result<()> {
        let mut line = serde_json::to_string(sql)?;
        line.push('\n');
        if state.file.is_none() {
            state.file = Some(create_file(&self.dir)?);
        }
        match state.file.as_mut() {
            Some(file) => file.write_all(line.as_bytes()),
            None => Ok(()),
        }
    }
}

fn on_profile(sql: &str, _: Duration) {
    if let Some(recorder) = installed() {
        recorder.record(sql);
    }
}

fn on_profile_beside(sql: &str, dur: Duration) {
    on_profile(sql, dur);
    if let Some(host) = HOST.get() {
        host(sql, dur);
    }
}

/// Record what `conn` runs from now on, when the variable `var` is set and not empty. Returns
/// whether it installed the recorder. Call it after the host's migrations, so that their SQL
/// isn't recorded.
///
/// It replaces the connection's profile callback; keep a host's own with [`record_beside`].
pub fn record(conn: &mut Connection, var: &str) -> bool {
    if recorder(var).is_none() {
        return false;
    }
    conn.profile(Some(on_profile));
    true
}

/// [`record`] for a host that has a profile callback of its own: the installed callback records
/// the statement, then calls `host`. When `var` is unset or empty it installs `host` alone, so
/// the host's behaviour doesn't change. Returns whether it records.
///
/// The process keeps the `host` of its first call.
pub fn record_beside(conn: &mut Connection, var: &str, host: ProfileFn) -> bool {
    if recorder(var).is_none() {
        conn.profile(Some(host));
        return false;
    }
    let _ = HOST.set(host);
    conn.profile(Some(on_profile_beside));
    true
}

/// Record `sql` when the variable `var` is set and not empty, for a host that calls the
/// recorder from a callback of its own.
pub fn record_statement(var: &str, sql: &str) {
    if let Some(recorder) = recorder(var) {
        recorder.record(sql);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// The variable these tests' child processes record with.
    const VAR: &str = "SQL_CHECK_TEST_RECORD_DIR";
    /// Which child to run: `record` or `beside`.
    const CHILD: &str = "SQL_CHECK_TEST_RECORD_CHILD";
    /// Whether the child expects to record: `1` or `0`.
    const EXPECT: &str = "SQL_CHECK_TEST_RECORD_EXPECT";

    static HOST_CALLS: AtomicUsize = AtomicUsize::new(0);

    fn count_host_call(_: &str, _: Duration) {
        HOST_CALLS.fetch_add(1, Ordering::SeqCst);
    }

    fn count(conn: &Connection, sql: &str) -> i64 {
        conn.query_row(sql, [], |r| r.get(0)).unwrap()
    }

    fn schema(conn: &Connection) {
        conn.execute_batch("CREATE TABLE items (id TEXT PRIMARY KEY, name TEXT)")
            .unwrap();
    }

    /// Runs in the child processes of the tests below: the variable is read once per process.
    #[test]
    fn child_runs_statements() {
        let Ok(child) = std::env::var(CHILD) else {
            return;
        };
        let expect = std::env::var(EXPECT).is_ok_and(|v| v == "1");
        let mut first = Connection::open_in_memory().unwrap();
        let mut second = Connection::open_in_memory().unwrap();
        // The schema is made before the recorder, so its SQL isn't recorded.
        schema(&first);
        schema(&second);
        match child.as_str() {
            "record" => {
                assert_eq!(record(&mut first, VAR), expect);
                assert_eq!(record(&mut second, VAR), expect);
            }
            "beside" => {
                assert_eq!(record_beside(&mut first, VAR, count_host_call), expect);
                assert_eq!(record_beside(&mut second, VAR, count_host_call), expect);
            }
            other => panic!("unknown child {other}"),
        }
        count(&first, "SELECT COUNT(*) FROM items WHERE name = 'one'");
        count(&first, "SELECT COUNT(*) FROM items WHERE name = 'one'");
        count(&first, "SELECT COUNT(*) FROM items WHERE name = 'two'");
        // The same statement on another connection is still written once.
        count(&second, "SELECT COUNT(*) FROM items WHERE name = 'one'");
        count(&second, "SELECT COUNT(*) FROM items WHERE name = 'three'");
        if child == "beside" {
            assert!(
                HOST_CALLS.load(Ordering::SeqCst) >= 5,
                "the host's callback ran {} times",
                HOST_CALLS.load(Ordering::SeqCst)
            );
        }
    }

    /// Run [`child_runs_statements`] in a process of its own, with `cwd` as its folder and the
    /// variable set to `record_dir`.
    fn run_child(child: &str, cwd: &Path, record_dir: Option<&Path>, expect: bool) {
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", "record::tests::child_runs_statements"])
            .env(CHILD, child)
            .env(EXPECT, if expect { "1" } else { "0" })
            .current_dir(cwd);
        match record_dir {
            Some(dir) => cmd.env(VAR, dir),
            None => cmd.env_remove(VAR),
        };
        let out = cmd.output().unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && stdout.contains("1 passed"),
            "stdout: {stdout}\nstderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn files(dir: &Path) -> Vec<PathBuf> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect()
    }

    fn recorded(dir: &Path) -> Vec<String> {
        let files = files(dir);
        assert_eq!(files.len(), 1, "one file per process: {files:?}");
        std::fs::read_to_string(&files[0])
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    #[test]
    fn each_statement_is_written_once_in_an_owner_only_file() {
        let cwd = tempfile::tempdir().unwrap();
        let records = tempfile::tempdir().unwrap();
        run_child("record", cwd.path(), Some(records.path()), true);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let file = &files(records.path())[0];
            let mode = std::fs::metadata(file).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let statements = recorded(records.path());
        for name in ["one", "two", "three"] {
            let sql = format!("SELECT COUNT(*) FROM items WHERE name = '{name}'");
            let times = statements.iter().filter(|s| **s == sql).count();
            assert_eq!(times, 1, "{sql}: {statements:?}");
        }
        assert!(
            !statements.iter().any(|s| s.contains("CREATE TABLE")),
            "the schema's SQL was recorded: {statements:?}"
        );
        assert_eq!(files(cwd.path()), Vec::<PathBuf>::new());
    }

    #[test]
    fn nothing_is_recorded_or_written_without_the_variable() {
        for child in ["record", "beside"] {
            for value in [None, Some(Path::new(""))] {
                let cwd = tempfile::tempdir().unwrap();
                run_child(child, cwd.path(), value, false);
                assert_eq!(
                    files(cwd.path()),
                    Vec::<PathBuf>::new(),
                    "{child} {value:?}"
                );
            }
        }
    }

    #[test]
    fn record_beside_records_and_calls_the_host_callback() {
        let cwd = tempfile::tempdir().unwrap();
        let records = tempfile::tempdir().unwrap();
        // The child asserts that the host's callback ran, with and without the variable.
        run_child("beside", cwd.path(), Some(records.path()), true);
        let statements = recorded(records.path());
        assert!(
            statements.contains(&"SELECT COUNT(*) FROM items WHERE name = 'three'".to_owned()),
            "{statements:?}"
        );
        run_child("beside", cwd.path(), None, false);
    }

    #[test]
    fn a_folder_that_cannot_be_written_stops_the_recording() {
        let dir = tempfile::tempdir().unwrap();
        let recorder = Recorder {
            var: VAR.to_owned(),
            dir: dir.path().join("missing"),
            state: Mutex::default(),
        };
        recorder.record("SELECT 1");
        recorder.record("SELECT 2");
        let state = recorder.state.lock().unwrap();
        assert!(state.failed);
        assert_eq!(state.seen.len(), 1, "it stopped at the first failure");
        assert_eq!(files(dir.path()), Vec::<PathBuf>::new());
    }
}
