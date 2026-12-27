//! SQLite connections for tests whose SQL the query plan check records
//! (docs/development.md, "Query plan check").
//!
//! With [`SQL_RECORD_VAR`] set to a folder, each connection from here writes the distinct
//! statements it runs to that folder; without it they are plain connections. Open a test's
//! connection with [`memory_conn`] or [`file_conn`], or call [`record_sql`] on one opened
//! another way, once the test has built any schema of its own by hand.

use std::path::Path;
use std::sync::{Arc, Mutex};

use rusqlite::Connection;

/// The variable that names the folder the tests record their SQL to. CI's Test job and
/// `scripts/check-query-plans.sh` set it.
pub const SQL_RECORD_VAR: &str = "RUNKON_SQL_RECORD_DIR";

/// Record what `conn` runs from now on, when [`SQL_RECORD_VAR`] is set. Returns whether it
/// records.
///
/// A [`Connection::trace`] call after this one stops the recording on that connection.
pub fn record_sql(conn: &mut Connection) -> bool {
    runkon_sql_check::record(conn, SQL_RECORD_VAR)
}

/// A new in-memory database, recorded.
pub fn memory_conn() -> Connection {
    let mut conn = Connection::open_in_memory().expect("open an in-memory database");
    record_sql(&mut conn);
    conn
}

/// The database at `path`, with the pragmas the stores' `open` sets (WAL, foreign keys, a
/// 5-second busy timeout), recorded. It creates the file if it is missing.
pub fn file_conn(path: &Path) -> Connection {
    let mut conn = Connection::open(path).expect("open the database");
    conn.pragma_update(None, "journal_mode", "WAL")
        .expect("set journal_mode");
    conn.pragma_update(None, "foreign_keys", true)
        .expect("set foreign_keys");
    conn.pragma_update(None, "busy_timeout", 5000)
        .expect("set busy_timeout");
    record_sql(&mut conn);
    conn
}

/// `conn` behind the mutex the stores' `open_checked` takes.
pub fn shared(conn: Connection) -> Arc<Mutex<Connection>> {
    Arc::new(Mutex::new(conn))
}

/// A new in-memory database, recorded, to share between stores.
pub fn memory_shared() -> Arc<Mutex<Connection>> {
    shared(memory_conn())
}

/// The database at `path` as [`file_conn`] opens it, to share between stores.
pub fn file_shared(path: &Path) -> Arc<Mutex<Connection>> {
    shared(file_conn(path))
}

/// [`record_sql`] on a shared connection.
pub fn record_shared(conn: &Arc<Mutex<Connection>>) -> bool {
    let mut conn = conn.lock().expect("the connection's mutex is not poisoned");
    record_sql(&mut conn)
}

thread_local! {
    /// The SQL traced on this thread, so tests running in parallel don't mix.
    static TRACED: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn record_statement(sql: &str) {
    TRACED.with_borrow_mut(|traced| traced.push(sql.to_string()));
}

/// Run `f` with every statement on `conn` traced: its result and the SQL it ran, in order.
/// The recording of the query plan check goes on after it.
pub fn traced<T>(conn: &Arc<Mutex<Connection>>, f: impl FnOnce() -> T) -> (T, Vec<String>) {
    TRACED.with_borrow_mut(Vec::clear);
    conn.lock()
        .expect("the connection's mutex is not poisoned")
        .trace(Some(record_statement));
    let out = f();
    conn.lock()
        .expect("the connection's mutex is not poisoned")
        .trace(None);
    // SQLite's legacy trace turned the recorder's profile callback off; turn it back on.
    record_shared(conn);
    (out, TRACED.with_borrow_mut(std::mem::take))
}
