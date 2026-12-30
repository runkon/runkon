//! A SQLite pool store (`sqlite` feature). All of the crate's SQL lives in this module.
//!
//! Each method that writes runs in one `BEGIN IMMEDIATE` transaction, so the capacity read,
//! the count and the insert in `acquire` are atomic across connections and processes, not
//! only across the threads sharing this store's connection.
//!
//! [`SqlitePoolStore`] looks for tables and columns only until it has seen the current schema
//! version (at open, in its own `migrate` or at a later call), and from then on runs none of
//! those lookups.
//!
//! `status`, `sizes`, `status_and_sizes` and `grantable` only read, so each runs in one deferred
//! transaction: it sees one
//! committed state and never takes the write lock. In WAL mode they don't wait for a writer,
//! nor a writer for them. [`SqlitePoolStore::open`] sets WAL mode; a host that passes its own
//! connection to [`SqlitePoolStore::open_checked`] sets it itself, and without it a read can
//! still meet a lock while a writer commits.
//!
//! Capacity is stored in `runkon_pool_specs` (a default and an optional override, with an
//! optional time limit, and whether the pools are unlimited or external, per key or
//! pattern), so every process on one database enforces the
//! same number. An override past its limit is ignored by the caller's `now`; no call needs to
//! remove it. Times are stored as
//! fixed-width UTC text (`YYYY-MM-DDTHH:MM:SS.ffffffZ`), which sorts in time order; nothing
//! reads the database's clock. The tables are described in neutral terms in
//! `docs/storage/pool-tables.md`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, Duration, Utc};
use rusqlite::{
    params, Connection, OpenFlags, OptionalExtension, Params, Row, Transaction, TransactionBehavior,
};

use crate::error::PoolError;
use crate::schema::{newer_schema_error, SchemaStore, SchemaVersions, POOL_SCHEMA_VERSION};
use crate::spec::{self, Capacities, Entry, Override};
use crate::store::PoolStore;
use crate::types::{
    Fenced, Holder, Place, PoolCapacity, PoolKey, PoolSize, PoolSpec, PoolStatus, Waiter,
};

/// The places table as `CREATE TABLE <name>`, once for [`POOL_SCHEMA_DDL`] and once for the
/// version 6 rebuild.
macro_rules! places_table {
    ($create:literal, $name:literal) => {
        concat!(
            $create,
            " ",
            $name,
            " (
    pool        TEXT    NOT NULL,
    holder_kind TEXT    NOT NULL CHECK (holder_kind IN ('run', 'queue_item', 'process')),
    holder_id   TEXT    NOT NULL,
    holder_part TEXT    NOT NULL,
    token       TEXT    NOT NULL,
    generation  INTEGER NOT NULL,
    lease_until TEXT    NOT NULL,
    granted_at  TEXT    NOT NULL,
    PRIMARY KEY (pool, holder_kind, holder_id)
);"
        )
    };
}

/// The waiters table as `CREATE TABLE <name>`, shared like [`places_table`].
macro_rules! waiters_table {
    ($create:literal, $name:literal) => {
        concat!(
            $create,
            " ",
            $name,
            " (
    pool          TEXT    NOT NULL,
    holder_kind   TEXT    NOT NULL CHECK (holder_kind IN ('run', 'queue_item', 'process')),
    holder_id     TEXT    NOT NULL,
    holder_part   TEXT    NOT NULL,
    priority      INTEGER NOT NULL,
    waiting_since TEXT    NOT NULL,
    lease_until   TEXT,
    PRIMARY KEY (pool, holder_kind, holder_id)
);"
        )
    };
}

/// The index on the places' leases, shared like [`places_table`].
macro_rules! places_index {
    ($create:literal) => {
        concat!(
            $create,
            " idx_runkon_pool_places_lease_until
    ON runkon_pool_places (lease_until);"
        )
    };
}

/// The index on the waiters' grant order, shared like [`places_table`].
macro_rules! waiters_index {
    ($create:literal) => {
        concat!(
            $create,
            " idx_runkon_pool_waiters_grant_order
    ON runkon_pool_waiters (pool, priority, waiting_since);"
        )
    };
}

/// The pool tables and their indexes, as [`SchemaStore::migrate`] creates them.
///
/// Capacity is stored in `runkon_pool_specs`, but the capacity rule (at most `capacity`
/// places per pool) is enforced inside `acquire`, which reads it in the same transaction
/// as the count, not by a constraint here.
pub const POOL_SCHEMA_DDL: &str = concat!(
    "\n",
    places_table!("CREATE TABLE IF NOT EXISTS", "runkon_pool_places"),
    "\n",
    places_index!("CREATE INDEX IF NOT EXISTS"),
    "\n\n",
    waiters_table!("CREATE TABLE IF NOT EXISTS", "runkon_pool_waiters"),
    "\n",
    waiters_index!("CREATE INDEX IF NOT EXISTS"),
    "\n\n",
    "CREATE TABLE IF NOT EXISTS runkon_pool_schema_versions (
    version     INTEGER PRIMARY KEY,
    description TEXT    NOT NULL,
    applied_at  TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS runkon_pool_specs (
    key               TEXT    NOT NULL PRIMARY KEY,
    default_capacity  INTEGER CHECK (default_capacity BETWEEN 0 AND 4294967295),
    override_capacity INTEGER CHECK (override_capacity BETWEEN 0 AND 4294967295),
    override_until    TEXT,
    unlimited         INTEGER NOT NULL DEFAULT 0 CHECK (unlimited IN (0, 1)),
    external          INTEGER NOT NULL DEFAULT 0 CHECK (external IN (0, 1)),
    CHECK (default_capacity IS NOT NULL OR override_capacity IS NOT NULL)
);
"
);

/// The pool schema versions [`SchemaStore::migrate`] records, each with its description.
/// [`POOL_SCHEMA_DDL`] creates every table with `IF NOT EXISTS`, so migrating a version 1
/// database adds only `runkon_pool_specs`, with every column. A version 2 database has that
/// table without `override_until`, which [`add_override_until`] adds, and a version 2 to 4
/// one has it without `unlimited` and `external`, which [`add_unlimited_columns`] adds. A
/// version 1 to 5 database has holder tables whose `holder_kind` allows no `process` and
/// whose waiters have no `lease_until`, which [`rebuild_holder_tables`] rebuilds.
const MIGRATIONS: [(i64, &str); 6] = [
    (1, "pool tables"),
    (2, "pool capacities"),
    (3, "capacity time limits"),
    (4, "the wake counter"),
    (5, "unlimited and external pools"),
    (6, "process holders and waiter leases"),
];

/// Rebuild `runkon_pool_places` and `runkon_pool_waiters` as version 6 has them, when the
/// waiters have no `lease_until` (a version 1 to 5 database): `holder_kind` allows
/// `process` in both, and the waiters gain a nullable `lease_until`. SQLite can't change a
/// CHECK constraint in place, so each table is created anew, every row copied over, the old
/// table dropped and the new one renamed, and its index made again. Every waiter keeps no
/// lease. Run it inside `migrate`'s transaction, after [`POOL_SCHEMA_DDL`]; on a version 6
/// database it does nothing.
fn rebuild_holder_tables(conn: &Connection, op: &str) -> Result<(), PoolError> {
    if has_waiter_lease(conn, op)? {
        return Ok(());
    }
    conn.execute_batch(concat!(
        places_table!("CREATE TABLE", "runkon_pool_places_new"),
        "
        INSERT INTO runkon_pool_places_new
            (pool, holder_kind, holder_id, holder_part, token, generation, lease_until,
             granted_at)
            SELECT pool, holder_kind, holder_id, holder_part, token, generation, lease_until,
                   granted_at
            FROM runkon_pool_places;
        DROP TABLE runkon_pool_places;
        ALTER TABLE runkon_pool_places_new RENAME TO runkon_pool_places;
        ",
        places_index!("CREATE INDEX"),
        "
        ",
        waiters_table!("CREATE TABLE", "runkon_pool_waiters_new"),
        "
        INSERT INTO runkon_pool_waiters_new
            (pool, holder_kind, holder_id, holder_part, priority, waiting_since, lease_until)
            SELECT pool, holder_kind, holder_id, holder_part, priority, waiting_since, NULL
            FROM runkon_pool_waiters;
        DROP TABLE runkon_pool_waiters;
        ALTER TABLE runkon_pool_waiters_new RENAME TO runkon_pool_waiters;
        ",
        waiters_index!("CREATE INDEX"),
    ))
    .map_err(db_err(op, "rebuild the place and waiter tables"))
}

/// Whether `runkon_pool_waiters` has the `lease_until` column (the database was migrated to
/// version 6 or later, so `holder_kind` allows `process` too). `false` when the table is
/// missing.
fn has_waiter_lease(conn: &Connection, op: &str) -> Result<bool, PoolError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('runkon_pool_waiters')          WHERE name = 'lease_until')",
        [],
        |r| r.get(0),
    )
    .map_err(db_err(op, "look for the waiter lease column"))
}

/// Refuse a [`Holder::Process`] on a database not yet migrated to version 6, whose tables
/// can't store one, with a clear error instead of a failed CHECK. Other holders pass.
/// Returns whether the waiters have the `lease_until` column, probed once for the caller to
/// pass on to [`add_waiter`].
fn refuse_process_before_migration(
    conn: &Connection,
    op: &str,
    schema: Schema,
    holder: &Holder,
) -> Result<bool, PoolError> {
    let has_lease = schema.waiter_lease(conn, op)?;
    if holder.is_process() && !has_lease {
        return Err(PoolError::backend(format!(
            "SQLite pool store: {op}: the pool schema is older than version 6, which \
             process holders need: run SchemaStore::migrate first"
        )));
    }
    Ok(has_lease)
}

/// The wake counter's table, `runkon_wake`: one row (`id` 1) whose `count` only goes up.
/// The pool, queue and workflow migrations all create it, so each database has one
/// counter, whichever of them it holds. See [`crate::wake`].
pub const WAKE_TABLE_DDL: &str = "
CREATE TABLE IF NOT EXISTS runkon_wake (
    id    INTEGER PRIMARY KEY CHECK (id = 1),
    count INTEGER NOT NULL
);
INSERT OR IGNORE INTO runkon_wake (id, count) VALUES (1, 0);
";

/// Create the wake counter's table and its row when they are missing ([`WAKE_TABLE_DDL`]).
/// Idempotent; run it inside the caller's migration transaction.
pub fn create_wake_table(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(WAKE_TABLE_DDL)
}

/// Whether the database has the wake counter's table.
fn has_wake_table(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master \
         WHERE type = 'table' AND name = 'runkon_wake')",
        [],
        |r| r.get(0),
    )
}

/// Raise the wake counter by one, so a runner waiting on [`SqliteWakeSignal`] wakes.
///
/// Call it inside the open transaction of the event that can let something start (a place
/// given back, an item added, a run ended), and only when the event changed a row: a
/// reader that sees the new count then sees the change too, and a write that changed
/// nothing wakes no one. On a database with no `runkon_wake` table (not yet migrated) it
/// does nothing, so it never fails a store's write there.
pub fn raise_wake(conn: &Connection) -> rusqlite::Result<()> {
    if has_wake_table(conn)? {
        conn.execute("UPDATE runkon_wake SET count = count + 1 WHERE id = 1", [])?;
    }
    Ok(())
}

/// [`raise_wake`] for this store's writes, with its error. On a current schema the
/// counter's table is known to exist, so it is raised without looking for it.
fn raise_wake_in(conn: &Connection, op: &str, schema: Schema) -> Result<(), PoolError> {
    let raised = if schema.current {
        conn.execute("UPDATE runkon_wake SET count = count + 1 WHERE id = 1", [])
            .map(|_| ())
    } else {
        raise_wake(conn)
    };
    raised.map_err(db_err(op, "raise the wake counter"))
}

/// The wake counter of a SQLite database, read in a deferred transaction, so a read never
/// takes the write lock. A database with no counter (not yet migrated) reads as 0.
///
/// It looks for the counter's table until it finds it, and not after: the table is never
/// dropped.
///
/// Open it with [`open`](Self::open), on a connection of its own: the reads, a few each
/// second, then never wait for the mutex an engine's writes hold.
pub struct SqliteWakeSignal {
    conn: Arc<Mutex<Connection>>,
    /// Set once a read has found `runkon_wake`.
    has_table: SchemaFlag,
}

/// A fact about a database's schema that a store has seen and that migrations never undo
/// (a table exists, the version is current), so it looks it up until it finds it and not
/// after. Only a store that reads the version for a caller, which sets it to what it reads,
/// ever clears it.
#[derive(Debug, Default)]
pub struct SchemaFlag(AtomicBool);

impl SchemaFlag {
    /// A flag that starts as `seen`.
    pub fn new(seen: bool) -> Self {
        Self(AtomicBool::new(seen))
    }

    /// Whether the store has seen the fact.
    pub fn is_set(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }

    /// Set the flag to `seen`.
    pub fn set(&self, seen: bool) {
        self.0.store(seen, Ordering::Relaxed);
    }

    /// Note what a lookup just found: set the flag when `found`, and leave it as it is
    /// otherwise. Returns `found`.
    pub fn note(&self, found: bool) -> bool {
        if found {
            self.set(true);
        }
        found
    }
}

impl std::fmt::Debug for SqliteWakeSignal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteWakeSignal").finish_non_exhaustive()
    }
}

impl SqliteWakeSignal {
    /// Open the database at `path` on a connection of its own, with WAL journal mode and a
    /// 5-second busy timeout. It creates neither the database nor a table: a missing file
    /// is an error, so a wrong path doesn't pass as a signal that never goes up.
    pub fn open(path: &std::path::Path) -> Result<Self, PoolError> {
        let op = format!("open the wake signal of {}", path.display());
        let flags = OpenFlags::default().difference(OpenFlags::SQLITE_OPEN_CREATE);
        let conn =
            Connection::open_with_flags(path, flags).map_err(db_err(&op, "open the database"))?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(db_err(&op, "set journal_mode"))?;
        conn.pragma_update(None, "busy_timeout", 5000)
            .map_err(db_err(&op, "set busy_timeout"))?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            has_table: SchemaFlag::default(),
        })
    }

    /// Read the counter through a shared connection, for an in-memory database or one a
    /// host shares between its stores. The reads then wait for that connection's mutex.
    /// It reads the counter once, so a connection that can't read fails here.
    pub fn open_checked(conn: Arc<Mutex<Connection>>) -> Result<Self, PoolError> {
        let signal = Self {
            conn,
            has_table: SchemaFlag::default(),
        };
        signal.read("open_checked the wake signal")?;
        Ok(signal)
    }

    /// Whether the database has the counter's table, looked up only until it is found.
    fn has_table(&self, conn: &Connection, op: &str) -> Result<bool, PoolError> {
        if self.has_table.is_set() {
            return Ok(true);
        }
        let found = has_wake_table(conn).map_err(db_err(op, "look for the table"))?;
        Ok(self.has_table.note(found))
    }

    fn read(&self, op: &str) -> Result<u64, PoolError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| PoolError::backend("SqliteWakeSignal: mutex poisoned"))?;
        let tx = deferred(&conn, op)?;
        let count: Option<i64> = if self.has_table(&tx, op)? {
            tx.query_row("SELECT count FROM runkon_wake WHERE id = 1", [], |r| {
                r.get(0)
            })
            .optional()
            .map_err(db_err(op, "read the count"))?
        } else {
            None
        };
        tx.commit().map_err(db_err(op, "commit"))?;
        u64::try_from(count.unwrap_or(0)).map_err(|_| {
            PoolError::backend(format!("SQLite pool store: {op}: a negative wake count"))
        })
    }
}

impl crate::wake::WakeSignal for SqliteWakeSignal {
    fn wake_count(&self) -> Result<u64, PoolError> {
        self.read("wake_count")
    }
}

const PLACE_COLUMNS: &str =
    "pool, holder_kind, holder_id, holder_part, token, generation, lease_until, granted_at";
const WAITER_COLUMNS: &str = "holder_kind, holder_id, holder_part, priority, waiting_since";

/// Wrap a SQLite error, saying which operation (`op`, with its pool or path) and which
/// step of it failed.
fn db_err<'a>(op: &'a str, step: &'a str) -> impl FnOnce(rusqlite::Error) -> PoolError + 'a {
    move |e| PoolError::backend_source(format!("SQLite pool store: {op}: {step}"), e)
}

/// A time as stored: fixed-width UTC text with microseconds, which sorts in time order.
fn sqlite_time(t: DateTime<Utc>) -> String {
    t.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
}

/// Parse a stored time; `row` says where it was read from.
fn parse_time(s: &str, row: &str) -> Result<DateTime<Utc>, PoolError> {
    DateTime::parse_from_rfc3339(s)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|e| PoolError::backend_source(format!("{row}: unreadable stored time {s:?}"), e))
}

/// The holder a row names; `row` says which row, for the error.
fn holder_from(kind: &str, id: String, part: String, row: &str) -> Result<Holder, PoolError> {
    Holder::from_parts(kind, id, part)
        .ok_or_else(|| PoolError::backend(format!("{row}: unknown holder_kind {kind:?}")))
}

fn generation_to_sql(generation: u64, op: &str) -> Result<i64, PoolError> {
    i64::try_from(generation)
        .map_err(|_| PoolError::backend(format!("{op}: generation {generation} is out of range")))
}

type PlaceRow = (String, String, String, String, String, i64, String, String);
type WaiterRow = (String, String, String, i64, String, Option<String>);

fn place_from(row: PlaceRow) -> Result<Place, PoolError> {
    let (pool, kind, id, part, token, generation, lease_until, granted_at) = row;
    let at = format!("place row of {kind} {id:?} in pool {pool}");
    Ok(Place {
        holder: holder_from(&kind, id, part, &at)?,
        pool: PoolKey::new(pool),
        token,
        generation: u64::try_from(generation)
            .map_err(|_| PoolError::backend(format!("{at}: negative generation {generation}")))?,
        lease_until: parse_time(&lease_until, &at)?,
        granted_at: parse_time(&granted_at, &at)?,
        // Not stored: the store sets it from the capacities in force.
        external: false,
    })
}

fn waiter_from(pool: &PoolKey, row: WaiterRow) -> Result<Waiter, PoolError> {
    let (kind, id, part, priority, waiting_since, lease_until) = row;
    let at = format!("waiter row of {kind} {id:?} in pool {pool}");
    Ok(Waiter {
        holder: holder_from(&kind, id, part, &at)?,
        priority,
        waiting_since: parse_time(&waiting_since, &at)?,
        lease_until: lease_until.map(|t| parse_time(&t, &at)).transpose()?,
    })
}

fn read_place_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<PlaceRow> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
        r.get(6)?,
        r.get(7)?,
    ))
}

/// A waiter row selected as `{WAITER_COLUMNS}, lease_until`, by position.
fn read_waiter_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<WaiterRow> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
    ))
}

/// Every row `sql` returns, read with `map`.
fn query_all<T>(
    conn: &Connection,
    op: &str,
    step: &str,
    sql: &str,
    params: impl Params,
    map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>, PoolError> {
    let mut stmt = conn.prepare(sql).map_err(db_err(op, step))?;
    let rows = stmt
        .query_map(params, map)
        .map_err(db_err(op, step))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_err(op, step))?;
    Ok(rows)
}

/// The holder's place in `pool`, if it holds one.
fn place_of(
    conn: &Connection,
    op: &str,
    pool: &PoolKey,
    holder: &Holder,
) -> Result<Option<Place>, PoolError> {
    let row = conn
        .query_row(
            &format!(
                "SELECT {PLACE_COLUMNS} FROM runkon_pool_places \
                 WHERE pool = ?1 AND holder_kind = ?2 AND holder_id = ?3"
            ),
            params![pool.as_str(), holder.kind(), holder.id()],
            read_place_row,
        )
        .optional()
        .map_err(db_err(op, "read the holder's place"))?;
    row.map(place_from).transpose()
}

/// Pools with places or waiters, each with its places and its waiters.
type ByPool = BTreeMap<PoolKey, (Vec<Place>, Vec<Waiter>)>;

/// Every pool with places or waiters: its places ordered by holder, and its waiters in
/// grant order. Two queries, however many pools there are. `has_lease` says whether the
/// waiters have `lease_until`.
fn places_and_waiters(conn: &Connection, op: &str, has_lease: bool) -> Result<ByPool, PoolError> {
    let places = query_all(
        conn,
        op,
        "read places",
        &format!(
            "SELECT {PLACE_COLUMNS} FROM runkon_pool_places \
             ORDER BY pool, holder_kind, holder_id"
        ),
        [],
        read_place_row,
    )?;
    let mut by_pool = ByPool::new();
    for row in places {
        let place = place_from(row)?;
        let (places, _) = by_pool.entry(place.pool.clone()).or_default();
        places.push(place);
    }
    for (pool, waiters) in waiters_by_pool(conn, op, has_lease, "", [])? {
        by_pool.entry(pool).or_default().1 = waiters;
    }
    Ok(by_pool)
}

fn place_count(conn: &Connection, op: &str, pool: &PoolKey) -> Result<u32, PoolError> {
    let n: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM runkon_pool_places WHERE pool = ?1",
            params![pool.as_str()],
            |r| r.get(0),
        )
        .map_err(db_err(op, "count places"))?;
    Ok(u32::try_from(n).unwrap_or(u32::MAX))
}

/// One more than the highest generation among `pool`'s places.
fn next_generation(conn: &Connection, op: &str, pool: &PoolKey) -> Result<u64, PoolError> {
    let max: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(generation), 0) FROM runkon_pool_places WHERE pool = ?1",
            params![pool.as_str()],
            |r| r.get(0),
        )
        .map_err(db_err(op, "read the highest generation"))?;
    let max = u64::try_from(max)
        .map_err(|_| PoolError::backend(format!("{op}: negative generation {max}")))?;
    Ok(max + 1)
}

/// Remove `holder`'s waiter row in `pool`, if it has one.
fn remove_waiter(
    tx: &Transaction<'_>,
    op: &str,
    pool: &PoolKey,
    holder: &Holder,
) -> Result<(), PoolError> {
    tx.execute(
        "DELETE FROM runkon_pool_waiters \
         WHERE pool = ?1 AND holder_kind = ?2 AND holder_id = ?3",
        params![pool.as_str(), holder.kind(), holder.id()],
    )
    .map_err(db_err(op, "remove the waiter"))?;
    Ok(())
}

/// Put `holder` in `pool`'s line at `now` (truncated) with the waiter lease `lease_until`,
/// unless it is there already: its row then keeps its priority and `waiting_since`, and only
/// a process's lease moves to `lease_until`. Returns whether a row was added.
///
/// On a database not yet migrated to version 6 (`has_lease` false: no `lease_until` column)
/// the row has no lease; the callers refuse a process holder there first.
#[allow(clippy::too_many_arguments)]
fn add_waiter(
    tx: &Transaction<'_>,
    op: &str,
    pool: &PoolKey,
    holder: &Holder,
    priority: i64,
    has_lease: bool,
    lease_until: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Result<bool, PoolError> {
    let lease = lease_until.map(sqlite_time);
    let (lease_column, lease_param) = if has_lease {
        (", lease_until", ", ?7")
    } else {
        ("", "")
    };
    let sql = format!(
        "INSERT OR IGNORE INTO runkon_pool_waiters \
         (pool, holder_kind, holder_id, holder_part, priority, waiting_since{lease_column}) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6{lease_param})"
    );
    let waiting_since = sqlite_time(now);
    let (pool_name, kind, id, part) = (pool.as_str(), holder.kind(), holder.id(), holder.part());
    let mut values: Vec<&dyn rusqlite::ToSql> =
        vec![&pool_name, &kind, &id, &part, &priority, &waiting_since];
    if has_lease {
        values.push(&lease);
    }
    let added = tx
        .execute(&sql, values.as_slice())
        .map_err(db_err(op, "join the waiters"))?;
    if added == 0 && lease.is_some() {
        set_waiter_lease(tx, op, pool, holder, lease)?;
    }
    Ok(added > 0)
}

/// Set the `lease_until` of `holder`'s waiter row in `pool`, returning whether it has one.
/// Only for a database migrated to version 6.
fn set_waiter_lease(
    tx: &Transaction<'_>,
    op: &str,
    pool: &PoolKey,
    holder: &Holder,
    lease: Option<String>,
) -> Result<bool, PoolError> {
    let changed = tx
        .execute(
            "UPDATE runkon_pool_waiters SET lease_until = ?4 \
             WHERE pool = ?1 AND holder_kind = ?2 AND holder_id = ?3",
            params![pool.as_str(), holder.kind(), holder.id(), lease],
        )
        .map_err(db_err(op, "renew the waiter lease"))?;
    Ok(changed > 0)
}

/// Give `holder`, which has no place in `pool`, a new one, granted at `now` (truncated), and
/// remove its waiter row. The caller has decided that it may have one, in the same
/// transaction.
fn grant_place(
    tx: &Transaction<'_>,
    op: &str,
    pool: &PoolKey,
    holder: &Holder,
    lease_until: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<Place, PoolError> {
    remove_waiter(tx, op, pool, holder)?;
    let place = Place {
        pool: pool.clone(),
        holder: holder.clone(),
        token: ulid::Ulid::new().to_string(),
        generation: next_generation(tx, op, pool)?,
        lease_until,
        granted_at: now,
        external: false,
    };
    tx.execute(
        "INSERT INTO runkon_pool_places \
         (pool, holder_kind, holder_id, holder_part, token, generation, lease_until, granted_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            pool.as_str(),
            holder.kind(),
            holder.id(),
            holder.part(),
            place.token,
            generation_to_sql(place.generation, op)?,
            sqlite_time(lease_until),
            sqlite_time(now),
        ],
    )
    .map_err(db_err(op, "insert the place"))?;
    Ok(place)
}

/// Grant `holder`, which has no place in `pool`, one if there is room and its turn has come,
/// and otherwise put it in line, keeping a waiter row it has. A process's waiter row gets
/// `lease_until` as its lease. `capacity` (the pool's size) was read in the same
/// transaction, and `now` is truncated.
#[allow(clippy::too_many_arguments)]
fn grant_or_join(
    tx: &Transaction<'_>,
    op: &str,
    pool: &PoolKey,
    holder: &Holder,
    priority: i64,
    capacity: &PoolCapacity,
    has_lease: bool,
    lease_until: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<Option<Place>, PoolError> {
    let waiters = waiters_in(tx, op, has_lease, pool)?;
    let free = spec::free(capacity, place_count(tx, op, pool)?);
    let waiter_lease = spec::waiter_lease(holder, lease_until);
    if spec::must_wait(holder, priority, now, waiter_lease, &waiters, free).is_none() {
        return grant_place(tx, op, pool, holder, lease_until, now).map(Some);
    }
    add_waiter(tx, op, pool, holder, priority, has_lease, waiter_lease, now)?;
    Ok(None)
}

/// The waiters that `filter` (a `WHERE` clause, or nothing for all of them) selects, by
/// pool, each pool's in grant order. One query. `has_lease` says whether the waiters have
/// `lease_until`: on a database not yet migrated to version 6 no waiter has a lease.
fn waiters_by_pool(
    conn: &Connection,
    op: &str,
    has_lease: bool,
    filter: &str,
    params: impl Params,
) -> Result<BTreeMap<PoolKey, Vec<Waiter>>, PoolError> {
    let lease = if has_lease { "lease_until" } else { "NULL" };
    let rows = query_all(
        conn,
        op,
        "read waiters",
        // `pool` comes last, after the columns `read_waiter_row` reads by position.
        &format!(
            "SELECT {WAITER_COLUMNS}, {lease}, pool FROM runkon_pool_waiters {filter} \
             ORDER BY pool, priority, waiting_since, holder_id, holder_kind"
        ),
        params,
        |r| Ok((r.get::<_, String>(6)?, read_waiter_row(r)?)),
    )?;
    let mut by_pool = BTreeMap::<PoolKey, Vec<Waiter>>::new();
    for (pool, row) in rows {
        let pool = PoolKey::new(pool);
        let waiter = waiter_from(&pool, row)?;
        by_pool.entry(pool).or_default().push(waiter);
    }
    // The SQL order and the shared comparator agree; sort with the comparator anyway so
    // the two backends can't drift apart.
    for waiters in by_pool.values_mut() {
        waiters.sort_by(spec::grant_order);
    }
    Ok(by_pool)
}

/// `pool`'s waiters, in grant order; `has_lease` as for [`waiters_by_pool`].
fn waiters_in(
    conn: &Connection,
    op: &str,
    has_lease: bool,
    pool: &PoolKey,
) -> Result<Vec<Waiter>, PoolError> {
    let filter = "WHERE pool = ?1";
    let mut by_pool = waiters_by_pool(conn, op, has_lease, filter, params![pool.as_str()])?;
    Ok(by_pool.remove(pool).unwrap_or_default())
}

/// The highest version recorded in `runkon_pool_schema_versions`, or `None` when the
/// table is missing or empty (the database was never migrated).
fn stored_schema_version(conn: &Connection, op: &str) -> Result<Option<i64>, PoolError> {
    let has_table: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master \
             WHERE type = 'table' AND name = 'runkon_pool_schema_versions')",
            [],
            |r| r.get(0),
        )
        .map_err(db_err(op, "look for the schema version table"))?;
    if !has_table {
        return Ok(None);
    }
    conn.query_row(
        "SELECT MAX(version) FROM runkon_pool_schema_versions",
        [],
        |r| r.get(0),
    )
    .map_err(db_err(op, "read the schema version"))
}

fn schema_versions(conn: &Connection, op: &str) -> Result<SchemaVersions, PoolError> {
    Ok(SchemaVersions {
        expected: POOL_SCHEMA_VERSION,
        stored: stored_schema_version(conn, op)?,
    })
}

/// Refuse a database whose pool schema is newer than this build's, returning the versions
/// it read.
fn refuse_newer_schema(conn: &Connection, op: &str) -> Result<SchemaVersions, PoolError> {
    let versions = schema_versions(conn, op)?;
    if versions.is_newer() {
        return Err(newer_schema_error(versions));
    }
    Ok(versions)
}

/// Whether the database has the capacity table (it was migrated to version 2 or later).
fn has_specs_table(conn: &Connection, op: &str) -> Result<bool, PoolError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master \
         WHERE type = 'table' AND name = 'runkon_pool_specs')",
        [],
        |r| r.get(0),
    )
    .map_err(db_err(op, "look for the capacity table"))
}

/// Whether `runkon_pool_specs` has the column `name`.
fn has_spec_column(conn: &Connection, op: &str, name: &str) -> Result<bool, PoolError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('runkon_pool_specs') WHERE name = ?1)",
        params![name],
        |r| r.get(0),
    )
    .map_err(db_err(op, "look for a capacity column"))
}

/// Whether `runkon_pool_specs` has the `override_until` column (the database was migrated to
/// version 3 or later).
fn has_override_until(conn: &Connection, op: &str) -> Result<bool, PoolError> {
    has_spec_column(conn, op, "override_until")
}

/// Whether `runkon_pool_specs` has the `unlimited` and `external` columns (the database was
/// migrated to version 5 or later). [`add_unlimited_columns`] adds both together.
fn has_unlimited_columns(conn: &Connection, op: &str) -> Result<bool, PoolError> {
    has_spec_column(conn, op, "unlimited")
}

/// Add `unlimited` and `external` to a `runkon_pool_specs` that version 2 to 4 created. Every
/// row it holds stays limited.
fn add_unlimited_columns(conn: &Connection, op: &str) -> Result<(), PoolError> {
    if has_unlimited_columns(conn, op)? {
        return Ok(());
    }
    conn.execute_batch(
        "ALTER TABLE runkon_pool_specs ADD COLUMN \
         unlimited INTEGER NOT NULL DEFAULT 0 CHECK (unlimited IN (0, 1)); \
         ALTER TABLE runkon_pool_specs ADD COLUMN \
         external INTEGER NOT NULL DEFAULT 0 CHECK (external IN (0, 1));",
    )
    .map_err(db_err(op, "add the unlimited and external columns"))
}

/// Add `override_until` to a `runkon_pool_specs` that version 2 created. The overrides it
/// holds get no time limit.
fn add_override_until(conn: &Connection, op: &str) -> Result<(), PoolError> {
    if has_override_until(conn, op)? {
        return Ok(());
    }
    conn.execute_batch("ALTER TABLE runkon_pool_specs ADD COLUMN override_until TEXT")
        .map_err(db_err(op, "add the time limit column"))
}

/// Record `specs` as the stored defaults: an upsert of each default (and, from version 5,
/// whether it is unlimited or external) that never deletes a default `specs` doesn't list,
/// and never touches an override except to clear the one of a key it records as unlimited.
/// On a database not yet migrated to version 5 it records the defaults only, so every pool
/// stays limited there until `migrate` runs.
fn record_defaults(
    conn: &Connection,
    op: &str,
    schema: Schema,
    specs: &[PoolSpec],
) -> Result<(), PoolError> {
    // Two statement forms, kept apart on purpose. The older one is for a database not yet
    // migrated to version 5: it has no `unlimited`, `external` or `override_until` columns,
    // so it can only record the defaults. The version 5 form also records those flags and
    // clears the override of a key recorded as unlimited.
    let with_unlimited = schema.unlimited(conn, op)?;
    let sql = if with_unlimited {
        "INSERT INTO runkon_pool_specs \
         (key, default_capacity, override_capacity, override_until, unlimited, external) \
         VALUES (?1, ?2, NULL, NULL, ?3, ?4) \
         ON CONFLICT(key) DO UPDATE SET default_capacity = excluded.default_capacity, \
         unlimited = excluded.unlimited, external = excluded.external, \
         override_capacity = CASE WHEN excluded.unlimited = 1 THEN NULL \
         ELSE override_capacity END, \
         override_until = CASE WHEN excluded.unlimited = 1 THEN NULL \
         ELSE override_until END"
    } else {
        "INSERT INTO runkon_pool_specs (key, default_capacity, override_capacity) \
         VALUES (?1, ?2, NULL) \
         ON CONFLICT(key) DO UPDATE SET default_capacity = excluded.default_capacity"
    };
    for spec in specs {
        let key = spec.key.as_str();
        let (capacity, unlimited, external) = spec::spec_columns(&spec.size);
        let result = if with_unlimited {
            conn.execute(sql, params![key, capacity, unlimited, external])
        } else {
            conn.execute(sql, params![key, capacity])
        };
        result.map_err(db_err(op, "record the default capacities"))?;
    }
    Ok(())
}

/// Record `specs` as defaults when the database has the capacity table, in one
/// transaction. On a database not yet migrated it changes nothing, so opening never
/// creates a table. With no specs there is nothing to record, so it doesn't take the
/// write lock.
fn record_open_defaults(
    conn: &Connection,
    op: &str,
    schema: Schema,
    specs: &[PoolSpec],
) -> Result<(), PoolError> {
    if specs.is_empty() {
        return Ok(());
    }
    // The table is never dropped, so once it exists it stays.
    if !schema.specs_table(conn, op)? {
        return Ok(());
    }
    let tx = immediate(conn, op)?;
    record_defaults(&tx, op, schema, specs)?;
    tx.commit().map_err(db_err(op, "commit"))
}

/// A stored capacity as a `u32`; `key` names the row, for the error.
fn capacity_from(value: Option<i64>, key: &str) -> Result<Option<u32>, PoolError> {
    value
        .map(|n| {
            u32::try_from(n).map_err(|_| {
                PoolError::backend(format!(
                    "capacity row of {key}: capacity {n} is out of range"
                ))
            })
        })
        .transpose()
}

/// A stored override and its time limit; `key` names the row, for the error. A time limit
/// with no override (which a version 2 build's reset leaves behind) means nothing.
fn override_from(
    capacity: Option<i64>,
    until: Option<String>,
    key: &str,
) -> Result<Option<Override>, PoolError> {
    let Some(places) = capacity_from(capacity, key)? else {
        return Ok(None);
    };
    let until = until
        .map(|t| parse_time(&t, &format!("capacity row of {key}")))
        .transpose()?;
    Ok(Some(Override { places, until }))
}

/// Every stored capacity row. On a version 2 database not yet migrated, which can't store a
/// time limit, no override has one, and on one not yet migrated to version 5 every row is
/// limited.
fn stored_capacities(conn: &Connection, op: &str, schema: Schema) -> Result<Capacities, PoolError> {
    read_capacities(conn, op, schema, false)
}

/// Every stored capacity row, as [`stored_capacities`] reads them. With `lenient`, a time
/// limit that can't be read counts as none instead of failing, so `set_capacity` can still
/// check whether a pool is unlimited, and then write a good one over it.
fn read_capacities(
    conn: &Connection,
    op: &str,
    schema: Schema,
    lenient: bool,
) -> Result<Capacities, PoolError> {
    let until = if schema.override_until(conn, op)? {
        "override_until"
    } else {
        "NULL"
    };
    let kinds = if schema.unlimited(conn, op)? {
        "unlimited, external"
    } else {
        "0, 0"
    };
    let rows = query_all(
        conn,
        op,
        "read the capacities",
        &format!(
            "SELECT key, default_capacity, override_capacity, {until}, {kinds} \
             FROM runkon_pool_specs"
        ),
        [],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, Option<String>>(3)?,
                (r.get::<_, bool>(4)?, r.get::<_, bool>(5)?),
            ))
        },
    )?;
    let mut entries = Vec::with_capacity(rows.len());
    for (key, default, override_, until, (unlimited, external)) in rows {
        let default = capacity_from(default, &key)?;
        let override_ = match override_from(override_, until, &key) {
            Err(_) if lenient => override_from(override_, None, &key)?,
            read => read?,
        };
        // A row with neither a default nor an override sizes nothing, and is skipped.
        if let Some(entry) = Entry::from_row(default, override_, unlimited, external) {
            entries.push((key, entry));
        }
    }
    Ok(Capacities::from_rows(entries))
}

/// What `status` returns, from the capacities in force and the pools `by_pool` read in
/// the same transaction.
fn statuses_from(
    capacities: &Capacities,
    now: DateTime<Utc>,
    mut by_pool: ByPool,
) -> Result<Vec<PoolStatus>, PoolError> {
    let stored: Vec<PoolKey> = by_pool.keys().cloned().collect();
    capacities.statuses(now, stored, |key| {
        Ok(by_pool.remove(key).unwrap_or_default())
    })
}

/// Start a `BEGIN IMMEDIATE` transaction, which takes SQLite's write lock up front so a
/// read-then-write in one method can't interleave with another connection's.
fn immediate<'c>(conn: &'c Connection, op: &str) -> Result<Transaction<'c>, PoolError> {
    Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
        .map_err(db_err(op, "begin transaction"))
}

/// Start a deferred transaction, for a method that only reads. Its first read fixes the
/// snapshot, so every read in it sees the same committed state, and it never takes the
/// write lock. Don't write in one: what it read may be out of date by then.
fn deferred<'c>(conn: &'c Connection, op: &str) -> Result<Transaction<'c>, PoolError> {
    Transaction::new_unchecked(conn, TransactionBehavior::Deferred)
        .map_err(db_err(op, "begin transaction"))
}

/// What one call knows of the schema before it reads or writes. On a database at
/// [`POOL_SCHEMA_VERSION`] (`current`) every table and column is there, so no fact needs
/// SQL. On an older one each fact is looked up as the call needs it, as before.
#[derive(Debug, Clone, Copy)]
struct Schema {
    current: bool,
}

impl Schema {
    /// A database at [`POOL_SCHEMA_VERSION`]: every table and column exists.
    const CURRENT: Self = Self { current: true };
    /// A database at an older version, or one never migrated: each fact is looked up.
    const PROBE: Self = Self { current: false };

    /// Whether the database has `runkon_pool_specs` ([`has_specs_table`]).
    fn specs_table(self, conn: &Connection, op: &str) -> Result<bool, PoolError> {
        Ok(self.current || has_specs_table(conn, op)?)
    }

    /// Whether the specs have `override_until` ([`has_override_until`]).
    fn override_until(self, conn: &Connection, op: &str) -> Result<bool, PoolError> {
        Ok(self.current || has_override_until(conn, op)?)
    }

    /// Whether the specs have `unlimited` and `external` ([`has_unlimited_columns`]).
    fn unlimited(self, conn: &Connection, op: &str) -> Result<bool, PoolError> {
        Ok(self.current || has_unlimited_columns(conn, op)?)
    }

    /// Whether the waiters have `lease_until` ([`has_waiter_lease`]).
    fn waiter_lease(self, conn: &Connection, op: &str) -> Result<bool, PoolError> {
        Ok(self.current || has_waiter_lease(conn, op)?)
    }
}

/// A [`PoolStore`] on SQLite.
///
/// Open it with [`open`](Self::open) or [`open_checked`](Self::open_checked), which refuse
/// a database whose pool schema is newer than this build's and never migrate, then call
/// [`SchemaStore::migrate`] at startup to create the tables (`runkon_pool_places`,
/// `runkon_pool_waiters`, `runkon_pool_specs`, `runkon_pool_schema_versions`).
///
/// The specs given at open are the defaults: an open records them in `runkon_pool_specs`
/// (the last open wins), and every call reads the capacity in force from that table in
/// its transaction, so every process on the database agrees.
/// [`set_capacity`](PoolStore::set_capacity) stores an override that wins until its time
/// limit passes or [`reset_capacity`](PoolStore::reset_capacity) clears it. On a database not
/// yet migrated to version 2 (no `runkon_pool_specs`), the store sizes pools by the specs it
/// was opened with. On one not yet migrated to version 3 (no time limits), it sizes them by
/// the stored capacities. On both, `set_capacity` and `reset_capacity` fail until
/// [`SchemaStore::migrate`] has run. On one not yet migrated to version 5, every stored
/// pool is limited, an unlimited or external spec included, until `migrate` runs. On one not
/// yet migrated to version 6, no waiter has a lease and every call with a
/// [`Holder::Process`] fails with [`PoolError::Backend`] until `migrate` runs; runs and
/// queue items work as before.
///
/// The store works its schema out once. The check at open, a later version read and the
/// store's own [`SchemaStore::migrate`] note when the database is at
/// [`POOL_SCHEMA_VERSION`], and from then on no call looks for a table or column. Until
/// then each call reads the version first, in its own transaction, and looks up only what
/// an older version may lack, so a database another process or store migrates is noticed
/// at this store's next call. A newer build migrating the database past this one later
/// isn't noticed, as before: migrations only add tables and columns, so this build's SQL
/// still runs.
///
/// ```rust,no_run
/// use runkon_pool::{PoolSpec, SchemaStore, SqlitePoolStore};
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let store = SqlitePoolStore::open(
///     std::path::Path::new("pools.db"),
///     vec![PoolSpec::new("agent", 4), PoolSpec::new("merge:*", 1)],
/// )?;
/// store.migrate()?;
/// # Ok(())
/// # }
/// ```
pub struct SqlitePoolStore {
    conn: Arc<Mutex<Connection>>,
    /// The specs given at open, validated: the defaults an open and `migrate` record.
    specs: Vec<PoolSpec>,
    /// The same specs as capacities, used when the database has no capacity table yet.
    defaults: Capacities,
    /// Set once a version read has found [`POOL_SCHEMA_VERSION`]. Migrations never drop a
    /// table or column, so only [`SchemaStore::schema_version`], which sets it to what it
    /// reads, ever clears it.
    schema_current: SchemaFlag,
}

impl std::fmt::Debug for SqlitePoolStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlitePoolStore")
            .field("specs", &self.specs)
            .finish_non_exhaustive()
    }
}

impl SqlitePoolStore {
    /// Open a SQLite database at `path` (creating the file if needed) with WAL journal
    /// mode, foreign keys on and a 5-second busy timeout, recording `specs` as the
    /// default capacities when the database is migrated.
    ///
    /// With empty `specs` it records nothing, and on a database already in WAL mode it
    /// doesn't take the write lock, so a process that only reads the pools can open this
    /// way beside a writer. Such a store sizes pools by the stored capacities; on a
    /// database not yet migrated to version 2 it knows no capacity.
    ///
    /// Errors: [`PoolError::InvalidSpec`] for bad specs, and [`PoolError::NewerSchema`]
    /// when the database's pool schema is newer than this build's. It never migrates and
    /// never creates a table: call [`SchemaStore::migrate`] to create or upgrade the
    /// tables, which records the defaults too.
    pub fn open(path: &std::path::Path, specs: Vec<PoolSpec>) -> Result<Self, PoolError> {
        let op = format!("open {}", path.display());
        Self::unchecked(specs, || {
            let conn = Connection::open(path).map_err(db_err(&op, "open the database"))?;
            conn.pragma_update(None, "journal_mode", "WAL")
                .map_err(db_err(&op, "set journal_mode"))?;
            conn.pragma_update(None, "foreign_keys", true)
                .map_err(db_err(&op, "set foreign_keys"))?;
            conn.pragma_update(None, "busy_timeout", 5000)
                .map_err(db_err(&op, "set busy_timeout"))?;
            Ok(Arc::new(Mutex::new(conn)))
        })?
        .checked(&op)
    }

    /// Wrap an existing shared connection after checking its pool schema version, and
    /// record `specs` as the default capacities when the database is migrated. With empty
    /// `specs` it records nothing and doesn't take the write lock, as [`open`](Self::open).
    ///
    /// Errors: [`PoolError::InvalidSpec`] for bad specs, and [`PoolError::NewerSchema`]
    /// when the stored pool schema is newer than this build's [`POOL_SCHEMA_VERSION`]. It
    /// never migrates and never creates a table: an unmigrated database opens as it is,
    /// and the host calls [`SchemaStore::migrate`] at startup.
    pub fn open_checked(
        conn: Arc<Mutex<Connection>>,
        specs: Vec<PoolSpec>,
    ) -> Result<Self, PoolError> {
        Self::unchecked(specs, || Ok(conn))?.checked("open_checked")
    }

    /// Another store on this store's connection, as a second process opening the same
    /// database: [`open_checked`](Self::open_checked) with `specs`, which records them as
    /// defaults (the last open wins) and never touches an override.
    ///
    /// Errors: as [`open_checked`](Self::open_checked).
    pub fn reopen(&self, specs: Vec<PoolSpec>) -> Result<Self, PoolError> {
        Self::open_checked(Arc::clone(&self.conn), specs)
    }

    /// A store with validated `specs` on the connection `connect` returns, checking and
    /// writing nothing itself. Bad specs fail before `connect` runs.
    fn unchecked(
        specs: Vec<PoolSpec>,
        connect: impl FnOnce() -> Result<Arc<Mutex<Connection>>, PoolError>,
    ) -> Result<Self, PoolError> {
        let defaults = Capacities::new(specs.clone())?;
        Ok(Self {
            conn: connect()?,
            specs,
            defaults,
            schema_current: SchemaFlag::default(),
        })
    }

    /// What every open does: refuse a newer schema, then record the specs as defaults. The
    /// versions it reads also say whether the schema is current, so the first call doesn't
    /// read them again.
    fn checked(self, op: &str) -> Result<Self, PoolError> {
        {
            let conn = self.lock()?;
            let versions = refuse_newer_schema(&conn, op)?;
            let schema = self.note_versions(versions);
            record_open_defaults(&conn, op, schema, &self.specs)?;
        }
        Ok(self)
    }

    /// Note `versions`, just read: set the flag when they are current, and return what the
    /// caller may assume of the schema.
    fn note_versions(&self, versions: SchemaVersions) -> Schema {
        if self.schema_current.note(versions.is_current()) {
            Schema::CURRENT
        } else {
            Schema::PROBE
        }
    }

    /// What this call may assume of the schema, worked out inside its transaction: no SQL
    /// once the store has seen the current version, and otherwise a read of the version,
    /// which notices a migration made since the last call.
    fn schema(&self, conn: &Connection, op: &str) -> Result<Schema, PoolError> {
        if self.schema_current.is_set() {
            return Ok(Schema::CURRENT);
        }
        Ok(self.note_versions(schema_versions(conn, op)?))
    }

    /// One deferred transaction that reads the places, the waiters and the capacities once,
    /// and gives the statuses and the sizes from that one reading.
    fn read_status(
        &self,
        op: &str,
        now: DateTime<Utc>,
    ) -> Result<(Vec<PoolStatus>, Vec<PoolSize>), PoolError> {
        let conn = self.lock()?;
        let tx = deferred(&conn, op)?;
        let schema = self.schema(&tx, op)?;
        let by_pool = places_and_waiters(&tx, op, schema.waiter_lease(&tx, op)?)?;
        let capacities = self.capacities(&tx, op, schema)?;
        let statuses = statuses_from(&capacities, now, by_pool)?;
        let sizes = capacities.sizes(now);
        tx.commit().map_err(db_err(op, "commit"))?;
        Ok((statuses, sizes))
    }

    /// The capacities in force, read inside the caller's transaction: the stored rows, or
    /// the specs given at open when the database has no capacity table yet.
    fn capacities(
        &self,
        conn: &Connection,
        op: &str,
        schema: Schema,
    ) -> Result<Capacities, PoolError> {
        if schema.specs_table(conn, op)? {
            stored_capacities(conn, op, schema)
        } else {
            Ok(self.defaults.clone())
        }
    }

    /// The capacities in force and the size of `pool` at `now`, read inside the caller's
    /// transaction.
    fn capacity_of(
        &self,
        conn: &Connection,
        op: &str,
        schema: Schema,
        pool: &PoolKey,
        now: DateTime<Utc>,
    ) -> Result<(Capacities, PoolCapacity), PoolError> {
        let capacities = self.capacities(conn, op, schema)?;
        let capacity = capacities.capacity_for(pool, now)?;
        Ok((capacities, capacity))
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>, PoolError> {
        self.conn
            .lock()
            .map_err(|_| PoolError::backend("SqlitePoolStore: mutex poisoned"))
    }
}

impl PoolStore for SqlitePoolStore {
    fn acquire(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Option<Place>, PoolError> {
        let lease_until = spec::lease_until(now, lease)?;
        let now = spec::truncate(now);

        let op = format!("acquire in pool {pool}");
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let schema = self.schema(&tx, &op)?;
        // An unknown pool returns here, and dropping the transaction rolls it back.
        let (capacities, capacity) = self.capacity_of(&tx, &op, schema, pool, now)?;
        let has_lease = refuse_process_before_migration(&tx, &op, schema, holder)?;

        if let Some(place) = place_of(&tx, &op, pool, holder)? {
            tx.commit().map_err(db_err(&op, "commit"))?;
            return Ok(Some(capacities.mark(place, now)));
        }

        let place = grant_or_join(
            &tx,
            &op,
            pool,
            holder,
            priority,
            &capacity,
            has_lease,
            lease_until,
            now,
        )?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(place.map(|p| capacities.mark(p, now)))
    }

    fn reacquire(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Option<Place>, PoolError> {
        let lease_until = spec::lease_until(now, lease)?;
        let now = spec::truncate(now);

        let op = format!("reacquire in pool {pool}");
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let schema = self.schema(&tx, &op)?;
        let (capacities, capacity) = self.capacity_of(&tx, &op, schema, pool, now)?;
        let has_lease = refuse_process_before_migration(&tx, &op, schema, holder)?;

        if let Some(held) = place_of(&tx, &op, pool, holder)? {
            if spec::keeps_place(place_count(&tx, &op, pool)?, &capacity) {
                if held.holder.part() != holder.part() {
                    tx.execute(
                        "UPDATE runkon_pool_places SET holder_part = ?1 \
                         WHERE pool = ?2 AND holder_kind = ?3 AND holder_id = ?4",
                        params![holder.part(), pool.as_str(), holder.kind(), holder.id()],
                    )
                    .map_err(db_err(&op, "name the step that uses the place"))?;
                }
                tx.commit().map_err(db_err(&op, "commit"))?;
                let kept = Place {
                    holder: holder.clone(),
                    ..held
                };
                return Ok(Some(capacities.mark(kept, now)));
            }
            // The other places still fill the pool, so the holder joins the line below.
            tx.execute(
                "DELETE FROM runkon_pool_places \
                 WHERE pool = ?1 AND holder_kind = ?2 AND holder_id = ?3",
                params![pool.as_str(), holder.kind(), holder.id()],
            )
            .map_err(db_err(&op, "delete the place"))?;
        }

        let place = grant_or_join(
            &tx,
            &op,
            pool,
            holder,
            priority,
            &capacity,
            has_lease,
            lease_until,
            now,
        )?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(place.map(|p| capacities.mark(p, now)))
    }

    fn reinstate(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Place, PoolError> {
        let lease_until = spec::lease_until(now, lease)?;
        let now = spec::truncate(now);
        let op = format!("reinstate in pool {pool}");
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let schema = self.schema(&tx, &op)?;
        // Only whether the pool is known: its size doesn't matter here.
        let (capacities, _) = self.capacity_of(&tx, &op, schema, pool, now)?;
        refuse_process_before_migration(&tx, &op, schema, holder).map(|_| ())?;
        let place = match place_of(&tx, &op, pool, holder)? {
            Some(held) => {
                tx.execute(
                    "UPDATE runkon_pool_places SET lease_until = ?1 \
                     WHERE pool = ?2 AND holder_kind = ?3 AND holder_id = ?4",
                    params![
                        sqlite_time(lease_until),
                        pool.as_str(),
                        holder.kind(),
                        holder.id(),
                    ],
                )
                .map_err(db_err(&op, "update the lease"))?;
                remove_waiter(&tx, &op, pool, holder)?;
                Place {
                    lease_until,
                    ..held
                }
            }
            None => grant_place(&tx, &op, pool, holder, lease_until, now)?,
        };
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(capacities.mark(place, now))
    }

    fn renew(
        &self,
        place: &Place,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Place>, PoolError> {
        let lease_until = spec::lease_until(now, lease)?;
        let op = format!("renew in pool {}", place.pool);
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let schema = self.schema(&tx, &op)?;
        let changed = tx
            .execute(
                "UPDATE runkon_pool_places SET lease_until = ?1 \
                 WHERE pool = ?2 AND holder_kind = ?3 AND holder_id = ?4 \
                 AND token = ?5 AND generation = ?6",
                params![
                    sqlite_time(lease_until),
                    place.pool.as_str(),
                    place.holder.kind(),
                    place.holder.id(),
                    place.token,
                    generation_to_sql(place.generation, &op)?,
                ],
            )
            .map_err(db_err(&op, "update the lease"))?;
        if changed == 0 {
            return Ok(Fenced::Stale);
        }
        let updated = place_of(&tx, &op, &place.pool, &place.holder)?.ok_or_else(|| {
            PoolError::backend(format!(
                "{op}: a renewed place vanished inside its transaction"
            ))
        })?;
        let updated = self.capacities(&tx, &op, schema)?.mark(updated, now);
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(Fenced::Applied(updated))
    }

    fn release(&self, place: &Place) -> Result<Fenced<()>, PoolError> {
        let op = format!("release in pool {}", place.pool);
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let changed = tx
            .execute(
                "DELETE FROM runkon_pool_places \
                 WHERE pool = ?1 AND holder_kind = ?2 AND holder_id = ?3 \
                 AND token = ?4 AND generation = ?5",
                params![
                    place.pool.as_str(),
                    place.holder.kind(),
                    place.holder.id(),
                    place.token,
                    generation_to_sql(place.generation, &op)?,
                ],
            )
            .map_err(db_err(&op, "delete the place"))?;
        if changed > 0 {
            raise_wake_in(&tx, &op, self.schema(&tx, &op)?)?;
        }
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(if changed == 0 {
            Fenced::Stale
        } else {
            Fenced::Applied(())
        })
    }

    fn join(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        lease: Option<Duration>,
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        let waiter_lease = spec::join_lease(holder, lease, now)?;
        let now = spec::truncate(now);
        let op = format!("join in pool {pool}");
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let schema = self.schema(&tx, &op)?;
        self.capacity_of(&tx, &op, schema, pool, now)?;
        let has_lease = refuse_process_before_migration(&tx, &op, schema, holder)?;
        if place_of(&tx, &op, pool, holder)?.is_some() {
            tx.commit().map_err(db_err(&op, "commit"))?;
            return Ok(false);
        }
        let added = add_waiter(
            &tx,
            &op,
            pool,
            holder,
            priority,
            has_lease,
            waiter_lease,
            now,
        )?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(added)
    }

    fn renew_wait(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        let until = spec::renew_wait_lease(holder, lease, now)?;
        let op = format!("renew_wait in pool {pool}");
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let schema = self.schema(&tx, &op)?;
        self.capacity_of(&tx, &op, schema, pool, now)?;
        refuse_process_before_migration(&tx, &op, schema, holder).map(|_| ())?;
        let renewed = set_waiter_lease(&tx, &op, pool, holder, Some(sqlite_time(until)))?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(renewed)
    }

    fn transfer(
        &self,
        place: &Place,
        to: &Holder,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Place>, PoolError> {
        let lease_until = spec::lease_until(now, lease)?;
        let op = format!("transfer in pool {}", place.pool);
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let schema = self.schema(&tx, &op)?;
        refuse_process_before_migration(&tx, &op, schema, to).map(|_| ())?;
        let current = place_of(&tx, &op, &place.pool, &place.holder)?;
        if !current.is_some_and(|c| c.token == place.token && c.generation == place.generation) {
            tx.commit().map_err(db_err(&op, "commit"))?;
            return Ok(Fenced::Stale);
        }
        if to.same_as(&place.holder) || place_of(&tx, &op, &place.pool, to)?.is_some() {
            return Err(PoolError::InvalidTransfer {
                pool: place.pool.clone(),
                reason: format!("{} {:?} already holds a place in it", to.kind(), to.id()),
            });
        }
        let generation = next_generation(&tx, &op, &place.pool)?;
        let moved = Place {
            pool: place.pool.clone(),
            holder: to.clone(),
            token: ulid::Ulid::new().to_string(),
            generation,
            lease_until,
            granted_at: spec::truncate(now),
            external: false,
        };
        let moved = self.capacities(&tx, &op, schema)?.mark(moved, now);
        remove_waiter(&tx, &op, &place.pool, to)?;
        // Re-key the row in place, so the pool's count of places never changes and the
        // (pool, holder_kind, holder_id) key stays unique: `to` holds no place here.
        let changed = tx
            .execute(
                "UPDATE runkon_pool_places SET holder_kind = ?1, holder_id = ?2, \
                 holder_part = ?3, token = ?4, generation = ?5, lease_until = ?6, granted_at = ?7 \
                 WHERE pool = ?8 AND holder_kind = ?9 AND holder_id = ?10 \
                 AND token = ?11 AND generation = ?12",
                params![
                    to.kind(),
                    to.id(),
                    to.part(),
                    moved.token,
                    generation_to_sql(generation, &op)?,
                    sqlite_time(lease_until),
                    sqlite_time(moved.granted_at),
                    place.pool.as_str(),
                    place.holder.kind(),
                    place.holder.id(),
                    place.token,
                    generation_to_sql(place.generation, &op)?,
                ],
            )
            .map_err(db_err(&op, "hand the place over"))?;
        if changed == 0 {
            return Err(PoolError::backend(format!(
                "{op}: the place vanished inside its transaction"
            )));
        }
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(Fenced::Applied(moved))
    }

    fn cancel_wait(&self, pool: &PoolKey, holder: &Holder) -> Result<bool, PoolError> {
        let op = format!("cancel_wait in pool {pool}");
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let changed = tx
            .execute(
                "DELETE FROM runkon_pool_waiters \
                 WHERE pool = ?1 AND holder_kind = ?2 AND holder_id = ?3",
                params![pool.as_str(), holder.kind(), holder.id()],
            )
            .map_err(db_err(&op, "remove the waiter"))?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(changed > 0)
    }

    fn set_priority(
        &self,
        pool: &PoolKey,
        holder: &Holder,
        priority: i64,
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        let op = format!("set_priority in pool {pool}");
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let schema = self.schema(&tx, &op)?;
        self.capacity_of(&tx, &op, schema, pool, now)?;
        let changed = tx
            .execute(
                "UPDATE runkon_pool_waiters SET priority = ?4 \
                 WHERE pool = ?1 AND holder_kind = ?2 AND holder_id = ?3",
                params![pool.as_str(), holder.kind(), holder.id(), priority],
            )
            .map_err(db_err(&op, "update the waiter"))?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(changed > 0)
    }

    fn grantable(&self, pool: &PoolKey, now: DateTime<Utc>) -> Result<Vec<Holder>, PoolError> {
        let op = format!("grantable in pool {pool}");
        let conn = self.lock()?;
        let tx = deferred(&conn, &op)?;
        let schema = self.schema(&tx, &op)?;
        let (_, capacity) = self.capacity_of(&tx, &op, schema, pool, now)?;
        let free = spec::free(&capacity, place_count(&tx, &op, pool)?);
        let waiters = waiters_in(&tx, &op, schema.waiter_lease(&tx, &op)?, pool)?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        let holders = waiters.into_iter().map(|w| w.holder);
        // A pool with no limit never fills, so every waiter is grantable.
        Ok(match free {
            Some(free) => holders
                .take(usize::try_from(free).unwrap_or(usize::MAX))
                .collect(),
            None => holders.collect(),
        })
    }

    fn reap_expired(&self, now: DateTime<Utc>) -> Result<Vec<Place>, PoolError> {
        let now_at = spec::truncate(now);
        let now = sqlite_time(now_at);
        let op = "reap_expired";
        let conn = self.lock()?;
        let tx = immediate(&conn, op)?;
        let schema = self.schema(&tx, op)?;
        let rows = query_all(
            &tx,
            op,
            "read expired places",
            &format!(
                "SELECT {PLACE_COLUMNS} FROM runkon_pool_places WHERE lease_until < ?1 \
                 ORDER BY pool, token"
            ),
            params![now],
            read_place_row,
        )?;
        let capacities = self.capacities(&tx, op, schema)?;
        let reaped = rows
            .into_iter()
            .map(|row| Ok(capacities.mark(place_from(row)?, now_at)))
            .collect::<Result<Vec<_>, PoolError>>()?;
        let deleted = tx
            .execute(
                "DELETE FROM runkon_pool_places WHERE lease_until < ?1",
                params![now],
            )
            .map_err(db_err(op, "delete expired places"))?;
        // A process waiter whose lease ran out leaves the line; one with no lease never does.
        let waiters_deleted = if schema.waiter_lease(&tx, op)? {
            tx.execute(
                "DELETE FROM runkon_pool_waiters \
                 WHERE lease_until IS NOT NULL AND lease_until < ?1",
                params![now],
            )
            .map_err(db_err(op, "delete expired waiters"))?
        } else {
            0
        };
        if deleted > 0 || waiters_deleted > 0 {
            raise_wake_in(&tx, op, schema)?;
        }
        tx.commit().map_err(db_err(op, "commit"))?;
        Ok(reaped)
    }

    fn status(&self, now: DateTime<Utc>) -> Result<Vec<PoolStatus>, PoolError> {
        Ok(self.read_status("status", now)?.0)
    }

    fn sizes(&self, now: DateTime<Utc>) -> Result<Vec<PoolSize>, PoolError> {
        let op = "sizes";
        let conn = self.lock()?;
        let tx = deferred(&conn, op)?;
        let schema = self.schema(&tx, op)?;
        let sizes = self.capacities(&tx, op, schema)?.sizes(now);
        tx.commit().map_err(db_err(op, "commit"))?;
        Ok(sizes)
    }

    /// One deferred transaction that reads the places, the waiters and the capacities once,
    /// and gives both answers from that one reading.
    fn status_and_sizes(
        &self,
        now: DateTime<Utc>,
    ) -> Result<(Vec<PoolStatus>, Vec<PoolSize>), PoolError> {
        self.read_status("status_and_sizes", now)
    }

    fn set_capacity(
        &self,
        key: &PoolKey,
        capacity: u32,
        until: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<(), PoolError> {
        key.validate()?;
        let until = spec::override_until(until, now)?;
        let op = format!("set_capacity of {key}");
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let schema = self.schema(&tx, &op)?;
        // Refuses an unlimited pool, before anything is written, on a copy of the rows.
        read_capacities(&tx, &op, schema, true)?.set_override(key, capacity, until, now)?;
        tx.execute(
            "INSERT INTO runkon_pool_specs \
             (key, default_capacity, override_capacity, override_until) \
             VALUES (?1, NULL, ?2, ?3) \
             ON CONFLICT(key) DO UPDATE SET override_capacity = excluded.override_capacity, \
             override_until = excluded.override_until",
            params![key.as_str(), i64::from(capacity), until.map(sqlite_time)],
        )
        .map_err(db_err(&op, "write the override"))?;
        // Any new size may let a waiter in, or costs one idle poll when it is smaller.
        raise_wake_in(&tx, &op, schema)?;
        tx.commit().map_err(db_err(&op, "commit"))
    }

    fn reset_capacity(&self, key: &PoolKey, now: DateTime<Utc>) -> Result<bool, PoolError> {
        key.validate()?;
        let op = format!("reset_capacity of {key}");
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let schema = self.schema(&tx, &op)?;
        // An override past its time limit is removed too, but there was none in force. An
        // unlimited pool is refused here, before anything is written.
        let had = stored_capacities(&tx, &op, schema)?.clear_override(key, now)?;
        // A row with no default is deleted rather than updated: the table's CHECK
        // refuses a row with neither value.
        tx.execute(
            "DELETE FROM runkon_pool_specs \
             WHERE key = ?1 AND default_capacity IS NULL",
            params![key.as_str()],
        )
        .map_err(db_err(&op, "forget a key with no default"))?;
        tx.execute(
            "UPDATE runkon_pool_specs SET override_capacity = NULL, override_until = NULL \
             WHERE key = ?1",
            params![key.as_str()],
        )
        .map_err(db_err(&op, "clear the override"))?;
        if had {
            raise_wake_in(&tx, &op, schema)?;
        }
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(had)
    }
}

impl SchemaStore for SqlitePoolStore {
    fn schema_version(&self) -> Result<SchemaVersions, PoolError> {
        let conn = self.lock()?;
        let versions = schema_versions(&conn, "schema_version")?;
        // What it finds, either way: a database whose version went back (a test rolling
        // one back by hand) is looked up again from the next call.
        self.schema_current.set(versions.is_current());
        Ok(versions)
    }

    /// Refuse a newer schema, then create the tables (the wake counter's `runkon_wake`
    /// included) and the columns an older version lacks, record versions 1 to 6 and record
    /// the store's specs as the default capacities, in one transaction. A version 1 database
    /// gains `runkon_pool_specs`, a version 2 one its `override_until` column, with no time
    /// limit on the overrides it holds, and a version 2 to 4 one its `unlimited` and
    /// `external` columns, every row staying limited. A version 1 to 5 one has its place and
    /// waiter tables rebuilt so they take process holders, and its waiters gain
    /// `lease_until`, none of them with a lease. Each keeps its places, waiters and
    /// capacities. Idempotent.
    fn migrate(&self) -> Result<(), PoolError> {
        let op = "migrate";
        let conn = self.lock()?;
        let tx = immediate(&conn, op)?;
        refuse_newer_schema(&tx, op)?;
        tx.execute_batch(POOL_SCHEMA_DDL)
            .map_err(db_err(op, "create the tables"))?;
        add_override_until(&tx, op)?;
        add_unlimited_columns(&tx, op)?;
        rebuild_holder_tables(&tx, op)?;
        create_wake_table(&tx).map_err(db_err(op, "create the wake counter"))?;
        for (version, description) in MIGRATIONS {
            tx.execute(
                "INSERT OR IGNORE INTO runkon_pool_schema_versions \
                 (version, description, applied_at) VALUES (?1, ?2, ?3)",
                params![version, description, sqlite_time(Utc::now())],
            )
            .map_err(db_err(op, "record the schema version"))?;
        }
        // Every table and column now exists.
        record_defaults(&tx, op, Schema::CURRENT, &self.specs)?;
        tx.commit().map_err(db_err(op, "commit"))?;
        self.schema_current.set(true);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn specs() -> Vec<PoolSpec> {
        vec![PoolSpec::new("agent", 2)]
    }

    /// A new in-memory database whose SQL the query plan check records.
    fn shared() -> Arc<Mutex<Connection>> {
        runkon_test_support::sql::memory_shared()
    }

    fn table_count(conn: &Arc<Mutex<Connection>>) -> i64 {
        conn.lock()
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master \
                 WHERE type = 'table' AND name LIKE 'runkon_pool_%'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    }

    fn version_rows(conn: &Arc<Mutex<Connection>>) -> Vec<i64> {
        query_all(
            &conn.lock().unwrap(),
            "test",
            "read version rows",
            "SELECT version FROM runkon_pool_schema_versions ORDER BY version",
            [],
            |r| r.get(0),
        )
        .unwrap()
    }

    /// A migrated database with a version row from a newer build added.
    fn newer_database() -> Arc<Mutex<Connection>> {
        let conn = shared();
        SqlitePoolStore::open_checked(Arc::clone(&conn), specs())
            .unwrap()
            .migrate()
            .unwrap();
        conn.lock()
            .unwrap()
            .execute(
                "INSERT INTO runkon_pool_schema_versions (version, description, applied_at) \
                 VALUES (?1, 'from a newer build', '2031-01-01T00:00:00.000000Z')",
                [POOL_SCHEMA_VERSION + 1],
            )
            .unwrap();
        conn
    }

    #[test]
    fn opening_never_creates_tables() {
        let conn = shared();
        let store = SqlitePoolStore::open_checked(Arc::clone(&conn), specs()).unwrap();
        assert_eq!(table_count(&conn), 0);
        assert_eq!(store.schema_version().unwrap().stored, None);
    }

    #[test]
    fn migrate_twice_records_one_version() {
        let conn = shared();
        let store = SqlitePoolStore::open_checked(Arc::clone(&conn), specs()).unwrap();
        store.migrate().unwrap();
        store.migrate().unwrap();
        assert_eq!(table_count(&conn), 4);
        assert_eq!(version_rows(&conn), vec![1, 2, 3, 4, 5, 6]);
        assert_eq!(POOL_SCHEMA_VERSION, 6);
        assert!(store.schema_version().unwrap().is_current());
    }

    /// The rows of `runkon_pool_specs`, by key: `(key, default, override)`.
    fn spec_rows(conn: &Arc<Mutex<Connection>>) -> Vec<(String, Option<i64>, Option<i64>)> {
        query_all(
            &conn.lock().unwrap(),
            "test",
            "read capacity rows",
            "SELECT key, default_capacity, override_capacity FROM runkon_pool_specs ORDER BY key",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap()
    }

    #[test]
    fn migrate_seeds_the_defaults() {
        let conn = shared();
        let store = SqlitePoolStore::open_checked(
            Arc::clone(&conn),
            vec![PoolSpec::new("agent", 2), PoolSpec::new("merge:*", 1)],
        )
        .unwrap();
        store.migrate().unwrap();
        assert_eq!(
            spec_rows(&conn),
            vec![
                ("agent".to_string(), Some(2), None),
                ("merge:*".to_string(), Some(1), None),
            ]
        );
    }

    /// The version 1 pool tables, frozen as that build created them.
    const V1_DDL: &str = "
        CREATE TABLE runkon_pool_places (
            pool        TEXT    NOT NULL,
            holder_kind TEXT    NOT NULL CHECK (holder_kind IN ('run', 'queue_item')),
            holder_id   TEXT    NOT NULL,
            holder_part TEXT    NOT NULL,
            token       TEXT    NOT NULL,
            generation  INTEGER NOT NULL,
            lease_until TEXT    NOT NULL,
            granted_at  TEXT    NOT NULL,
            PRIMARY KEY (pool, holder_kind, holder_id)
        );
        CREATE INDEX idx_runkon_pool_places_lease_until ON runkon_pool_places (lease_until);
        CREATE TABLE runkon_pool_waiters (
            pool          TEXT    NOT NULL,
            holder_kind   TEXT    NOT NULL CHECK (holder_kind IN ('run', 'queue_item')),
            holder_id     TEXT    NOT NULL,
            holder_part   TEXT    NOT NULL,
            priority      INTEGER NOT NULL,
            waiting_since TEXT    NOT NULL,
            PRIMARY KEY (pool, holder_kind, holder_id)
        );
        CREATE INDEX idx_runkon_pool_waiters_grant_order
            ON runkon_pool_waiters (pool, priority, waiting_since);
        CREATE TABLE runkon_pool_schema_versions (
            version     INTEGER PRIMARY KEY,
            description TEXT    NOT NULL,
            applied_at  TEXT    NOT NULL
        );
        INSERT INTO runkon_pool_schema_versions (version, description, applied_at)
            VALUES (1, 'pool tables', '2031-01-01T00:00:00.000000Z');
    ";

    #[test]
    fn migrate_upgrades_a_version_1_database_and_keeps_its_places() {
        let conn = shared();
        conn.lock().unwrap().execute_batch(V1_DDL).unwrap();

        // Opening a version 1 database creates nothing, and the open specs size its pools.
        let store =
            SqlitePoolStore::open_checked(Arc::clone(&conn), vec![PoolSpec::new("agent", 1)])
                .unwrap();
        assert_eq!(table_count(&conn), 3);
        assert_eq!(store.schema_version().unwrap().stored, Some(1));
        assert!(acquire(&store, "a").unwrap().is_some());
        assert!(acquire(&store, "b").unwrap().is_none());
        let before = store.status(t0()).unwrap();
        assert_eq!(before[0].size.limit(), Some(1));
        assert_eq!(before[0].size.default(), Some(1));
        let sizes = store.sizes(t0()).unwrap();
        assert_eq!(sizes.len(), 1);
        assert_eq!(sizes[0].size.default(), Some(1));

        store.migrate().unwrap();
        assert_eq!(wake_counts(&conn), vec![0]);
        assert_eq!(store.sizes(t0()).unwrap(), sizes);
        assert_eq!(table_count(&conn), 4);
        assert_eq!(version_rows(&conn), vec![1, 2, 3, 4, 5, 6]);
        assert!(store.schema_version().unwrap().is_current());
        assert_eq!(spec_rows(&conn), vec![("agent".to_string(), Some(1), None)]);
        let after = store.status(t0()).unwrap();
        assert_eq!(after[0].places, before[0].places, "places are kept");
        assert_eq!(after[0].waiters, before[0].waiters, "waiters are kept");
        assert_eq!(after[0].size.limit(), Some(1));
    }

    /// The version 2 pool tables, frozen as 0.20.0-alpha created them, with a default, an
    /// override on a key and one on a pattern with no default, a place and a waiter.
    const V2_DDL: &str = "
        CREATE TABLE runkon_pool_places (
            pool        TEXT    NOT NULL,
            holder_kind TEXT    NOT NULL CHECK (holder_kind IN ('run', 'queue_item')),
            holder_id   TEXT    NOT NULL,
            holder_part TEXT    NOT NULL,
            token       TEXT    NOT NULL,
            generation  INTEGER NOT NULL,
            lease_until TEXT    NOT NULL,
            granted_at  TEXT    NOT NULL,
            PRIMARY KEY (pool, holder_kind, holder_id)
        );
        CREATE INDEX idx_runkon_pool_places_lease_until ON runkon_pool_places (lease_until);
        CREATE TABLE runkon_pool_waiters (
            pool          TEXT    NOT NULL,
            holder_kind   TEXT    NOT NULL CHECK (holder_kind IN ('run', 'queue_item')),
            holder_id     TEXT    NOT NULL,
            holder_part   TEXT    NOT NULL,
            priority      INTEGER NOT NULL,
            waiting_since TEXT    NOT NULL,
            PRIMARY KEY (pool, holder_kind, holder_id)
        );
        CREATE INDEX idx_runkon_pool_waiters_grant_order
            ON runkon_pool_waiters (pool, priority, waiting_since);
        CREATE TABLE runkon_pool_schema_versions (
            version     INTEGER PRIMARY KEY,
            description TEXT    NOT NULL,
            applied_at  TEXT    NOT NULL
        );
        CREATE TABLE runkon_pool_specs (
            key               TEXT    NOT NULL PRIMARY KEY,
            default_capacity  INTEGER CHECK (default_capacity BETWEEN 0 AND 4294967295),
            override_capacity INTEGER CHECK (override_capacity BETWEEN 0 AND 4294967295),
            CHECK (default_capacity IS NOT NULL OR override_capacity IS NOT NULL)
        );
        INSERT INTO runkon_pool_schema_versions (version, description, applied_at)
            VALUES (1, 'pool tables', '2031-01-01T00:00:00.000000Z'),
                   (2, 'pool capacities', '2031-01-01T00:00:00.000000Z');
        INSERT INTO runkon_pool_specs (key, default_capacity, override_capacity)
            VALUES ('agent', 3, 1), ('check', 2, NULL), ('lane:*', NULL, 4);
        INSERT INTO runkon_pool_places
            VALUES ('agent', 'run', 'a', 'step', 'token-a', 1,
                    '2031-01-01T00:01:00.000000Z', '2031-01-01T00:00:00.000000Z');
        INSERT INTO runkon_pool_waiters
            VALUES ('agent', 'run', 'b', 'step', 0, '2031-01-01T00:00:00.000000Z');
    ";

    /// The columns of `runkon_pool_specs`, in order: name, type and whether it is required.
    fn spec_columns(conn: &Arc<Mutex<Connection>>) -> Vec<(String, String, bool)> {
        query_all(
            &conn.lock().unwrap(),
            "test",
            "read the columns",
            "SELECT name, type, \"notnull\" FROM pragma_table_info('runkon_pool_specs') \
             ORDER BY cid",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap()
    }

    #[test]
    fn migrate_upgrades_a_version_2_database_and_its_overrides_have_no_limit() {
        let conn = shared();
        conn.lock().unwrap().execute_batch(V2_DDL).unwrap();
        let agent = PoolKey::new("agent");
        let years_on = t0() + Duration::days(3650);

        // Not migrated yet: everything that reads works, and opening adds no column.
        let store = SqlitePoolStore::open_checked(Arc::clone(&conn), vec![]).unwrap();
        assert_eq!(store.schema_version().unwrap().stored, Some(2));
        assert_eq!(spec_columns(&conn).len(), 3);
        let before = store.status(t0()).unwrap();
        assert_eq!(before.len(), 2, "{before:?}");
        assert_eq!(before[0].size.limit(), Some(1));
        assert_eq!(before[0].size.default(), Some(3));
        assert_eq!(before[0].size.live().map(|l| l.places), Some(1));
        assert_eq!(before[0].size.live().and_then(|l| l.until), None);
        assert_eq!(before[0].places[0].token, "token-a");
        assert_eq!(before[0].waiters[0].holder, Holder::run("b", "step"));
        assert!(store.grantable(&agent, t0()).unwrap().is_empty());
        assert!(acquire(&store, "b").unwrap().is_none());
        // Changing a capacity needs the new column.
        let until = Some(t0() + Duration::hours(1));
        let msg = message(store.set_capacity(&agent, 2, until, t0()));
        assert!(msg.contains("set_capacity of agent: "), "{msg}");
        for key in ["agent", "lane:*"] {
            let msg = message(store.reset_capacity(&PoolKey::new(key), t0()));
            assert!(msg.contains("reset_capacity of "), "{msg}");
        }
        assert_eq!(store.status(t0()).unwrap(), before);

        store.migrate().unwrap();
        store.migrate().unwrap();
        assert_eq!(wake_counts(&conn), vec![0]);
        assert_eq!(version_rows(&conn), vec![1, 2, 3, 4, 5, 6]);
        assert!(store.schema_version().unwrap().is_current());
        assert_eq!(store.status(t0()).unwrap(), before, "everything is kept");
        assert_eq!(
            store.status(years_on).unwrap(),
            before,
            "the override has no time limit"
        );
        assert_eq!(
            spec_rows(&conn),
            vec![
                ("agent".to_string(), Some(3), Some(1)),
                ("check".to_string(), Some(2), None),
                ("lane:*".to_string(), None, Some(4)),
            ]
        );

        let fresh = shared();
        held_and_waited(&fresh);
        assert_eq!(spec_columns(&conn), spec_columns(&fresh));

        store.set_capacity(&agent, 2, until, t0()).unwrap();
        assert_eq!(
            store.status(t0()).unwrap()[0]
                .size
                .live()
                .and_then(|l| l.until),
            until
        );
        assert_eq!(store.status(years_on).unwrap()[0].size.limit(), Some(3));
    }

    /// The wake counter's rows.
    fn wake_counts(conn: &Arc<Mutex<Connection>>) -> Vec<i64> {
        query_all(
            &conn.lock().unwrap(),
            "test",
            "read the wake counter",
            "SELECT count FROM runkon_wake",
            [],
            |r| r.get(0),
        )
        .unwrap()
    }

    #[test]
    fn migrate_upgrades_a_version_3_database_and_creates_the_wake_counter() {
        let conn = shared();
        let store = held_and_waited(&conn);
        conn.lock()
            .unwrap()
            .execute_batch(
                "DROP TABLE runkon_wake;
                 DELETE FROM runkon_pool_schema_versions WHERE version > 3;",
            )
            .unwrap();
        assert_eq!(store.schema_version().unwrap().stored, Some(3));
        let before = store.status(t0()).unwrap();

        store.migrate().unwrap();
        assert_eq!(wake_counts(&conn), vec![0]);
        assert_eq!(version_rows(&conn), vec![1, 2, 3, 4, 5, 6]);
        assert!(store.schema_version().unwrap().is_current());
        assert_eq!(store.status(t0()).unwrap(), before, "everything is kept");
    }

    /// A version 4 database: the version 2 tables of [`V2_DDL`] with `override_until`, the
    /// wake counter and the version rows of 3 and 4, but no `unlimited` or `external`.
    fn version_4_database() -> Arc<Mutex<Connection>> {
        let conn = shared();
        {
            let c = conn.lock().unwrap();
            c.execute_batch(V2_DDL).unwrap();
            c.execute_batch(
                "ALTER TABLE runkon_pool_specs ADD COLUMN override_until TEXT;
                 INSERT INTO runkon_pool_schema_versions (version, description, applied_at)
                     VALUES (3, 'capacity time limits', '2031-01-01T00:00:00.000000Z'),
                            (4, 'the wake counter', '2031-01-01T00:00:00.000000Z');",
            )
            .unwrap();
            create_wake_table(&c).unwrap();
        }
        conn
    }

    #[test]
    fn an_unmigrated_version_4_database_keeps_every_pool_limited() {
        let conn = version_4_database();
        let external = vec![PoolSpec::new("agent", 0).external()];
        let store = SqlitePoolStore::open_checked(Arc::clone(&conn), external).unwrap();
        assert_eq!(store.schema_version().unwrap().stored, Some(4));
        assert_eq!(spec_columns(&conn).len(), 4, "opening adds no column");
        let status = store.status(t0()).unwrap();
        let agent = &status[0];
        assert_eq!(
            (
                agent.size.limit(),
                agent.size.is_unlimited(),
                agent.size.is_external()
            ),
            (Some(1), false, false),
            "the override of 1 still counts"
        );
        assert!(!agent.places[0].external);
        assert!(acquire(&store, "c").unwrap().is_none(), "the pool is full");
        let sizes = store.sizes(t0()).unwrap();
        assert!(sizes.iter().all(|s| !s.size.is_unlimited()), "{sizes:?}");
        let agent_key = PoolKey::new("agent");
        store.set_capacity(&agent_key, 2, None, t0()).unwrap();
        assert!(store.reset_capacity(&agent_key, t0()).unwrap());
    }

    #[test]
    fn migrate_upgrades_a_version_4_database_and_an_open_makes_a_pool_external() {
        let conn = version_4_database();
        let agent = PoolKey::new("agent");
        let store = SqlitePoolStore::open_checked(Arc::clone(&conn), vec![]).unwrap();
        let before = store.status(t0()).unwrap();

        store.migrate().unwrap();
        store.migrate().unwrap();
        assert_eq!(version_rows(&conn), vec![1, 2, 3, 4, 5, 6]);
        assert!(store.schema_version().unwrap().is_current());
        assert_eq!(
            store.status(t0()).unwrap(),
            before,
            "every row stays limited"
        );
        let fresh = shared();
        held_and_waited(&fresh);
        assert_eq!(spec_columns(&conn), spec_columns(&fresh));

        let store = store
            .reopen(vec![PoolSpec::new("agent", 0).external()])
            .unwrap();
        assert_eq!(
            spec_rows(&conn)[0],
            ("agent".to_string(), Some(0), None),
            "the open clears the override of a key it makes unlimited"
        );
        let status = store.status(t0()).unwrap();
        let held = &status[0];
        assert_eq!(
            (
                held.size.limit(),
                held.size.is_unlimited(),
                held.size.is_external()
            ),
            (None, true, true)
        );
        assert_eq!(held.places, {
            let mut places = before[0].places.clone();
            places[0].external = true;
            places
        });
        assert_eq!(held.waiters, before[0].waiters, "waiters are kept");
        assert_eq!(
            store.grantable(&agent, t0()).unwrap(),
            vec![Holder::run("b", "step")],
            "a waiter left in line is grantable at once"
        );
        let place = acquire(&store, "b").unwrap().expect("granted at once");
        assert!(place.external);
        assert!(matches!(
            store.set_capacity(&agent, 2, None, t0()),
            Err(PoolError::Unlimited(_))
        ));
        assert!(matches!(
            store.reset_capacity(&agent, t0()),
            Err(PoolError::Unlimited(_))
        ));

        let store = store.reopen(vec![PoolSpec::new("agent", 1)]).unwrap();
        let status = store.status(t0()).unwrap();
        assert_eq!(
            (status[0].size.limit(), status[0].size.is_unlimited()),
            (Some(1), false),
            "a later open makes it limited again"
        );
    }

    /// A version 5 database: [`version_4_database`] with `unlimited` and `external` and the
    /// version row of 5, and so the holder tables as version 1 made them. Besides `a`'s place
    /// and `b`'s wait in `agent`, a queue item holds a place in `check` and another waits.
    fn version_5_database() -> Arc<Mutex<Connection>> {
        let conn = version_4_database();
        conn.lock()
            .unwrap()
            .execute_batch(
                "ALTER TABLE runkon_pool_specs ADD COLUMN \
                     unlimited INTEGER NOT NULL DEFAULT 0 CHECK (unlimited IN (0, 1));
                 ALTER TABLE runkon_pool_specs ADD COLUMN \
                     external INTEGER NOT NULL DEFAULT 0 CHECK (external IN (0, 1));
                 INSERT INTO runkon_pool_schema_versions (version, description, applied_at)
                     VALUES (5, 'unlimited and external pools', '2031-01-01T00:00:00.000000Z');
                 INSERT INTO runkon_pool_places
                     VALUES ('check', 'queue_item', 'q1', 'merge', 'token-q', 1,
                             '2031-01-01T00:01:00.000000Z', '2031-01-01T00:00:00.000000Z');
                 INSERT INTO runkon_pool_waiters
                     VALUES ('check', 'queue_item', 'q2', 'merge', 3,
                             '2031-01-01T00:00:05.000000Z');",
            )
            .unwrap();
        conn
    }

    /// The columns of `table`, in order: name, type and whether it is required.
    fn table_columns(conn: &Arc<Mutex<Connection>>, table: &str) -> Vec<(String, String, bool)> {
        query_all(
            &conn.lock().unwrap(),
            "test",
            "read the columns",
            "SELECT name, type, \"notnull\" FROM pragma_table_info(?1) ORDER BY cid",
            [table],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap()
    }

    /// The pool tables' indexes, by name, each with its table.
    fn pool_indexes(conn: &Arc<Mutex<Connection>>) -> Vec<(String, String)> {
        query_all(
            &conn.lock().unwrap(),
            "test",
            "read the indexes",
            "SELECT name, tbl_name FROM sqlite_master \
             WHERE type = 'index' AND name LIKE 'idx_runkon_pool_%' ORDER BY name",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    }

    fn process() -> Holder {
        Holder::process("p1", "ui tests")
    }

    #[test]
    fn an_unmigrated_version_5_database_refuses_process_holders_and_still_serves_runs() {
        let conn = version_5_database();
        let store = SqlitePoolStore::open_checked(Arc::clone(&conn), vec![]).unwrap();
        assert_eq!(store.schema_version().unwrap().stored, Some(5));
        let agent = PoolKey::new("agent");
        let lease = Duration::seconds(60);

        let status = store.status(t0()).unwrap();
        assert_eq!(status[0].waiters[0].holder, Holder::run("b", "step"));
        assert!(status
            .iter()
            .flat_map(|s| &s.waiters)
            .all(|w| w.lease_until.is_none()));
        let before = status;

        for msg in [
            message(store.acquire(&agent, &process(), 0, lease, t0())),
            message(store.reacquire(&agent, &process(), 0, lease, t0())),
            message(store.reinstate(&agent, &process(), lease, t0())),
            message(store.join(&agent, &process(), 0, Some(lease), t0())),
            message(store.renew_wait(&agent, &process(), lease, t0())),
        ] {
            assert!(msg.contains("older than version 6"), "{msg}");
            assert!(msg.contains("SchemaStore::migrate"), "{msg}");
        }
        assert_eq!(store.status(t0()).unwrap(), before, "nothing changed");

        // Runs and queue items work as before, and the reap leaves every waiter.
        assert!(store
            .join(&agent, &Holder::run("c", "step"), 0, None, t0())
            .unwrap());
        assert!(store.reap_expired(t0()).unwrap().is_empty());
        assert_eq!(store.status(t0()).unwrap()[0].waiters.len(), 2);
    }

    #[test]
    fn migrate_rebuilds_a_version_5_database_and_keeps_every_row() {
        let conn = version_5_database();
        let store = SqlitePoolStore::open_checked(Arc::clone(&conn), vec![]).unwrap();
        let before = store.status(t0()).unwrap();
        assert_eq!(
            before.iter().map(|s| s.places.len()).sum::<usize>(),
            2,
            "{before:?}"
        );
        assert_eq!(before.iter().map(|s| s.waiters.len()).sum::<usize>(), 2);

        store.migrate().unwrap();
        store.migrate().unwrap();
        assert_eq!(version_rows(&conn), vec![1, 2, 3, 4, 5, 6]);
        assert!(store.schema_version().unwrap().is_current());
        assert_eq!(store.status(t0()).unwrap(), before, "every row is kept");
        assert!(store
            .status(t0())
            .unwrap()
            .iter()
            .flat_map(|s| &s.waiters)
            .all(|w| w.lease_until.is_none()));

        let fresh = shared();
        held_and_waited(&fresh);
        for table in [
            "runkon_pool_places",
            "runkon_pool_waiters",
            "runkon_pool_specs",
        ] {
            assert_eq!(
                table_columns(&conn, table),
                table_columns(&fresh, table),
                "{table}"
            );
        }
        assert_eq!(pool_indexes(&conn), pool_indexes(&fresh));
        assert_eq!(
            pool_indexes(&conn),
            [
                ("idx_runkon_pool_places_lease_until", "runkon_pool_places"),
                ("idx_runkon_pool_waiters_grant_order", "runkon_pool_waiters"),
            ]
            .map(|(i, t)| (i.to_string(), t.to_string()))
        );

        // A process now takes a place and waits.
        let check = PoolKey::new("check");
        let lease = Duration::seconds(30);
        assert!(store
            .join(&check, &process(), 9, Some(lease), t0())
            .unwrap());
        let waiters = &store.status(t0()).unwrap()[1].waiters;
        assert_eq!(waiters[1].holder, process());
        assert_eq!(waiters[1].lease_until, Some(t0() + lease));
        let simulator = PoolKey::new("simulator");
        store.set_capacity(&simulator, 1, None, t0()).unwrap();
        let place = store
            .acquire(&simulator, &process(), 0, lease, t0())
            .unwrap()
            .expect("an empty pool");
        assert_eq!(place.holder, process());
    }

    #[test]
    fn reap_removes_expired_process_waiters_and_raises_the_wake_counter() {
        let conn = shared();
        let store = held_and_waited(&conn);
        let agent = PoolKey::new("agent");
        let lease = Duration::seconds(30);
        assert!(store
            .join(&agent, &process(), 0, Some(lease), t0())
            .unwrap());
        let at = t0() + Duration::seconds(31);
        // `a`'s place, with a 60-second lease, outlives the process's waiter lease.
        assert!(store.reap_expired(at).unwrap().is_empty());
        assert_eq!(wake_counts(&conn), vec![1]);
        let waiters = &store.status(at).unwrap()[0].waiters;
        assert_eq!(
            waiters.iter().map(|w| w.holder.clone()).collect::<Vec<_>>(),
            [Holder::run("b", "step")]
        );
        assert!(store.reap_expired(at).unwrap().is_empty());
        assert_eq!(wake_counts(&conn), vec![1], "nothing more to reap");
    }

    #[test]
    fn set_capacity_on_an_unlimited_pool_writes_nothing() {
        let conn = shared();
        let store = SqlitePoolStore::open_checked(
            Arc::clone(&conn),
            vec![PoolSpec::new("net:*", 0).unlimited()],
        )
        .unwrap();
        store.migrate().unwrap();
        let before = spec_rows(&conn);
        for key in ["net:*", "net:a"] {
            let key = PoolKey::new(key);
            assert!(matches!(
                store.set_capacity(&key, 2, None, t0()),
                Err(PoolError::Unlimited(_))
            ));
            assert!(matches!(
                store.reset_capacity(&key, t0()),
                Err(PoolError::Unlimited(_))
            ));
        }
        assert_eq!(spec_rows(&conn), before);
        assert_eq!(
            wake_counts(&conn),
            vec![0],
            "nothing raised the wake counter"
        );
    }

    #[test]
    fn a_wake_signal_on_a_missing_file_fails_and_creates_none() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing.db");
        let msg = SqliteWakeSignal::open(&path).unwrap_err().to_string();
        assert!(msg.contains("missing.db"), "{msg}");
        assert!(!path.exists());
    }

    #[test]
    fn a_time_limit_survives_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = wal_database(&dir);
        let until = t0() + Duration::hours(1) + Duration::microseconds(7);
        SqlitePoolStore::open(&path, vec![])
            .unwrap()
            .set_capacity(&PoolKey::new("agent"), 4, Some(until), t0())
            .unwrap();

        let store = SqlitePoolStore::open(&path, vec![PoolSpec::new("agent", 2)]).unwrap();
        let status = store.status(t0()).unwrap();
        assert_eq!(status[0].size.limit(), Some(4));
        assert_eq!(status[0].size.live().and_then(|l| l.until), Some(until));
        let status = store.status(until).unwrap();
        assert_eq!(status[0].size.limit(), Some(2));
        assert_eq!(status[0].size.live().and_then(|l| l.until), None);
    }

    #[test]
    fn a_bad_stored_time_limit_is_a_backend_error() {
        let conn = shared();
        let store = held_and_waited(&conn);
        let agent = PoolKey::new("agent");
        store.set_capacity(&agent, 2, None, t0()).unwrap();
        let set_until = |text: &str| {
            conn.lock()
                .unwrap()
                .execute("UPDATE runkon_pool_specs SET override_until = ?1", [text])
                .unwrap()
        };
        set_until("!");
        let msg = message(store.grantable(&agent, t0()));
        assert!(msg.contains("capacity row of agent"), "{msg}");

        // Setting the override again writes a good one, and a reset clears both columns.
        store.set_capacity(&agent, 2, None, t0()).unwrap();
        assert!(store.reset_capacity(&agent, t0()).unwrap());
        let left: Option<String> = conn
            .lock()
            .unwrap()
            .query_row("SELECT override_until FROM runkon_pool_specs", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(left, None);

        // A limit with no override, as a version 2 build's reset leaves, means nothing.
        set_until("2031-01-01T01:00:00.000000Z");
        assert_eq!(
            store.status(t0()).unwrap()[0]
                .size
                .live()
                .and_then(|l| l.until),
            None
        );
        assert_eq!(store.status(t0()).unwrap()[0].size.limit(), Some(1));
    }

    #[test]
    fn opening_a_migrated_database_records_its_defaults() {
        let conn = shared();
        held_and_waited(&conn);
        SqlitePoolStore::open_checked(Arc::clone(&conn), vec![PoolSpec::new("agent", 3)]).unwrap();
        assert_eq!(spec_rows(&conn), vec![("agent".to_string(), Some(3), None)]);
    }

    #[test]
    fn opening_with_no_specs_changes_no_capacity() {
        let conn = shared();
        let store = held_and_waited(&conn);
        store
            .set_capacity(&PoolKey::new("agent"), 4, None, t0())
            .unwrap();
        let before = spec_rows(&conn);
        assert_eq!(before, vec![("agent".to_string(), Some(1), Some(4))]);
        SqlitePoolStore::open_checked(Arc::clone(&conn), vec![]).unwrap();
        assert_eq!(spec_rows(&conn), before);
    }

    #[test]
    fn reset_capacity_forgets_a_row_with_no_default() {
        let conn = shared();
        let store = held_and_waited(&conn);
        store
            .set_capacity(&PoolKey::new("lane:*"), 2, None, t0())
            .unwrap();
        store
            .set_capacity(&PoolKey::new("agent"), 4, None, t0())
            .unwrap();
        assert_eq!(
            spec_rows(&conn),
            vec![
                ("agent".to_string(), Some(1), Some(4)),
                ("lane:*".to_string(), None, Some(2)),
            ]
        );
        assert!(store.reset_capacity(&PoolKey::new("lane:*"), t0()).unwrap());
        assert!(store.reset_capacity(&PoolKey::new("agent"), t0()).unwrap());
        assert!(!store.reset_capacity(&PoolKey::new("agent"), t0()).unwrap());
        assert_eq!(spec_rows(&conn), vec![("agent".to_string(), Some(1), None)]);
    }

    #[test]
    fn a_stored_capacity_out_of_range_is_a_backend_error() {
        let conn = shared();
        let store = held_and_waited(&conn);
        // The CHECK keeps a capacity in range; drop it to simulate a foreign writer. The
        // columns stay those of the current version, which the store has seen.
        conn.lock()
            .unwrap()
            .execute_batch(
                "DROP TABLE runkon_pool_specs; \
                 CREATE TABLE runkon_pool_specs (key TEXT PRIMARY KEY, \
                 default_capacity INTEGER, override_capacity INTEGER, override_until TEXT, \
                 unlimited INTEGER NOT NULL DEFAULT 0, external INTEGER NOT NULL DEFAULT 0); \
                 INSERT INTO runkon_pool_specs (key, default_capacity, override_capacity) \
                 VALUES ('agent', -1, NULL);",
            )
            .unwrap();
        let msg = message(store.grantable(&PoolKey::new("agent"), t0()));
        assert!(msg.contains("capacity row of agent"), "{msg}");
    }

    #[test]
    fn set_and_reset_capacity_need_a_migrated_store() {
        let store = SqlitePoolStore::open_checked(shared(), specs()).unwrap();
        let msg = message(store.set_capacity(&PoolKey::new("agent"), 3, None, t0()));
        assert!(msg.contains("set_capacity of agent: "), "{msg}");
        let msg = message(store.reset_capacity(&PoolKey::new("agent"), t0()));
        assert!(msg.contains("reset_capacity of agent: "), "{msg}");
    }

    #[test]
    fn open_checked_refuses_a_newer_schema() {
        let conn = newer_database();
        assert!(matches!(
            SqlitePoolStore::open_checked(conn, specs()),
            Err(PoolError::NewerSchema { .. })
        ));
    }

    #[test]
    fn open_checked_with_no_specs_refuses_a_newer_schema() {
        assert!(matches!(
            SqlitePoolStore::open_checked(newer_database(), vec![]),
            Err(PoolError::NewerSchema { .. })
        ));
    }

    #[test]
    fn open_with_bad_specs_creates_no_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pools.db");
        assert!(matches!(
            SqlitePoolStore::open(&path, vec![PoolSpec::new("", 1)]),
            Err(PoolError::InvalidSpec(_))
        ));
        assert!(!path.exists());
    }

    #[test]
    fn open_refuses_a_newer_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pools.db");
        SqlitePoolStore::open(&path, specs())
            .unwrap()
            .migrate()
            .unwrap();
        Connection::open(&path)
            .unwrap()
            .execute(
                "INSERT INTO runkon_pool_schema_versions (version, description, applied_at) \
                 VALUES (?1, 'from a newer build', '2031-01-01T00:00:00.000000Z')",
                [POOL_SCHEMA_VERSION + 1],
            )
            .unwrap();
        assert!(matches!(
            SqlitePoolStore::open(&path, specs()),
            Err(PoolError::NewerSchema { .. })
        ));
    }

    #[test]
    fn migrate_refuses_a_newer_schema_and_changes_nothing() {
        let conn = newer_database();
        // A store opened before a newer build wrote its version row.
        let store = SqlitePoolStore::unchecked(specs(), || Ok(Arc::clone(&conn))).unwrap();
        assert!(matches!(
            store.migrate(),
            Err(PoolError::NewerSchema { .. })
        ));
        assert_eq!(
            version_rows(&conn),
            vec![1, 2, 3, 4, 5, 6, POOL_SCHEMA_VERSION + 1]
        );
    }

    #[test]
    fn stored_times_sort_in_time_order() {
        let t0 = Utc.with_ymd_and_hms(2031, 1, 1, 0, 0, 0).unwrap();
        let times = [
            t0,
            t0 + Duration::microseconds(1),
            t0 + Duration::milliseconds(999),
            t0 + Duration::seconds(1),
            t0 + Duration::days(400),
        ];
        let texts: Vec<String> = times.iter().map(|t| sqlite_time(*t)).collect();
        let mut sorted = texts.clone();
        sorted.sort();
        assert_eq!(texts, sorted);
        assert!(texts.iter().all(|t| t.len() == texts[0].len()));
        for (t, s) in times.iter().zip(&texts) {
            assert_eq!(parse_time(s, "row").unwrap(), *t);
        }
    }

    #[test]
    fn an_unknown_holder_kind_is_a_backend_error() {
        assert!(matches!(
            holder_from("robot", "x".into(), "y".into(), "row"),
            Err(PoolError::Backend { .. })
        ));
    }

    fn t0() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2031, 1, 1, 0, 0, 0).unwrap()
    }

    fn acquire(store: &SqlitePoolStore, run_id: &str) -> Result<Option<Place>, PoolError> {
        store.acquire(
            &PoolKey::new("agent"),
            &Holder::run(run_id, "step"),
            0,
            Duration::seconds(60),
            t0(),
        )
    }

    /// A migrated store on `conn` with a pool of 1: `a` holds the place and `b` waits.
    fn held_and_waited(conn: &Arc<Mutex<Connection>>) -> SqlitePoolStore {
        let store =
            SqlitePoolStore::open_checked(Arc::clone(conn), vec![PoolSpec::new("agent", 1)])
                .unwrap();
        store.migrate().unwrap();
        assert!(acquire(&store, "a").unwrap().is_some());
        assert!(acquire(&store, "b").unwrap().is_none());
        store
    }

    /// A WAL database file in `dir`, migrated, with a pool of 1: `a` holds the place and
    /// `b` waits.
    fn wal_database(dir: &tempfile::TempDir) -> std::path::PathBuf {
        let path = dir.path().join("pools.db");
        let store = SqlitePoolStore::open(&path, vec![]).unwrap();
        held_and_waited(&store.conn);
        path
    }

    /// Another connection to `path` that fails at once when it meets a lock.
    fn impatient(path: &std::path::Path) -> Arc<Mutex<Connection>> {
        let conn = Connection::open(path).unwrap();
        conn.pragma_update(None, "busy_timeout", 0).unwrap();
        Arc::new(Mutex::new(conn))
    }

    #[test]
    fn reading_needs_no_write_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = wal_database(&dir);
        let agent = PoolKey::new("agent");

        let writer = Connection::open(&path).unwrap();
        let tx = immediate(&writer, "test").unwrap();
        tx.execute("DELETE FROM runkon_pool_places", []).unwrap();

        // The control: an open that records specs needs the lock, so it really is held.
        let msg = message(SqlitePoolStore::open_checked(
            impatient(&path),
            vec![PoolSpec::new("agent", 1)],
        ));
        assert!(msg.contains("open_checked: begin transaction"), "{msg}");

        let store = SqlitePoolStore::open_checked(impatient(&path), vec![]).unwrap();
        let status = store.status(t0()).unwrap();
        assert_eq!(status.len(), 1);
        assert_eq!(status[0].size.limit(), Some(1));
        assert_eq!(status[0].places.len(), 1, "the delete isn't committed");
        assert_eq!(status[0].waiters.len(), 1);
        assert!(store.grantable(&agent, t0()).unwrap().is_empty());
        assert_eq!(store.sizes(t0()).unwrap()[0].size.limit(), Some(1));
        assert!(store.schema_version().unwrap().is_current());

        let opened = SqlitePoolStore::open(&path, vec![]).unwrap();
        assert_eq!(opened.status(t0()).unwrap(), status);

        tx.commit().unwrap();
        assert!(store.status(t0()).unwrap()[0].places.is_empty());
        assert_eq!(
            store.grantable(&agent, t0()).unwrap(),
            vec![Holder::run("b", "step")]
        );
    }

    #[test]
    fn a_deferred_transaction_keeps_its_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = wal_database(&dir);
        let agent = PoolKey::new("agent");
        let reader = Connection::open(&path).unwrap();
        let writer = Connection::open(&path).unwrap();

        let tx = deferred(&reader, "test").unwrap();
        assert_eq!(place_count(&tx, "test", &agent).unwrap(), 1);
        writer
            .execute("DELETE FROM runkon_pool_places", [])
            .unwrap();
        assert_eq!(place_count(&tx, "test", &agent).unwrap(), 1);
        tx.commit().unwrap();
        assert_eq!(place_count(&reader, "test", &agent).unwrap(), 0);
    }

    #[test]
    fn status_sees_a_concurrent_move_whole_or_not_at_all() {
        let dir = tempfile::tempdir().unwrap();
        let path = wal_database(&dir);
        let store = SqlitePoolStore::open(&path, vec![]).unwrap();
        let done = AtomicBool::new(false);

        // One place moves between two pools, so every committed state holds exactly one.
        let counts = std::thread::scope(|s| {
            s.spawn(|| {
                let writer = Connection::open(&path).unwrap();
                while !done.load(Ordering::Relaxed) {
                    writer
                        .execute(
                            "UPDATE runkon_pool_places SET pool = \
                             CASE pool WHEN 'agent' THEN 'simulator' ELSE 'agent' END",
                            [],
                        )
                        .unwrap();
                }
            });
            // Nothing here panics, so the writer is always told to stop.
            let counts = (0..500)
                .map(|_| -> Result<usize, PoolError> {
                    let status = store.status(t0())?;
                    Ok(status.iter().map(|p| p.places.len()).sum())
                })
                .collect::<Result<Vec<_>, _>>();
            done.store(true, Ordering::Relaxed);
            counts
        })
        .unwrap();
        assert!(counts.iter().all(|n| *n == 1), "{counts:?}");
    }

    fn message<T: std::fmt::Debug>(result: Result<T, PoolError>) -> String {
        result.unwrap_err().to_string()
    }

    #[test]
    fn a_default_a_later_open_no_longer_lists_stays_in_force() {
        let conn = shared();
        let before = held_and_waited(&conn).status(t0()).unwrap();
        let store =
            SqlitePoolStore::open_checked(conn, vec![PoolSpec::new("simulator", 1)]).unwrap();
        let status = store.status(t0()).unwrap();
        let agent = status.iter().find(|s| s.pool.as_str() == "agent").unwrap();
        assert_eq!(agent.size.limit(), Some(1));
        assert_eq!(agent.size.default(), Some(1));
        assert_eq!(agent.size.live().map(|l| l.places), None);
        assert_eq!(agent.places, before[0].places);
        assert_eq!(agent.waiters, before[0].waiters);
        assert!(
            acquire(&store, "c").unwrap().is_none(),
            "agent is still sized"
        );
    }

    #[test]
    fn a_failed_open_names_the_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing").join("pools.db");
        let msg = message(SqlitePoolStore::open(&path, specs()));
        assert!(msg.contains(&format!("open {}", path.display())), "{msg}");
    }

    #[test]
    fn a_sqlite_error_names_the_operation_and_pool() {
        // Never migrated, so the tables are missing.
        let store = SqlitePoolStore::open_checked(shared(), specs()).unwrap();
        let msg = message(acquire(&store, "a"));
        assert!(msg.contains("acquire in pool agent: "), "{msg}");
        let msg = message(store.reap_expired(t0()));
        assert!(msg.contains("reap_expired: read expired places"), "{msg}");
    }

    #[test]
    fn a_bad_row_is_named_by_pool_and_holder() {
        let conn = shared();
        let store = held_and_waited(&conn);
        conn.lock()
            .unwrap()
            .execute_batch(
                "UPDATE runkon_pool_places SET lease_until = '!'; \
                 UPDATE runkon_pool_waiters SET waiting_since = '!';",
            )
            .unwrap();
        let msg = message(store.reap_expired(t0()));
        assert!(
            msg.contains("place row of run \"a\" in pool agent"),
            "{msg}"
        );
        let msg = message(store.grantable(&PoolKey::new("agent"), t0()));
        assert!(
            msg.contains("waiter row of run \"b\" in pool agent"),
            "{msg}"
        );
    }

    thread_local! {
        /// Statements traced on this thread, so tests running in parallel don't count.
        static STATEMENTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    fn count_statement(_sql: &str) {
        STATEMENTS.set(STATEMENTS.get() + 1);
    }

    /// How many statements one `status` runs with `pools` pools, each with a place and a
    /// waiter.
    fn status_statements(pools: usize) -> usize {
        let conn = shared();
        let specs = vec![PoolSpec::new("merge:*", 1)];
        let store = SqlitePoolStore::open_checked(Arc::clone(&conn), specs).unwrap();
        store.migrate().unwrap();
        let lease = Duration::seconds(60);
        for n in 0..pools {
            let pool = PoolKey::new(format!("merge:{n}"));
            let acquire = |id: &str| {
                store
                    .acquire(&pool, &Holder::run(id, "s"), 0, lease, t0())
                    .unwrap()
            };
            assert!(acquire("a").is_some());
            assert!(acquire("b").is_none());
        }

        STATEMENTS.set(0);
        conn.lock().unwrap().trace(Some(count_statement));
        let status = store.status(t0()).unwrap();
        conn.lock().unwrap().trace(None);
        // SQLite's legacy trace turned the recorder's profile callback off; turn it back on.
        runkon_test_support::sql::record_shared(&conn);

        assert_eq!(status.len(), pools);
        for s in &status {
            assert_eq!((s.places.len(), s.waiters.len()), (1, 1), "{}", s.pool);
        }
        STATEMENTS.get()
    }

    use runkon_test_support::sql::traced;

    /// The statements that look at the schema rather than the rows: a look for a table or
    /// a column, or a read of the schema version.
    fn schema_lookups(sql: &[String]) -> Vec<&str> {
        sql.iter()
            .map(String::as_str)
            .filter(|s| {
                s.contains("sqlite_master")
                    || s.contains("table_info")
                    || s.contains("runkon_pool_schema_versions")
            })
            .collect()
    }

    #[test]
    fn a_second_call_on_an_opened_store_looks_up_no_table_or_column() {
        let conn = shared();
        let store = held_and_waited(&conn);
        store.status(t0()).unwrap();
        let agent = PoolKey::new("agent");
        let (_, sql) = traced(&conn, || {
            store.status(t0()).unwrap();
            store.sizes(t0()).unwrap();
            store.status_and_sizes(t0()).unwrap();
            store.grantable(&agent, t0()).unwrap();
            assert!(acquire(&store, "c").unwrap().is_none());
            assert!(store
                .join(&agent, &process(), 0, Some(Duration::seconds(30)), t0())
                .unwrap());
            store.reap_expired(t0()).unwrap();
            let held = acquire(&store, "a").unwrap().expect("a holds the place");
            assert_eq!(store.release(&held).unwrap(), Fenced::Applied(()));
        });
        assert!(sql.len() > 10, "the statements are traced: {sql:#?}");
        assert_eq!(schema_lookups(&sql), Vec::<&str>::new(), "{sql:#?}");
        assert_eq!(
            wake_counts(&conn),
            vec![1],
            "the release raised the counter"
        );
    }

    #[test]
    fn the_first_read_after_opening_a_migrated_database_looks_up_nothing() {
        let conn = shared();
        held_and_waited(&conn);
        let store = SqlitePoolStore::open_checked(Arc::clone(&conn), vec![]).unwrap();
        let (status, sql) = traced(&conn, || store.status(t0()).unwrap());
        assert_eq!(status[0].waiters.len(), 1);
        assert_eq!(schema_lookups(&sql), Vec::<&str>::new(), "{sql:#?}");
    }

    #[test]
    fn status_and_sizes_runs_one_transaction_that_reads_the_capacities_once() {
        let conn = shared();
        let store = held_and_waited(&conn);
        let ((status, sizes), sql) = traced(&conn, || store.status_and_sizes(t0()).unwrap());
        assert_eq!(status, store.status(t0()).unwrap());
        assert_eq!(sizes, store.sizes(t0()).unwrap());
        let specs = sql.iter().filter(|s| s.contains("runkon_pool_specs"));
        assert_eq!(specs.count(), 1, "{sql:#?}");
        let begins = sql.iter().filter(|s| s.starts_with("BEGIN"));
        assert_eq!(begins.count(), 1, "{sql:#?}");
        assert_eq!(
            sql.len(),
            5,
            "begin, places, waiters, specs, commit: {sql:#?}"
        );
    }

    #[test]
    fn an_unmigrated_version_5_database_reads_as_before() {
        let conn = version_5_database();
        let store = SqlitePoolStore::open_checked(Arc::clone(&conn), vec![]).unwrap();
        let ((status, sizes), sql) = traced(&conn, || store.status_and_sizes(t0()).unwrap());
        // No `lease_until` to look at: the store still looks for it.
        assert!(
            sql.iter()
                .any(|s| s.contains("pragma_table_info('runkon_pool_waiters')")),
            "{sql:#?}"
        );
        assert_eq!(status, store.status(t0()).unwrap());
        assert_eq!(sizes, store.sizes(t0()).unwrap());
        let pools: Vec<_> = status
            .iter()
            .map(|s| (s.pool.as_str(), s.size.limit(), s.places.len()))
            .collect();
        assert_eq!(pools, [("agent", Some(1), 1), ("check", Some(2), 1)]);
        let waiters: Vec<_> = status
            .iter()
            .flat_map(|s| &s.waiters)
            .map(|w| (w.holder.clone(), w.lease_until))
            .collect();
        assert_eq!(
            waiters,
            [
                (Holder::run("b", "step"), None),
                (Holder::queue_item("q2", "merge"), None),
            ]
        );
        let keys: Vec<_> = sizes
            .iter()
            .map(|s| (s.key.as_str(), s.size.limit(), s.size.is_unlimited()))
            .collect();
        assert_eq!(
            keys,
            [
                ("agent", Some(1), false),
                ("check", Some(2), false),
                ("lane:*", Some(4), false),
            ]
        );
        let msg = message(store.join(
            &PoolKey::new("agent"),
            &process(),
            0,
            Some(Duration::seconds(30)),
            t0(),
        ));
        assert!(msg.contains("run SchemaStore::migrate first"), "{msg}");
    }

    #[test]
    fn an_unmigrated_version_1_database_is_sized_by_the_open_specs_as_before() {
        let conn = shared();
        conn.lock().unwrap().execute_batch(V1_DDL).unwrap();
        let store = SqlitePoolStore::open_checked(
            Arc::clone(&conn),
            vec![PoolSpec::new("agent", 1), PoolSpec::new("merge:*", 2)],
        )
        .unwrap();
        assert!(acquire(&store, "a").unwrap().is_some());
        assert!(acquire(&store, "b").unwrap().is_none());
        let ((status, sizes), sql) = traced(&conn, || store.status_and_sizes(t0()).unwrap());
        // No `runkon_pool_specs`: the store still looks for it, and reads no row of it.
        assert!(
            sql.iter().any(|s| s.contains("name = 'runkon_pool_specs'")),
            "{sql:#?}"
        );
        assert!(
            !sql.iter().any(|s| s.contains("FROM runkon_pool_specs")),
            "{sql:#?}"
        );
        assert_eq!(status, store.status(t0()).unwrap());
        assert_eq!(sizes, store.sizes(t0()).unwrap());
        assert_eq!(status.len(), 1, "{status:?}");
        assert_eq!(
            (status[0].size.limit(), status[0].size.default()),
            (Some(1), Some(1))
        );
        assert_eq!(status[0].waiters[0].holder, Holder::run("b", "step"));
        let keys: Vec<_> = sizes
            .iter()
            .map(|s| (s.key.as_str(), s.size.limit()))
            .collect();
        assert_eq!(keys, [("agent", Some(1)), ("merge:*", Some(2))]);
        let msg = message(store.set_capacity(&PoolKey::new("agent"), 3, None, t0()));
        assert!(msg.contains("set_capacity of agent: "), "{msg}");
    }

    #[test]
    fn a_store_notices_a_migration_another_store_made() {
        let conn = version_5_database();
        let first = SqlitePoolStore::open_checked(Arc::clone(&conn), vec![]).unwrap();
        let agent = PoolKey::new("agent");
        let lease = Duration::seconds(30);
        let msg = message(first.join(&agent, &process(), 0, Some(lease), t0()));
        assert!(msg.contains("older than version 6"), "{msg}");

        let second = first
            .reopen(vec![PoolSpec::new("net:*", 0).unlimited()])
            .unwrap();
        second.migrate().unwrap();

        // The first store sees version 6 at its next call, without opening again.
        assert!(first
            .join(&agent, &process(), 0, Some(lease), t0())
            .unwrap());
        let status = first.status(t0()).unwrap();
        let waiter = status[0]
            .waiters
            .iter()
            .find(|w| w.holder == process())
            .expect("the process waits");
        assert_eq!(waiter.lease_until, Some(t0() + lease));
        let net = first
            .sizes(t0())
            .unwrap()
            .into_iter()
            .find(|s| s.key.as_str() == "net:*")
            .expect("the second store's spec");
        assert!(net.size.is_unlimited(), "{net:?}");
        let (_, sql) = traced(&conn, || first.status(t0()).unwrap());
        assert_eq!(schema_lookups(&sql), Vec::<&str>::new(), "{sql:#?}");
    }

    #[test]
    fn a_wake_signal_stops_looking_for_its_table_once_found() {
        use crate::wake::WakeSignal;
        let conn = shared();
        let signal = SqliteWakeSignal::open_checked(Arc::clone(&conn)).unwrap();
        let (count, sql) = traced(&conn, || signal.wake_count().unwrap());
        assert_eq!(count, 0, "no counter yet");
        assert!(
            sql.iter().any(|s| s.contains("sqlite_master")),
            "it looks while the table is missing: {sql:#?}"
        );

        let store = held_and_waited(&conn);
        assert_eq!(signal.wake_count().unwrap(), 0);
        let held = acquire(&store, "a").unwrap().expect("a holds the place");
        assert_eq!(store.release(&held).unwrap(), Fenced::Applied(()));
        let (count, sql) = traced(&conn, || signal.wake_count().unwrap());
        assert_eq!(count, 1);
        assert_eq!(schema_lookups(&sql), Vec::<&str>::new(), "{sql:#?}");
    }

    #[test]
    fn status_runs_the_same_number_of_statements_for_any_number_of_pools() {
        let one = status_statements(1);
        assert!(one > 0, "the statements are traced");
        assert_eq!(status_statements(20), one);
    }

    #[test]
    fn status_groups_places_and_waiters_by_pool_in_order() {
        let specs = vec![PoolSpec::new("agent", 1), PoolSpec::new("merge:*", 3)];
        let store = SqlitePoolStore::open_checked(shared(), specs).unwrap();
        store.migrate().unwrap();
        let gone = PoolKey::new("gone");
        store.set_capacity(&gone, 1, None, t0()).unwrap();

        let run = |id: &str| Holder::run(id, "s");
        let item = |id: &str| Holder::queue_item(id, "p");
        let acquire = |pool: &str, holder: Holder, priority: i64, secs: i64| {
            store
                .acquire(
                    &PoolKey::new(pool),
                    &holder,
                    priority,
                    Duration::seconds(60),
                    t0() + Duration::seconds(secs),
                )
                .unwrap()
                .is_some()
        };
        for (pool, holder) in [
            ("merge:b", run("r3")),
            ("merge:a", run("r2")),
            ("gone", run("g1")),
            ("merge:b", item("q1")),
            ("merge:a", run("r1")),
            ("merge:a", item("z")),
            ("merge:b", run("r0")),
        ] {
            assert!(acquire(pool, holder, 0, 0));
        }
        for (pool, holder, priority, secs) in [
            ("merge:a", run("w1"), 1, 1),
            ("merge:b", run("w2"), 1, 1),
            ("merge:b", item("w3"), 0, 3),
            ("gone", run("g2"), 0, 2),
            ("merge:a", run("w2"), 0, 4),
            ("merge:b", run("w1"), 0, 3),
            ("merge:a", item("w3"), 0, 2),
        ] {
            assert!(!acquire(pool, holder, priority, secs));
        }
        // From here on no stored key or pattern matches `gone`.
        assert!(store.reset_capacity(&gone, t0()).unwrap());

        let status = store.status(t0()).unwrap();
        let listed: Vec<(&str, Vec<Holder>, Vec<Holder>)> = status
            .iter()
            .map(|s| {
                assert!(s.places.iter().all(|p| p.pool == s.pool));
                (
                    s.pool.as_str(),
                    s.places.iter().map(|p| p.holder.clone()).collect(),
                    s.waiters.iter().map(|w| w.holder.clone()).collect(),
                )
            })
            .collect();
        let expected = vec![
            ("agent", vec![], vec![]),
            ("gone", vec![run("g1")], vec![run("g2")]),
            (
                "merge:a",
                vec![item("z"), run("r1"), run("r2")],
                vec![item("w3"), run("w2"), run("w1")],
            ),
            (
                "merge:b",
                vec![item("q1"), run("r0"), run("r3")],
                vec![run("w1"), item("w3"), run("w2")],
            ),
        ];
        assert_eq!(listed, expected);

        let sized: Vec<(Option<u32>, Option<&str>)> = status
            .iter()
            .map(|s| (s.size.limit(), s.sized_by.as_ref().map(PoolKey::as_str)))
            .collect();
        let merge = (Some(3), Some("merge:*"));
        assert_eq!(
            sized,
            [(Some(1), Some("agent")), (Some(0), None), merge, merge]
        );
    }
}
