//! A SQLite pool store (`sqlite` feature). All of the crate's SQL lives in this module.
//!
//! Each method runs in one `BEGIN IMMEDIATE` transaction, so the capacity count and the
//! insert in `acquire` are atomic across connections and processes, not only across the
//! threads sharing this store's connection. Times are stored as fixed-width UTC text
//! (`YYYY-MM-DDTHH:MM:SS.ffffffZ`), which sorts in time order; nothing reads the
//! database's clock. The tables are described in neutral terms in
//! `docs/storage/pool-tables.md`.

use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, Duration, Utc};
use rusqlite::{
    params, Connection, OptionalExtension, Params, Row, Transaction, TransactionBehavior,
};

use crate::error::PoolError;
use crate::schema::{newer_schema_error, SchemaStore, SchemaVersions, POOL_SCHEMA_VERSION};
use crate::spec::{self, Capacities};
use crate::store::PoolStore;
use crate::types::{Fenced, Holder, Place, PoolKey, PoolSpec, PoolStatus, Waiter};

/// The pool tables and their indexes, as [`SchemaStore::migrate`] creates them.
///
/// The capacity rule (at most `capacity` places per pool) is enforced inside `acquire`,
/// not here: capacity comes from the specs given at open and isn't stored.
pub const POOL_SCHEMA_DDL: &str = "
CREATE TABLE IF NOT EXISTS runkon_pool_places (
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
CREATE INDEX IF NOT EXISTS idx_runkon_pool_places_lease_until
    ON runkon_pool_places (lease_until);

CREATE TABLE IF NOT EXISTS runkon_pool_waiters (
    pool          TEXT    NOT NULL,
    holder_kind   TEXT    NOT NULL CHECK (holder_kind IN ('run', 'queue_item')),
    holder_id     TEXT    NOT NULL,
    holder_part   TEXT    NOT NULL,
    priority      INTEGER NOT NULL,
    waiting_since TEXT    NOT NULL,
    PRIMARY KEY (pool, holder_kind, holder_id)
);
CREATE INDEX IF NOT EXISTS idx_runkon_pool_waiters_grant_order
    ON runkon_pool_waiters (pool, priority, waiting_since);

CREATE TABLE IF NOT EXISTS runkon_pool_schema_versions (
    version     INTEGER PRIMARY KEY,
    description TEXT    NOT NULL,
    applied_at  TEXT    NOT NULL
);
";

const PLACE_COLUMNS: &str =
    "pool, holder_kind, holder_id, holder_part, token, generation, lease_until";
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

type PlaceRow = (String, String, String, String, String, i64, String);
type WaiterRow = (String, String, String, i64, String);

fn place_from(row: PlaceRow) -> Result<Place, PoolError> {
    let (pool, kind, id, part, token, generation, lease_until) = row;
    let at = format!("place row of {kind} {id:?} in pool {pool}");
    Ok(Place {
        holder: holder_from(&kind, id, part, &at)?,
        pool: PoolKey::new(pool),
        token,
        generation: u64::try_from(generation)
            .map_err(|_| PoolError::backend(format!("{at}: negative generation {generation}")))?,
        lease_until: parse_time(&lease_until, &at)?,
    })
}

fn waiter_from(pool: &PoolKey, row: WaiterRow) -> Result<Waiter, PoolError> {
    let (kind, id, part, priority, waiting_since) = row;
    let at = format!("waiter row of {kind} {id:?} in pool {pool}");
    Ok(Waiter {
        holder: holder_from(&kind, id, part, &at)?,
        priority,
        waiting_since: parse_time(&waiting_since, &at)?,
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
    ))
}

fn read_waiter_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<WaiterRow> {
    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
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

/// `pool`'s places, ordered by holder.
fn places_in(conn: &Connection, op: &str, pool: &PoolKey) -> Result<Vec<Place>, PoolError> {
    let rows = query_all(
        conn,
        op,
        "read places",
        &format!(
            "SELECT {PLACE_COLUMNS} FROM runkon_pool_places WHERE pool = ?1 \
             ORDER BY holder_kind, holder_id"
        ),
        params![pool.as_str()],
        read_place_row,
    )?;
    rows.into_iter().map(place_from).collect()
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

/// `pool`'s waiters, in grant order.
fn waiters_in(conn: &Connection, op: &str, pool: &PoolKey) -> Result<Vec<Waiter>, PoolError> {
    let rows = query_all(
        conn,
        op,
        "read waiters",
        &format!(
            "SELECT {WAITER_COLUMNS} FROM runkon_pool_waiters WHERE pool = ?1 \
             ORDER BY priority, waiting_since, holder_id, holder_kind"
        ),
        params![pool.as_str()],
        read_waiter_row,
    )?;
    let mut waiters = rows
        .into_iter()
        .map(|row| waiter_from(pool, row))
        .collect::<Result<Vec<_>, _>>()?;
    // The SQL order and the shared comparator agree; sort with the comparator anyway so
    // the two backends can't drift apart.
    waiters.sort_by(spec::grant_order);
    Ok(waiters)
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

/// Refuse a database whose pool schema is newer than this build's.
fn refuse_newer_schema(conn: &Connection, op: &str) -> Result<(), PoolError> {
    let versions = schema_versions(conn, op)?;
    if versions.is_newer() {
        return Err(newer_schema_error(versions));
    }
    Ok(())
}

/// Start a `BEGIN IMMEDIATE` transaction, which takes SQLite's write lock up front so a
/// read-then-write in one method can't interleave with another connection's.
fn immediate<'c>(conn: &'c Connection, op: &str) -> Result<Transaction<'c>, PoolError> {
    Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
        .map_err(db_err(op, "begin transaction"))
}

/// A [`PoolStore`] on SQLite.
///
/// Open it with [`open`](Self::open) or [`open_checked`](Self::open_checked), which refuse
/// a database whose pool schema is newer than this build's and never migrate, then call
/// [`SchemaStore::migrate`] at startup to create the tables (`runkon_pool_places`,
/// `runkon_pool_waiters`, `runkon_pool_schema_versions`).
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
    capacities: Capacities,
}

impl std::fmt::Debug for SqlitePoolStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlitePoolStore")
            .field("capacities", &self.capacities)
            .finish_non_exhaustive()
    }
}

impl SqlitePoolStore {
    /// Open a SQLite database at `path` (creating the file if needed) with WAL journal
    /// mode, foreign keys on and a 5-second busy timeout, with pools sized by `specs`.
    ///
    /// Errors: [`PoolError::InvalidSpec`] for bad specs, and [`PoolError::NewerSchema`]
    /// when the database's pool schema is newer than this build's. It never migrates: call
    /// [`SchemaStore::migrate`] to create or upgrade the tables.
    pub fn open(path: &std::path::Path, specs: Vec<PoolSpec>) -> Result<Self, PoolError> {
        let capacities = Capacities::new(specs)?;
        let op = format!("open {}", path.display());
        let conn = Connection::open(path).map_err(db_err(&op, "open the database"))?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(db_err(&op, "set journal_mode"))?;
        conn.pragma_update(None, "foreign_keys", true)
            .map_err(db_err(&op, "set foreign_keys"))?;
        conn.pragma_update(None, "busy_timeout", 5000)
            .map_err(db_err(&op, "set busy_timeout"))?;
        refuse_newer_schema(&conn, &op)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            capacities,
        })
    }

    /// Wrap an existing shared connection after checking its pool schema version.
    ///
    /// Errors: [`PoolError::InvalidSpec`] for bad specs, and [`PoolError::NewerSchema`]
    /// when the stored pool schema is newer than this build's [`POOL_SCHEMA_VERSION`]. It
    /// never migrates: an unmigrated database opens as it is, and the host calls
    /// [`SchemaStore::migrate`] at startup.
    pub fn open_checked(
        conn: Arc<Mutex<Connection>>,
        specs: Vec<PoolSpec>,
    ) -> Result<Self, PoolError> {
        let store = Self {
            conn,
            capacities: Capacities::new(specs)?,
        };
        {
            let conn = store.lock()?;
            refuse_newer_schema(&conn, "open_checked")?;
        }
        Ok(store)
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
        let capacity = self.capacities.capacity_for(pool)?;
        let lease_until = spec::lease_until(now, lease)?;
        let now = spec::truncate(now);

        let op = format!("acquire in pool {pool}");
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;

        if let Some(place) = place_of(&tx, &op, pool, holder)? {
            tx.commit().map_err(db_err(&op, "commit"))?;
            return Ok(Some(place));
        }

        let waiters = waiters_in(&tx, &op, pool)?;
        let candidate = waiters
            .iter()
            .find(|w| w.holder.same_as(holder))
            .cloned()
            .unwrap_or_else(|| Waiter {
                holder: holder.clone(),
                priority,
                waiting_since: now,
            });
        let free = capacity.saturating_sub(place_count(&tx, &op, pool)?);

        if spec::may_take(&candidate, &waiters, free) {
            tx.execute(
                "DELETE FROM runkon_pool_waiters \
                 WHERE pool = ?1 AND holder_kind = ?2 AND holder_id = ?3",
                params![pool.as_str(), holder.kind(), holder.id()],
            )
            .map_err(db_err(&op, "remove the waiter"))?;
            let max: i64 = tx
                .query_row(
                    "SELECT COALESCE(MAX(generation), 0) FROM runkon_pool_places WHERE pool = ?1",
                    params![pool.as_str()],
                    |r| r.get(0),
                )
                .map_err(db_err(&op, "read the highest generation"))?;
            let generation = u64::try_from(max)
                .map_err(|_| PoolError::backend(format!("{op}: negative generation {max}")))?
                + 1;
            let place = Place {
                pool: pool.clone(),
                holder: holder.clone(),
                token: ulid::Ulid::new().to_string(),
                generation,
                lease_until,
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
                    generation_to_sql(generation, &op)?,
                    sqlite_time(lease_until),
                    sqlite_time(now),
                ],
            )
            .map_err(db_err(&op, "insert the place"))?;
            tx.commit().map_err(db_err(&op, "commit"))?;
            return Ok(Some(place));
        }

        // INSERT OR IGNORE keeps an existing waiter row (its priority and waiting_since).
        tx.execute(
            "INSERT OR IGNORE INTO runkon_pool_waiters \
             (pool, holder_kind, holder_id, holder_part, priority, waiting_since) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                pool.as_str(),
                holder.kind(),
                holder.id(),
                holder.part(),
                priority,
                sqlite_time(now),
            ],
        )
        .map_err(db_err(&op, "join the waiters"))?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(None)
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
        now: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        self.capacities.capacity_for(pool)?;
        let now = spec::truncate(now);
        let op = format!("join in pool {pool}");
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        if place_of(&tx, &op, pool, holder)?.is_some() {
            tx.commit().map_err(db_err(&op, "commit"))?;
            return Ok(false);
        }
        // INSERT OR IGNORE keeps an existing waiter row (its priority and waiting_since).
        let added = tx
            .execute(
                "INSERT OR IGNORE INTO runkon_pool_waiters \
                 (pool, holder_kind, holder_id, holder_part, priority, waiting_since) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    pool.as_str(),
                    holder.kind(),
                    holder.id(),
                    holder.part(),
                    priority,
                    sqlite_time(now),
                ],
            )
            .map_err(db_err(&op, "join the waiters"))?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(added > 0)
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
        let max: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(generation), 0) FROM runkon_pool_places WHERE pool = ?1",
                params![place.pool.as_str()],
                |r| r.get(0),
            )
            .map_err(db_err(&op, "read the highest generation"))?;
        let generation = u64::try_from(max)
            .map_err(|_| PoolError::backend(format!("{op}: negative generation {max}")))?
            + 1;
        let moved = Place {
            pool: place.pool.clone(),
            holder: to.clone(),
            token: ulid::Ulid::new().to_string(),
            generation,
            lease_until,
        };
        tx.execute(
            "DELETE FROM runkon_pool_waiters \
             WHERE pool = ?1 AND holder_kind = ?2 AND holder_id = ?3",
            params![place.pool.as_str(), to.kind(), to.id()],
        )
        .map_err(db_err(&op, "remove the new holder's waiter row"))?;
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
                    sqlite_time(spec::truncate(now)),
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
        _now: DateTime<Utc>,
    ) -> Result<bool, PoolError> {
        self.capacities.capacity_for(pool)?;
        let op = format!("set_priority in pool {pool}");
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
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

    fn grantable(&self, pool: &PoolKey) -> Result<Vec<Holder>, PoolError> {
        let capacity = self.capacities.capacity_for(pool)?;
        let op = format!("grantable in pool {pool}");
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let free = capacity.saturating_sub(place_count(&tx, &op, pool)?) as usize;
        let waiters = waiters_in(&tx, &op, pool)?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(waiters.into_iter().take(free).map(|w| w.holder).collect())
    }

    fn reap_expired(&self, now: DateTime<Utc>) -> Result<Vec<Place>, PoolError> {
        let now = sqlite_time(spec::truncate(now));
        let op = "reap_expired";
        let conn = self.lock()?;
        let tx = immediate(&conn, op)?;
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
        let reaped = rows
            .into_iter()
            .map(place_from)
            .collect::<Result<Vec<_>, _>>()?;
        tx.execute(
            "DELETE FROM runkon_pool_places WHERE lease_until < ?1",
            params![now],
        )
        .map_err(db_err(op, "delete expired places"))?;
        tx.commit().map_err(db_err(op, "commit"))?;
        Ok(reaped)
    }

    fn status(&self) -> Result<Vec<PoolStatus>, PoolError> {
        let op = "status";
        let conn = self.lock()?;
        let tx = immediate(&conn, op)?;
        let stored = query_all(
            &tx,
            op,
            "list pools",
            "SELECT pool FROM runkon_pool_places UNION SELECT pool FROM runkon_pool_waiters",
            [],
            |r| r.get::<_, String>(0),
        )?;
        let out = self
            .capacities
            .statuses(stored.into_iter().map(PoolKey::new), |key| {
                let op = format!("status of pool {key}");
                Ok((places_in(&tx, &op, key)?, waiters_in(&tx, &op, key)?))
            })?;
        tx.commit().map_err(db_err(op, "commit"))?;
        Ok(out)
    }
}

impl SchemaStore for SqlitePoolStore {
    fn schema_version(&self) -> Result<SchemaVersions, PoolError> {
        let conn = self.lock()?;
        schema_versions(&conn, "schema_version")
    }

    /// Refuse a newer schema, then create the tables and record version 1, in one
    /// transaction. Idempotent.
    fn migrate(&self) -> Result<(), PoolError> {
        let op = "migrate";
        let conn = self.lock()?;
        let tx = immediate(&conn, op)?;
        refuse_newer_schema(&tx, op)?;
        tx.execute_batch(POOL_SCHEMA_DDL)
            .map_err(db_err(op, "create the tables"))?;
        tx.execute(
            "INSERT OR IGNORE INTO runkon_pool_schema_versions (version, description, applied_at) \
             VALUES (?1, ?2, ?3)",
            params![1_i64, "pool tables", sqlite_time(Utc::now())],
        )
        .map_err(db_err(op, "record the schema version"))?;
        tx.commit().map_err(db_err(op, "commit"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn specs() -> Vec<PoolSpec> {
        vec![PoolSpec::new("agent", 2)]
    }

    fn shared() -> Arc<Mutex<Connection>> {
        Arc::new(Mutex::new(Connection::open_in_memory().unwrap()))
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
        assert_eq!(table_count(&conn), 3);
        assert_eq!(version_rows(&conn), vec![POOL_SCHEMA_VERSION]);
        assert!(store.schema_version().unwrap().is_current());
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
        let store = SqlitePoolStore {
            conn: Arc::clone(&conn),
            capacities: Capacities::new(specs()).unwrap(),
        };
        assert!(matches!(
            store.migrate(),
            Err(PoolError::NewerSchema { .. })
        ));
        assert_eq!(
            version_rows(&conn),
            vec![POOL_SCHEMA_VERSION, POOL_SCHEMA_VERSION + 1]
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

    fn message<T: std::fmt::Debug>(result: Result<T, PoolError>) -> String {
        result.unwrap_err().to_string()
    }

    #[test]
    fn a_stored_pool_that_no_spec_matches_is_listed_with_capacity_0() {
        let conn = shared();
        let before = held_and_waited(&conn).status().unwrap();
        let store =
            SqlitePoolStore::open_checked(conn, vec![PoolSpec::new("simulator", 1)]).unwrap();
        let status = store.status().unwrap();
        let agent = status.iter().find(|s| s.pool.as_str() == "agent").unwrap();
        assert_eq!(agent.capacity, 0);
        assert_eq!(agent.places, before[0].places);
        assert_eq!(agent.waiters, before[0].waiters);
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
        let msg = message(store.grantable(&PoolKey::new("agent")));
        assert!(
            msg.contains("waiter row of run \"b\" in pool agent"),
            "{msg}"
        );
    }
}
