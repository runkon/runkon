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
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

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

fn db_err(e: rusqlite::Error) -> PoolError {
    PoolError::backend_source("SQLite pool store", e)
}

/// A time as stored: fixed-width UTC text with microseconds, which sorts in time order.
fn sqlite_time(t: DateTime<Utc>) -> String {
    t.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
}

fn parse_time(s: &str) -> Result<DateTime<Utc>, PoolError> {
    DateTime::parse_from_rfc3339(s)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|e| PoolError::backend_source(format!("unreadable stored time {s:?}"), e))
}

fn holder_from(kind: &str, id: String, part: String) -> Result<Holder, PoolError> {
    Holder::from_parts(kind, id, part)
        .ok_or_else(|| PoolError::backend(format!("unknown holder_kind {kind:?} in a pool row")))
}

fn generation_to_sql(generation: u64) -> Result<i64, PoolError> {
    i64::try_from(generation)
        .map_err(|_| PoolError::backend(format!("generation {generation} is out of range")))
}

type PlaceRow = (String, String, String, String, String, i64, String);
type WaiterRow = (String, String, String, i64, String);

fn place_from(row: PlaceRow) -> Result<Place, PoolError> {
    let (pool, kind, id, part, token, generation, lease_until) = row;
    Ok(Place {
        pool: PoolKey::new(pool),
        holder: holder_from(&kind, id, part)?,
        token,
        generation: u64::try_from(generation)
            .map_err(|_| PoolError::backend(format!("negative generation {generation}")))?,
        lease_until: parse_time(&lease_until)?,
    })
}

fn waiter_from(row: WaiterRow) -> Result<Waiter, PoolError> {
    let (kind, id, part, priority, waiting_since) = row;
    Ok(Waiter {
        holder: holder_from(&kind, id, part)?,
        priority,
        waiting_since: parse_time(&waiting_since)?,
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

/// The holder's place in `pool`, if it holds one.
fn place_of(
    conn: &Connection,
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
        .map_err(db_err)?;
    row.map(place_from).transpose()
}

/// `pool`'s places, ordered by holder.
fn places_in(conn: &Connection, pool: &PoolKey) -> Result<Vec<Place>, PoolError> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {PLACE_COLUMNS} FROM runkon_pool_places WHERE pool = ?1 \
             ORDER BY holder_kind, holder_id"
        ))
        .map_err(db_err)?;
    let rows = stmt
        .query_map(params![pool.as_str()], read_place_row)
        .map_err(db_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_err)?;
    rows.into_iter().map(place_from).collect()
}

fn place_count(conn: &Connection, pool: &PoolKey) -> Result<u32, PoolError> {
    let n: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM runkon_pool_places WHERE pool = ?1",
            params![pool.as_str()],
            |r| r.get(0),
        )
        .map_err(db_err)?;
    Ok(u32::try_from(n).unwrap_or(u32::MAX))
}

/// `pool`'s waiters, in grant order.
fn waiters_in(conn: &Connection, pool: &PoolKey) -> Result<Vec<Waiter>, PoolError> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {WAITER_COLUMNS} FROM runkon_pool_waiters WHERE pool = ?1 \
             ORDER BY priority, waiting_since, holder_id, holder_kind"
        ))
        .map_err(db_err)?;
    let rows = stmt
        .query_map(params![pool.as_str()], read_waiter_row)
        .map_err(db_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_err)?;
    let mut waiters = rows
        .into_iter()
        .map(waiter_from)
        .collect::<Result<Vec<_>, _>>()?;
    // The SQL order and the shared comparator agree; sort with the comparator anyway so
    // the two backends can't drift apart.
    waiters.sort_by(spec::grant_order);
    Ok(waiters)
}

/// The highest version recorded in `runkon_pool_schema_versions`, or `None` when the
/// table is missing or empty (the database was never migrated).
fn stored_schema_version(conn: &Connection) -> Result<Option<i64>, PoolError> {
    let has_table: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master \
             WHERE type = 'table' AND name = 'runkon_pool_schema_versions')",
            [],
            |r| r.get(0),
        )
        .map_err(db_err)?;
    if !has_table {
        return Ok(None);
    }
    conn.query_row(
        "SELECT MAX(version) FROM runkon_pool_schema_versions",
        [],
        |r| r.get(0),
    )
    .map_err(db_err)
}

fn schema_versions(conn: &Connection) -> Result<SchemaVersions, PoolError> {
    Ok(SchemaVersions {
        expected: POOL_SCHEMA_VERSION,
        stored: stored_schema_version(conn)?,
    })
}

/// Refuse a database whose pool schema is newer than this build's.
fn refuse_newer_schema(conn: &Connection) -> Result<(), PoolError> {
    let versions = schema_versions(conn)?;
    if versions.is_newer() {
        return Err(newer_schema_error(versions));
    }
    Ok(())
}

/// Start a `BEGIN IMMEDIATE` transaction, which takes SQLite's write lock up front so a
/// read-then-write in one method can't interleave with another connection's.
fn immediate(conn: &Connection) -> Result<Transaction<'_>, PoolError> {
    Transaction::new_unchecked(conn, TransactionBehavior::Immediate).map_err(db_err)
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
        let conn = Connection::open(path).map_err(db_err)?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(db_err)?;
        conn.pragma_update(None, "foreign_keys", true)
            .map_err(db_err)?;
        conn.pragma_update(None, "busy_timeout", 5000)
            .map_err(db_err)?;
        refuse_newer_schema(&conn)?;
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
            refuse_newer_schema(&conn)?;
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

        let conn = self.lock()?;
        let tx = immediate(&conn)?;

        if let Some(place) = place_of(&tx, pool, holder)? {
            tx.commit().map_err(db_err)?;
            return Ok(Some(place));
        }

        let waiters = waiters_in(&tx, pool)?;
        let candidate = waiters
            .iter()
            .find(|w| w.holder.same_as(holder))
            .cloned()
            .unwrap_or_else(|| Waiter {
                holder: holder.clone(),
                priority,
                waiting_since: now,
            });
        let free = capacity.saturating_sub(place_count(&tx, pool)?);

        if spec::may_take(&candidate, &waiters, free) {
            tx.execute(
                "DELETE FROM runkon_pool_waiters \
                 WHERE pool = ?1 AND holder_kind = ?2 AND holder_id = ?3",
                params![pool.as_str(), holder.kind(), holder.id()],
            )
            .map_err(db_err)?;
            let max: i64 = tx
                .query_row(
                    "SELECT COALESCE(MAX(generation), 0) FROM runkon_pool_places WHERE pool = ?1",
                    params![pool.as_str()],
                    |r| r.get(0),
                )
                .map_err(db_err)?;
            let generation = u64::try_from(max)
                .map_err(|_| PoolError::backend(format!("negative generation {max}")))?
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
                    generation_to_sql(generation)?,
                    sqlite_time(lease_until),
                    sqlite_time(now),
                ],
            )
            .map_err(db_err)?;
            tx.commit().map_err(db_err)?;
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
        .map_err(db_err)?;
        tx.commit().map_err(db_err)?;
        Ok(None)
    }

    fn renew(
        &self,
        place: &Place,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Place>, PoolError> {
        let lease_until = spec::lease_until(now, lease)?;
        let conn = self.lock()?;
        let tx = immediate(&conn)?;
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
                    generation_to_sql(place.generation)?,
                ],
            )
            .map_err(db_err)?;
        if changed == 0 {
            return Ok(Fenced::Stale);
        }
        let updated = place_of(&tx, &place.pool, &place.holder)?
            .ok_or_else(|| PoolError::backend("a renewed place vanished inside its transaction"))?;
        tx.commit().map_err(db_err)?;
        Ok(Fenced::Applied(updated))
    }

    fn release(&self, place: &Place) -> Result<Fenced<()>, PoolError> {
        let conn = self.lock()?;
        let tx = immediate(&conn)?;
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
                    generation_to_sql(place.generation)?,
                ],
            )
            .map_err(db_err)?;
        tx.commit().map_err(db_err)?;
        Ok(if changed == 0 {
            Fenced::Stale
        } else {
            Fenced::Applied(())
        })
    }

    fn cancel_wait(&self, pool: &PoolKey, holder: &Holder) -> Result<bool, PoolError> {
        let conn = self.lock()?;
        let tx = immediate(&conn)?;
        let changed = tx
            .execute(
                "DELETE FROM runkon_pool_waiters \
                 WHERE pool = ?1 AND holder_kind = ?2 AND holder_id = ?3",
                params![pool.as_str(), holder.kind(), holder.id()],
            )
            .map_err(db_err)?;
        tx.commit().map_err(db_err)?;
        Ok(changed > 0)
    }

    fn grantable(&self, pool: &PoolKey) -> Result<Vec<Holder>, PoolError> {
        let capacity = self.capacities.capacity_for(pool)?;
        let conn = self.lock()?;
        let tx = immediate(&conn)?;
        let free = capacity.saturating_sub(place_count(&tx, pool)?) as usize;
        let waiters = waiters_in(&tx, pool)?;
        tx.commit().map_err(db_err)?;
        Ok(waiters.into_iter().take(free).map(|w| w.holder).collect())
    }

    fn reap_expired(&self, now: DateTime<Utc>) -> Result<Vec<Place>, PoolError> {
        let now = sqlite_time(spec::truncate(now));
        let conn = self.lock()?;
        let tx = immediate(&conn)?;
        let rows = {
            let mut stmt = tx
                .prepare(&format!(
                    "SELECT {PLACE_COLUMNS} FROM runkon_pool_places WHERE lease_until < ?1 \
                     ORDER BY pool, token"
                ))
                .map_err(db_err)?;
            let rows = stmt
                .query_map(params![now], read_place_row)
                .map_err(db_err)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(db_err)?;
            rows
        };
        let reaped = rows
            .into_iter()
            .map(place_from)
            .collect::<Result<Vec<_>, _>>()?;
        tx.execute(
            "DELETE FROM runkon_pool_places WHERE lease_until < ?1",
            params![now],
        )
        .map_err(db_err)?;
        tx.commit().map_err(db_err)?;
        Ok(reaped)
    }

    fn status(&self) -> Result<Vec<PoolStatus>, PoolError> {
        let conn = self.lock()?;
        let tx = immediate(&conn)?;
        let mut keys: std::collections::BTreeSet<PoolKey> =
            self.capacities.exact_keys().map(|(k, _)| k).collect();
        {
            let mut stmt = tx
                .prepare(
                    "SELECT pool FROM runkon_pool_places \
                     UNION SELECT pool FROM runkon_pool_waiters",
                )
                .map_err(db_err)?;
            let pools = stmt
                .query_map([], |r| r.get::<_, String>(0))
                .map_err(db_err)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(db_err)?;
            keys.extend(pools.into_iter().map(PoolKey::new));
        }
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            out.push(PoolStatus {
                capacity: self.capacities.capacity_for(&key).unwrap_or(0),
                places: places_in(&tx, &key)?,
                waiters: waiters_in(&tx, &key)?,
                pool: key,
            });
        }
        tx.commit().map_err(db_err)?;
        Ok(out)
    }
}

impl SchemaStore for SqlitePoolStore {
    fn schema_version(&self) -> Result<SchemaVersions, PoolError> {
        let conn = self.lock()?;
        schema_versions(&conn)
    }

    /// Refuse a newer schema, then create the tables and record version 1, in one
    /// transaction. Idempotent.
    fn migrate(&self) -> Result<(), PoolError> {
        let conn = self.lock()?;
        let tx = immediate(&conn)?;
        refuse_newer_schema(&tx)?;
        tx.execute_batch(POOL_SCHEMA_DDL).map_err(db_err)?;
        tx.execute(
            "INSERT OR IGNORE INTO runkon_pool_schema_versions (version, description, applied_at) \
             VALUES (?1, ?2, ?3)",
            params![1_i64, "pool tables", sqlite_time(Utc::now())],
        )
        .map_err(db_err)?;
        tx.commit().map_err(db_err)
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
        let conn = conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT version FROM runkon_pool_schema_versions ORDER BY version")
            .unwrap();
        let rows = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<Vec<i64>, _>>()
            .unwrap();
        rows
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
            assert_eq!(parse_time(s).unwrap(), *t);
        }
    }

    #[test]
    fn an_unknown_holder_kind_is_a_backend_error() {
        assert!(matches!(
            holder_from("robot", "x".into(), "y".into()),
            Err(PoolError::Backend { .. })
        ));
    }
}
