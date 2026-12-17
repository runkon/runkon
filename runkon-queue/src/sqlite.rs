//! A SQLite queue store (`sqlite` feature). All of the crate's SQL lives in this module.
//!
//! Each method runs in one `BEGIN IMMEDIATE` transaction: it reads the whole item, applies
//! the crate's own rules ([`claim_on`](crate::claim_on), [`end_claim_on`](crate::end_claim_on),
//! [`expire_claim_on`](crate::expire_claim_on) and the fenced update), and writes the item
//! back. So each method is atomic across connections and processes, not only across the
//! threads sharing this store's connection, and its semantics can't drift from the
//! in-memory store's. Times are stored as fixed-width UTC text
//! (`YYYY-MM-DDTHH:MM:SS.ffffffZ`), which sorts in time order; nothing reads the
//! database's clock. The tables are described in neutral terms in
//! `docs/storage/queue-tables.md`.

use std::str::FromStr;
use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, Duration, Utc};
use rusqlite::{
    params, Connection, OptionalExtension, Params, Row, Transaction, TransactionBehavior,
};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::after::After;
use crate::claim::{
    self, holds_claim, Attempt, AttemptEnd, Claim, ClaimEnd, ClaimEnded, Claimant, ClaimantKind,
    Claimed,
};
use crate::error::QueueError;
use crate::item::{truncate, ItemId, NewItem, StoredItem};
use crate::park::Park;
use crate::schema::{newer_schema_error, SchemaStore, SchemaVersions, QUEUE_SCHEMA_VERSION};
use crate::state::PhaseState;
use crate::store::QueueStore;
use crate::Fenced;

/// The queue tables and their indexes, as [`SchemaStore::migrate`] creates them.
///
/// The child tables (`runkon_queue_parks`, `runkon_queue_after`, `runkon_queue_claims`,
/// `runkon_queue_attempts`) declare `ON DELETE CASCADE`, but the store deletes their rows
/// itself, so it is correct on a shared connection with `foreign_keys` off.
/// `runkon_queue_after.after_item_id` is deliberately not a foreign key: the other item may
/// be removed, which ends the hold ([`AfterEnd::OtherLeft`](crate::AfterEnd::OtherLeft)).
pub const QUEUE_SCHEMA_DDL: &str = "
CREATE TABLE IF NOT EXISTS runkon_queue_items (
    id               TEXT    NOT NULL PRIMARY KEY,
    position         INTEGER NOT NULL,
    payload          TEXT    NOT NULL,
    phases           TEXT    NOT NULL,
    phase_state      TEXT    NOT NULL CHECK (phase_state IN ('pending', 'in_phase', 'done')),
    phase_name       TEXT,
    phase            TEXT    NOT NULL,
    depends_on       TEXT    NOT NULL,
    max_attempts     INTEGER NOT NULL CHECK (max_attempts >= 1),
    claim_generation INTEGER NOT NULL,
    revision         INTEGER NOT NULL,
    created_at       TEXT    NOT NULL,
    updated_at       TEXT    NOT NULL,
    CHECK ((phase_state = 'in_phase') = (phase_name IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS idx_runkon_queue_items_order
    ON runkon_queue_items (position, id);

CREATE TABLE IF NOT EXISTS runkon_queue_parks (
    item_id     TEXT NOT NULL PRIMARY KEY
                REFERENCES runkon_queue_items (id) ON DELETE CASCADE,
    reason_kind TEXT NOT NULL,
    reason      TEXT NOT NULL,
    options     TEXT NOT NULL,
    since       TEXT NOT NULL,
    being_fixed TEXT
);

CREATE TABLE IF NOT EXISTS runkon_queue_after (
    item_id       TEXT NOT NULL PRIMARY KEY
                  REFERENCES runkon_queue_items (id) ON DELETE CASCADE,
    after_item_id TEXT NOT NULL,
    then_option   TEXT,
    since         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_runkon_queue_after_after_item_id
    ON runkon_queue_after (after_item_id);

CREATE TABLE IF NOT EXISTS runkon_queue_claims (
    item_id       TEXT    NOT NULL PRIMARY KEY
                  REFERENCES runkon_queue_items (id) ON DELETE CASCADE,
    claimant_kind TEXT    NOT NULL CHECK (claimant_kind IN ('person', 'agent')),
    claimant_id   TEXT    NOT NULL,
    token         TEXT    NOT NULL UNIQUE,
    generation    INTEGER NOT NULL,
    lease_until   TEXT    NOT NULL,
    since         TEXT    NOT NULL,
    run_id        TEXT
);
CREATE INDEX IF NOT EXISTS idx_runkon_queue_claims_lease_until
    ON runkon_queue_claims (lease_until);

CREATE TABLE IF NOT EXISTS runkon_queue_attempts (
    item_id       TEXT    NOT NULL
                  REFERENCES runkon_queue_items (id) ON DELETE CASCADE,
    ordinal       INTEGER NOT NULL,
    claimant_kind TEXT    NOT NULL CHECK (claimant_kind IN ('person', 'agent')),
    claimant_id   TEXT    NOT NULL,
    run_id        TEXT,
    started       TEXT    NOT NULL,
    ended         TEXT    NOT NULL,
    end_kind      TEXT    NOT NULL CHECK (end_kind IN ('failed', 'expired')),
    why           TEXT,
    PRIMARY KEY (item_id, ordinal),
    CHECK ((end_kind = 'failed') = (why IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS runkon_queue_schema_versions (
    version     INTEGER PRIMARY KEY,
    description TEXT    NOT NULL,
    applied_at  TEXT    NOT NULL
);
";

const ITEM_COLUMNS: &str = "id, position, payload, phases, phase, depends_on, max_attempts, \
     claim_generation, revision, created_at, updated_at";

/// The child tables, each keyed by `item_id`, in the order their rows are deleted.
const CHILD_TABLES: [&str; 4] = [
    "runkon_queue_parks",
    "runkon_queue_after",
    "runkon_queue_claims",
    "runkon_queue_attempts",
];

/// Wrap a SQLite error, saying which operation (`op`, with its item where there is one)
/// and which step of it failed.
fn db_err<'a>(op: &'a str, step: &'a str) -> impl FnOnce(rusqlite::Error) -> QueueError + 'a {
    move |e| QueueError::backend_source(format!("SQLite queue store: {op}: {step}"), e)
}

/// A time as stored: fixed-width UTC text with microseconds, which sorts in time order.
fn sqlite_time(t: DateTime<Utc>) -> String {
    t.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
}

/// Parse a stored time; `at` says which row and column it was read from.
fn parse_time(s: &str, at: &str) -> Result<DateTime<Utc>, QueueError> {
    DateTime::parse_from_rfc3339(s)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|e| QueueError::backend_source(format!("{at}: unreadable stored time {s:?}"), e))
}

/// A value as stored in a JSON-text column.
fn to_json<T: Serialize + ?Sized>(value: &T, op: &str, what: &str) -> Result<String, QueueError> {
    serde_json::to_string(value).map_err(|e| {
        QueueError::backend_source(format!("SQLite queue store: {op}: encode {what}"), e)
    })
}

/// Read a JSON-text column; `at` says which row and column.
fn from_json<T: DeserializeOwned>(text: &str, at: &str) -> Result<T, QueueError> {
    serde_json::from_str(text)
        .map_err(|e| QueueError::backend_source(format!("{at}: unreadable JSON"), e))
}

/// A `u64` as stored (`INTEGER` is a signed 64-bit integer).
fn u64_to_sql(n: u64, op: &str, what: &str) -> Result<i64, QueueError> {
    i64::try_from(n).map_err(|_| {
        QueueError::backend(format!(
            "SQLite queue store: {op}: {what} {n} is out of range"
        ))
    })
}

fn u64_from_sql(n: i64, at: &str) -> Result<u64, QueueError> {
    u64::try_from(n).map_err(|_| QueueError::backend(format!("{at}: negative value {n}")))
}

fn u32_from_sql(n: i64, at: &str) -> Result<u32, QueueError> {
    u32::try_from(n).map_err(|_| QueueError::backend(format!("{at}: value {n} is out of range")))
}

fn kind_text(kind: ClaimantKind) -> &'static str {
    match kind {
        ClaimantKind::Person => "person",
        ClaimantKind::Agent => "agent",
    }
}

fn claimant_from(kind: &str, id: String, at: &str) -> Result<Claimant, QueueError> {
    let kind = match kind {
        "person" => ClaimantKind::Person,
        "agent" => ClaimantKind::Agent,
        other => {
            return Err(QueueError::backend(format!(
                "{at}: unknown claimant_kind {other:?}"
            )))
        }
    };
    Ok(Claimant { kind, id })
}

fn item_id_from(s: &str, at: &str) -> Result<ItemId, QueueError> {
    ItemId::from_str(s).map_err(|_| QueueError::backend(format!("{at}: unreadable item id {s:?}")))
}

/// The `phase_state` and `phase_name` columns, written from the item's [`PhaseState`].
fn phase_columns(phase: &PhaseState) -> (&'static str, Option<&str>) {
    match phase {
        PhaseState::Pending => ("pending", None),
        PhaseState::InPhase { name, .. } => ("in_phase", Some(name.as_str())),
        PhaseState::Done { .. } => ("done", None),
    }
}

/// The serde tag of a park reason (`failed`, `needs_person`, …), for `reason_kind`.
fn reason_kind(reason: &serde_json::Value, op: &str) -> Result<String, QueueError> {
    reason
        .get("reason")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| {
            QueueError::backend(format!(
                "SQLite queue store: {op}: a park reason has no `reason` tag"
            ))
        })
}

/// Every row `sql` returns, read with `map`.
fn query_all<T>(
    conn: &Connection,
    op: &str,
    step: &str,
    sql: &str,
    params: impl Params,
    map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>, QueueError> {
    let mut stmt = conn.prepare(sql).map_err(db_err(op, step))?;
    let rows = stmt
        .query_map(params, map)
        .map_err(db_err(op, step))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_err(op, step))?;
    Ok(rows)
}

/// One `runkon_queue_items` row, as read.
struct ItemRow {
    id: String,
    position: i64,
    payload: String,
    phases: String,
    phase: String,
    depends_on: String,
    max_attempts: i64,
    claim_generation: i64,
    revision: i64,
    created_at: String,
    updated_at: String,
}

fn read_item_row(r: &Row<'_>) -> rusqlite::Result<ItemRow> {
    Ok(ItemRow {
        id: r.get(0)?,
        position: r.get(1)?,
        payload: r.get(2)?,
        phases: r.get(3)?,
        phase: r.get(4)?,
        depends_on: r.get(5)?,
        max_attempts: r.get(6)?,
        claim_generation: r.get(7)?,
        revision: r.get(8)?,
        created_at: r.get(9)?,
        updated_at: r.get(10)?,
    })
}

type ParkRow = (String, String, String, Option<String>);
type AfterRow = (String, Option<String>, String);
type ClaimRow = (String, String, String, i64, String, String, Option<String>);
type AttemptRow = (
    String,
    String,
    Option<String>,
    String,
    String,
    String,
    Option<String>,
);

fn park_from(row: ParkRow, at: &str) -> Result<Park, QueueError> {
    let (reason, options, since, being_fixed) = row;
    Ok(Park {
        reason: from_json(&reason, &format!("{at}: reason"))?,
        options: from_json(&options, &format!("{at}: options"))?,
        since: parse_time(&since, &format!("{at}: since"))?,
        being_fixed: being_fixed
            .map(|text| from_json(&text, &format!("{at}: being_fixed")))
            .transpose()?,
    })
}

fn after_from(row: AfterRow, at: &str) -> Result<After, QueueError> {
    let (after_item_id, then_option, since) = row;
    Ok(After {
        item: item_id_from(&after_item_id, &format!("{at}: after_item_id"))?,
        then: then_option
            .map(|text| from_json(&text, &format!("{at}: then_option")))
            .transpose()?,
        since: parse_time(&since, &format!("{at}: since"))?,
    })
}

fn claim_from(item: ItemId, row: ClaimRow, at: &str) -> Result<Claim, QueueError> {
    let (kind, claimant_id, token, generation, lease_until, since, run_id) = row;
    Ok(Claim {
        item,
        claimant: claimant_from(&kind, claimant_id, at)?,
        token,
        generation: u64_from_sql(generation, &format!("{at}: generation"))?,
        lease_until: parse_time(&lease_until, &format!("{at}: lease_until"))?,
        since: parse_time(&since, &format!("{at}: since"))?,
        run_id,
    })
}

fn attempt_from(row: AttemptRow, at: &str) -> Result<Attempt, QueueError> {
    let (kind, claimant_id, run_id, started, ended, end_kind, why) = row;
    let end = match (end_kind.as_str(), why) {
        ("failed", Some(why)) => AttemptEnd::Failed { why },
        ("expired", None) => AttemptEnd::Expired,
        (other, _) => {
            return Err(QueueError::backend(format!(
                "{at}: end_kind {other:?} doesn't match its why column"
            )))
        }
    };
    Ok(Attempt {
        claimant: claimant_from(&kind, claimant_id, at)?,
        run_id,
        started: parse_time(&started, &format!("{at}: started"))?,
        ended: parse_time(&ended, &format!("{at}: ended"))?,
        end,
    })
}

/// The item an items row describes, with its child rows.
fn item_from(conn: &Connection, op: &str, row: ItemRow) -> Result<StoredItem, QueueError> {
    let at = format!("SQLite queue store: {op}: items row of item {}", row.id);
    let id = item_id_from(&row.id, &at)?;
    let key = row.id;

    let park: Option<ParkRow> = conn
        .query_row(
            "SELECT reason, options, since, being_fixed FROM runkon_queue_parks \
             WHERE item_id = ?1",
            params![key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(db_err(op, "read the park"))?;
    let park = park
        .map(|p| {
            park_from(
                p,
                &format!("SQLite queue store: {op}: park row of item {key}"),
            )
        })
        .transpose()?;

    let after: Option<AfterRow> = conn
        .query_row(
            "SELECT after_item_id, then_option, since FROM runkon_queue_after \
             WHERE item_id = ?1",
            params![key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(db_err(op, "read the after hold"))?;
    let after = after
        .map(|a| {
            after_from(
                a,
                &format!("SQLite queue store: {op}: after row of item {key}"),
            )
        })
        .transpose()?;

    let claim: Option<ClaimRow> = conn
        .query_row(
            "SELECT claimant_kind, claimant_id, token, generation, lease_until, since, run_id \
             FROM runkon_queue_claims WHERE item_id = ?1",
            params![key],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            },
        )
        .optional()
        .map_err(db_err(op, "read the claim"))?;
    let claim = claim
        .map(|c| {
            claim_from(
                id,
                c,
                &format!("SQLite queue store: {op}: claim row of item {key}"),
            )
        })
        .transpose()?;

    let attempt_rows: Vec<(i64, AttemptRow)> = query_all(
        conn,
        op,
        "read the attempts",
        "SELECT ordinal, claimant_kind, claimant_id, run_id, started, ended, end_kind, why \
         FROM runkon_queue_attempts WHERE item_id = ?1 ORDER BY ordinal",
        params![key],
        |r| {
            Ok((
                r.get(0)?,
                (
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                ),
            ))
        },
    )?;
    let attempts = attempt_rows
        .into_iter()
        .map(|(ordinal, a)| {
            attempt_from(
                a,
                &format!("SQLite queue store: {op}: attempt row {ordinal} of item {key}"),
            )
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(StoredItem {
        id,
        position: row.position,
        payload: from_json(&row.payload, &format!("{at}: payload"))?,
        phases: from_json(&row.phases, &format!("{at}: phases"))?,
        phase: from_json(&row.phase, &format!("{at}: phase"))?,
        depends_on: from_json(&row.depends_on, &format!("{at}: depends_on"))?,
        after,
        park,
        claim,
        attempts,
        max_attempts: u32_from_sql(row.max_attempts, &format!("{at}: max_attempts"))?,
        claim_generation: u64_from_sql(row.claim_generation, &format!("{at}: claim_generation"))?,
        revision: u64_from_sql(row.revision, &format!("{at}: revision"))?,
        created_at: parse_time(&row.created_at, &format!("{at}: created_at"))?,
        updated_at: parse_time(&row.updated_at, &format!("{at}: updated_at"))?,
    })
}

/// The item with `id`, or `None`.
fn load_item(conn: &Connection, op: &str, id: &ItemId) -> Result<Option<StoredItem>, QueueError> {
    let row = conn
        .query_row(
            &format!("SELECT {ITEM_COLUMNS} FROM runkon_queue_items WHERE id = ?1"),
            params![id.to_string()],
            read_item_row,
        )
        .optional()
        .map_err(db_err(op, "read the item"))?;
    row.map(|row| item_from(conn, op, row)).transpose()
}

/// Delete the item's child rows (park, after, claim and attempts).
fn delete_children(conn: &Connection, op: &str, key: &str) -> Result<(), QueueError> {
    for table in CHILD_TABLES {
        conn.execute(
            &format!("DELETE FROM {table} WHERE item_id = ?1"),
            params![key],
        )
        .map_err(db_err(op, "delete the item's child rows"))?;
    }
    Ok(())
}

/// Write `item`: upsert its items row, then replace its child rows.
fn save_item(conn: &Connection, op: &str, item: &StoredItem) -> Result<(), QueueError> {
    let key = item.id.to_string();
    let (phase_state, phase_name) = phase_columns(&item.phase);
    conn.execute(
        "INSERT INTO runkon_queue_items \
         (id, position, payload, phases, phase_state, phase_name, phase, depends_on, \
          max_attempts, claim_generation, revision, created_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13) \
         ON CONFLICT (id) DO UPDATE SET \
           position = excluded.position, payload = excluded.payload, \
           phases = excluded.phases, phase_state = excluded.phase_state, \
           phase_name = excluded.phase_name, phase = excluded.phase, \
           depends_on = excluded.depends_on, max_attempts = excluded.max_attempts, \
           claim_generation = excluded.claim_generation, revision = excluded.revision, \
           created_at = excluded.created_at, updated_at = excluded.updated_at",
        params![
            key,
            item.position,
            to_json(&item.payload, op, "the payload")?,
            to_json(&item.phases, op, "the phase plan")?,
            phase_state,
            phase_name,
            to_json(&item.phase, op, "the phase state")?,
            to_json(&item.depends_on, op, "the dependencies")?,
            i64::from(item.max_attempts),
            u64_to_sql(item.claim_generation, op, "claim_generation")?,
            u64_to_sql(item.revision, op, "revision")?,
            sqlite_time(item.created_at),
            sqlite_time(item.updated_at),
        ],
    )
    .map_err(db_err(op, "write the item"))?;

    delete_children(conn, op, &key)?;

    if let Some(park) = &item.park {
        let reason = serde_json::to_value(&park.reason).map_err(|e| {
            QueueError::backend_source(
                format!("SQLite queue store: {op}: encode the park reason"),
                e,
            )
        })?;
        conn.execute(
            "INSERT INTO runkon_queue_parks \
             (item_id, reason_kind, reason, options, since, being_fixed) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                key,
                reason_kind(&reason, op)?,
                to_json(&reason, op, "the park reason")?,
                to_json(&park.options, op, "the retry options")?,
                sqlite_time(park.since),
                park.being_fixed
                    .as_ref()
                    .map(|b| to_json(b, op, "the being-fixed mark"))
                    .transpose()?,
            ],
        )
        .map_err(db_err(op, "write the park"))?;
    }

    if let Some(after) = &item.after {
        conn.execute(
            "INSERT INTO runkon_queue_after (item_id, after_item_id, then_option, since) \
             VALUES (?1, ?2, ?3, ?4)",
            params![
                key,
                after.item.to_string(),
                after
                    .then
                    .as_ref()
                    .map(|t| to_json(t, op, "the after hold's option"))
                    .transpose()?,
                sqlite_time(after.since),
            ],
        )
        .map_err(db_err(op, "write the after hold"))?;
    }

    if let Some(claim) = &item.claim {
        conn.execute(
            "INSERT INTO runkon_queue_claims \
             (item_id, claimant_kind, claimant_id, token, generation, lease_until, since, run_id) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                key,
                kind_text(claim.claimant.kind),
                claim.claimant.id,
                claim.token,
                u64_to_sql(claim.generation, op, "the claim's generation")?,
                sqlite_time(claim.lease_until),
                sqlite_time(claim.since),
                claim.run_id,
            ],
        )
        .map_err(db_err(op, "write the claim"))?;
    }

    for (ordinal, attempt) in item.attempts.iter().enumerate() {
        let (end_kind, why) = match &attempt.end {
            AttemptEnd::Failed { why } => ("failed", Some(why.as_str())),
            AttemptEnd::Expired => ("expired", None),
        };
        let ordinal = i64::try_from(ordinal).map_err(|_| {
            QueueError::backend(format!(
                "SQLite queue store: {op}: attempt ordinal {ordinal} is out of range"
            ))
        })?;
        conn.execute(
            "INSERT INTO runkon_queue_attempts \
             (item_id, ordinal, claimant_kind, claimant_id, run_id, started, ended, end_kind, why) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                key,
                ordinal,
                kind_text(attempt.claimant.kind),
                attempt.claimant.id,
                attempt.run_id,
                sqlite_time(attempt.started),
                sqlite_time(attempt.ended),
                end_kind,
                why,
            ],
        )
        .map_err(db_err(op, "write an attempt"))?;
    }
    Ok(())
}

/// The highest version recorded in `runkon_queue_schema_versions`, or `None` when the
/// table is missing or empty (the database was never migrated).
fn stored_schema_version(conn: &Connection, op: &str) -> Result<Option<i64>, QueueError> {
    let has_table: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master \
             WHERE type = 'table' AND name = 'runkon_queue_schema_versions')",
            [],
            |r| r.get(0),
        )
        .map_err(db_err(op, "look for the schema version table"))?;
    if !has_table {
        return Ok(None);
    }
    conn.query_row(
        "SELECT MAX(version) FROM runkon_queue_schema_versions",
        [],
        |r| r.get(0),
    )
    .map_err(db_err(op, "read the schema version"))
}

fn schema_versions(conn: &Connection, op: &str) -> Result<SchemaVersions, QueueError> {
    Ok(SchemaVersions {
        expected: QUEUE_SCHEMA_VERSION,
        stored: stored_schema_version(conn, op)?,
    })
}

/// Refuse a database whose queue schema is newer than this build's.
fn refuse_newer_schema(conn: &Connection, op: &str) -> Result<(), QueueError> {
    let versions = schema_versions(conn, op)?;
    if versions.is_newer() {
        return Err(newer_schema_error(versions));
    }
    Ok(())
}

/// Start a `BEGIN IMMEDIATE` transaction, which takes SQLite's write lock up front so a
/// read-then-write in one method can't interleave with another connection's.
fn immediate<'c>(conn: &'c Connection, op: &str) -> Result<Transaction<'c>, QueueError> {
    Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
        .map_err(db_err(op, "begin transaction"))
}

/// Start a read transaction, so an item and its child rows are read from one snapshot.
fn deferred<'c>(conn: &'c Connection, op: &str) -> Result<Transaction<'c>, QueueError> {
    Transaction::new_unchecked(conn, TransactionBehavior::Deferred)
        .map_err(db_err(op, "begin transaction"))
}

/// A [`QueueStore`] on SQLite.
///
/// Open it with [`open`](Self::open) or [`open_checked`](Self::open_checked), which refuse
/// a database whose queue schema is newer than this build's and never migrate, then call
/// [`SchemaStore::migrate`] at startup to create the tables (`runkon_queue_items`,
/// `runkon_queue_parks`, `runkon_queue_after`, `runkon_queue_claims`,
/// `runkon_queue_attempts`, `runkon_queue_schema_versions`).
///
/// A host that keeps the queue, pool and workflow stores in one SQLite file can open each
/// on one shared `Arc<Mutex<Connection>>`; no method joins a transaction of another store.
///
/// ```rust,no_run
/// use runkon_queue::{SchemaStore, SqliteQueueStore};
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let store = SqliteQueueStore::open(std::path::Path::new("queue.db"))?;
/// store.migrate()?;
/// # Ok(())
/// # }
/// ```
pub struct SqliteQueueStore {
    conn: Arc<Mutex<Connection>>,
}

impl std::fmt::Debug for SqliteQueueStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteQueueStore").finish_non_exhaustive()
    }
}

impl SqliteQueueStore {
    /// Open a SQLite database at `path` (creating the file if needed) with WAL journal
    /// mode, foreign keys on and a 5-second busy timeout.
    ///
    /// Errors: [`QueueError::NewerSchema`] when the database's queue schema is newer than
    /// this build's. It never migrates: call [`SchemaStore::migrate`] to create or upgrade
    /// the tables.
    pub fn open(path: &std::path::Path) -> Result<Self, QueueError> {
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
        })
    }

    /// Wrap an existing shared connection after checking its queue schema version, for a
    /// host that keeps the queue alongside other stores (runkon-flow's, runkon-pool's) in
    /// one database.
    ///
    /// Errors: [`QueueError::NewerSchema`] when the stored queue schema is newer than this
    /// build's [`QUEUE_SCHEMA_VERSION`]. It never migrates: an unmigrated database opens as
    /// it is, and the host calls [`SchemaStore::migrate`] at startup.
    pub fn open_checked(conn: Arc<Mutex<Connection>>) -> Result<Self, QueueError> {
        let store = Self { conn };
        {
            let conn = store.lock()?;
            refuse_newer_schema(&conn, "open_checked")?;
        }
        Ok(store)
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>, QueueError> {
        self.conn
            .lock()
            .map_err(|_| QueueError::backend("SqliteQueueStore: mutex poisoned"))
    }

    /// Apply `change` to the item's current claim and stamp the item's `updated_at`, when
    /// `claim` is still that claim. Doesn't bump the revision.
    fn update_claim(
        &self,
        op: &str,
        claim: &Claim,
        now: DateTime<Utc>,
        change: impl FnOnce(&mut Claim),
    ) -> Result<Fenced<Claim>, QueueError> {
        let conn = self.lock()?;
        let tx = immediate(&conn, op)?;
        let Some(mut item) =
            load_item(&tx, op, &claim.item)?.filter(|item| holds_claim(item, claim))
        else {
            return Ok(Fenced::Stale);
        };
        let Some(current) = item.claim.as_mut() else {
            return Ok(Fenced::Stale);
        };
        change(current);
        let updated = current.clone();
        item.updated_at = truncate(now);
        save_item(&tx, op, &item)?;
        tx.commit().map_err(db_err(op, "commit"))?;
        Ok(Fenced::Applied(updated))
    }
}

impl QueueStore for SqliteQueueStore {
    fn enqueue(
        &self,
        item: NewItem<serde_json::Value>,
        now: DateTime<Utc>,
    ) -> Result<StoredItem, QueueError> {
        item.validate()?;
        let op = format!("enqueue item {}", item.id);
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        if let Some(existing) = load_item(&tx, &op, &item.id)? {
            tx.commit().map_err(db_err(&op, "commit"))?;
            return Ok(existing);
        }
        let position = match item.position {
            Some(position) => position,
            None => {
                let max: Option<i64> = tx
                    .query_row("SELECT MAX(position) FROM runkon_queue_items", [], |r| {
                        r.get(0)
                    })
                    .map_err(db_err(&op, "read the highest position"))?;
                max.map_or(0, |max| max.saturating_add(1))
            }
        };
        let stored = item.into_item(position, now);
        save_item(&tx, &op, &stored)?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(stored)
    }

    fn get(&self, id: &ItemId) -> Result<Option<StoredItem>, QueueError> {
        let op = format!("get item {id}");
        let conn = self.lock()?;
        let tx = deferred(&conn, &op)?;
        let item = load_item(&tx, &op, id)?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(item)
    }

    fn list(&self) -> Result<Vec<StoredItem>, QueueError> {
        let op = "list";
        let conn = self.lock()?;
        let tx = deferred(&conn, op)?;
        let rows = query_all(
            &tx,
            op,
            "read the items",
            &format!("SELECT {ITEM_COLUMNS} FROM runkon_queue_items ORDER BY position, id"),
            [],
            read_item_row,
        )?;
        let mut list = rows
            .into_iter()
            .map(|row| item_from(&tx, op, row))
            .collect::<Result<Vec<_>, _>>()?;
        tx.commit().map_err(db_err(op, "commit"))?;
        // The SQL order and this comparator agree (ULID text sorts in ULID order); sort
        // with the in-memory store's comparator anyway so the two backends can't drift.
        list.sort_by(|a, b| a.position.cmp(&b.position).then(a.id.cmp(&b.id)));
        Ok(list)
    }

    fn update(
        &self,
        item: &StoredItem,
        now: DateTime<Utc>,
    ) -> Result<Fenced<StoredItem>, QueueError> {
        item.validate()?;
        let op = format!("update item {}", item.id);
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let stored = load_item(&tx, &op, &item.id)?.ok_or(QueueError::NotFound(item.id))?;
        if stored.revision != item.revision {
            return Ok(Fenced::Stale);
        }
        let mut next = item.clone();
        next.claim = stored.claim;
        next.claim_generation = stored.claim_generation;
        next.created_at = stored.created_at;
        next.revision = stored.revision + 1;
        next.updated_at = truncate(now);
        save_item(&tx, &op, &next)?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(Fenced::Applied(next))
    }

    fn remove(&self, id: &ItemId) -> Result<bool, QueueError> {
        let op = format!("remove item {id}");
        let key = id.to_string();
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        // Deleted explicitly: a shared connection may have foreign_keys off, so the
        // tables' ON DELETE CASCADE can't be relied on.
        delete_children(&tx, &op, &key)?;
        let changed = tx
            .execute("DELETE FROM runkon_queue_items WHERE id = ?1", params![key])
            .map_err(db_err(&op, "delete the item"))?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(changed > 0)
    }

    fn claim(
        &self,
        id: &ItemId,
        claimant: &Claimant,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Claimed, QueueError> {
        let op = format!("claim item {id}");
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let mut item = load_item(&tx, &op, id)?.ok_or(QueueError::NotFound(*id))?;
        // claim_on validates the lease before it changes anything. The item is written
        // back even when the claim is refused: an expired claim may have been recorded.
        let claimed = claim::claim_on(&mut item, claimant, lease, now)?;
        save_item(&tx, &op, &item)?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(claimed)
    }

    fn renew_claim(
        &self,
        claim: &Claim,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        let until = claim::lease_until(truncate(now), lease)?;
        let op = format!("renew_claim on item {}", claim.item);
        self.update_claim(&op, claim, now, |current| {
            current.lease_until = until;
        })
    }

    fn attach_run(
        &self,
        claim: &Claim,
        run_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Fenced<Claim>, QueueError> {
        let op = format!("attach_run on item {}", claim.item);
        self.update_claim(&op, claim, now, |current| {
            current.run_id = Some(run_id.to_string());
        })
    }

    fn end_claim(
        &self,
        claim: &Claim,
        end: ClaimEnd,
        now: DateTime<Utc>,
    ) -> Result<Fenced<ClaimEnded>, QueueError> {
        let op = format!("end_claim on item {}", claim.item);
        let conn = self.lock()?;
        let tx = immediate(&conn, &op)?;
        let Some(mut item) =
            load_item(&tx, &op, &claim.item)?.filter(|item| holds_claim(item, claim))
        else {
            return Ok(Fenced::Stale);
        };
        let Some(ended) = claim::end_claim_on(&mut item, end, now) else {
            return Ok(Fenced::Stale);
        };
        save_item(&tx, &op, &item)?;
        tx.commit().map_err(db_err(&op, "commit"))?;
        Ok(Fenced::Applied(ended))
    }

    fn reap_expired_claims(&self, now: DateTime<Utc>) -> Result<Vec<ClaimEnded>, QueueError> {
        let op = "reap_expired_claims";
        let conn = self.lock()?;
        let tx = immediate(&conn, op)?;
        let keys = query_all(
            &tx,
            op,
            "read expired claims",
            "SELECT item_id FROM runkon_queue_claims WHERE lease_until < ?1 ORDER BY item_id",
            params![sqlite_time(truncate(now))],
            |r| r.get::<_, String>(0),
        )?;
        let mut reaped = Vec::with_capacity(keys.len());
        for key in keys {
            let id = item_id_from(&key, &format!("SQLite queue store: {op}: claim row"))?;
            let item_op = format!("{op}: item {id}");
            let Some(mut item) = load_item(&tx, &item_op, &id)? else {
                continue;
            };
            if let Some(ended) = claim::expire_claim_on(&mut item, now) {
                save_item(&tx, &item_op, &item)?;
                reaped.push(ended);
            }
        }
        tx.commit().map_err(db_err(op, "commit"))?;
        reaped.sort_by_key(|ended| ended.item);
        Ok(reaped)
    }
}

impl SchemaStore for SqliteQueueStore {
    fn schema_version(&self) -> Result<SchemaVersions, QueueError> {
        let conn = self.lock()?;
        schema_versions(&conn, "schema_version")
    }

    /// Refuse a newer schema, then create the tables and record version 1, in one
    /// transaction. Idempotent.
    fn migrate(&self) -> Result<(), QueueError> {
        let op = "migrate";
        let conn = self.lock()?;
        let tx = immediate(&conn, op)?;
        refuse_newer_schema(&tx, op)?;
        tx.execute_batch(QUEUE_SCHEMA_DDL)
            .map_err(db_err(op, "create the tables"))?;
        tx.execute(
            "INSERT OR IGNORE INTO runkon_queue_schema_versions (version, description, applied_at) \
             VALUES (?1, ?2, ?3)",
            params![1_i64, "queue tables", sqlite_time(Utc::now())],
        )
        .map_err(db_err(op, "record the schema version"))?;
        tx.commit().map_err(db_err(op, "commit"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::park::ParkReason;
    use crate::test_util::t0;

    fn shared() -> Arc<Mutex<Connection>> {
        Arc::new(Mutex::new(Connection::open_in_memory().unwrap()))
    }

    fn migrated(conn: &Arc<Mutex<Connection>>) -> SqliteQueueStore {
        let store = SqliteQueueStore::open_checked(Arc::clone(conn)).unwrap();
        store.migrate().unwrap();
        store
    }

    fn table_count(conn: &Arc<Mutex<Connection>>) -> i64 {
        conn.lock()
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master \
                 WHERE type = 'table' AND name LIKE 'runkon_queue_%'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    }

    fn count(conn: &Arc<Mutex<Connection>>, table: &str) -> i64 {
        conn.lock()
            .unwrap()
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    }

    fn version_rows(conn: &Arc<Mutex<Connection>>) -> Vec<i64> {
        query_all(
            &conn.lock().unwrap(),
            "test",
            "read version rows",
            "SELECT version FROM runkon_queue_schema_versions ORDER BY version",
            [],
            |r| r.get(0),
        )
        .unwrap()
    }

    /// A migrated database with a version row from a newer build added.
    fn newer_database() -> Arc<Mutex<Connection>> {
        let conn = shared();
        migrated(&conn);
        conn.lock()
            .unwrap()
            .execute(
                "INSERT INTO runkon_queue_schema_versions (version, description, applied_at) \
                 VALUES (?1, 'from a newer build', '2031-01-01T00:00:00.000000Z')",
                [QUEUE_SCHEMA_VERSION + 1],
            )
            .unwrap();
        conn
    }

    fn new_item() -> NewItem<serde_json::Value> {
        NewItem::new(serde_json::json!({"n": 1}), vec!["run".into()])
    }

    fn message<T: std::fmt::Debug>(result: Result<T, QueueError>) -> String {
        result.unwrap_err().to_string()
    }

    /// An item with a row in every child table: parked, held after another item, claimed
    /// and with one failed attempt.
    fn item_with_children(store: &SqliteQueueStore) -> StoredItem {
        let other = store.enqueue(new_item(), t0()).unwrap();
        let item = store
            .enqueue(new_item().with_max_attempts(3), t0())
            .unwrap();
        let claim = store
            .claim(&item.id, &Claimant::agent("a"), Duration::seconds(60), t0())
            .unwrap()
            .into_granted()
            .unwrap();
        store
            .end_claim(&claim, ClaimEnd::Failed { why: "boom".into() }, t0())
            .unwrap()
            .applied()
            .unwrap();
        store
            .claim(&item.id, &Claimant::agent("a"), Duration::seconds(60), t0())
            .unwrap();
        let mut edited = store.get(&item.id).unwrap().unwrap();
        edited.after = Some(After {
            item: other.id,
            then: None,
            since: t0(),
        });
        edited
            .park(
                ParkReason::Held {
                    note: "wait".into(),
                },
                t0(),
            )
            .unwrap();
        store.update(&edited, t0()).unwrap().applied().unwrap()
    }

    #[test]
    fn opening_never_creates_tables() {
        let conn = shared();
        let store = SqliteQueueStore::open_checked(Arc::clone(&conn)).unwrap();
        assert_eq!(table_count(&conn), 0);
        assert_eq!(store.schema_version().unwrap().stored, None);
    }

    #[test]
    fn migrate_twice_records_one_version() {
        let conn = shared();
        let store = migrated(&conn);
        store.migrate().unwrap();
        assert_eq!(table_count(&conn), 6);
        assert_eq!(version_rows(&conn), vec![QUEUE_SCHEMA_VERSION]);
        assert!(store.schema_version().unwrap().is_current());
    }

    #[test]
    fn open_checked_refuses_a_newer_schema() {
        assert!(matches!(
            SqliteQueueStore::open_checked(newer_database()),
            Err(QueueError::NewerSchema { .. })
        ));
    }

    #[test]
    fn open_refuses_a_newer_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.db");
        SqliteQueueStore::open(&path).unwrap().migrate().unwrap();
        Connection::open(&path)
            .unwrap()
            .execute(
                "INSERT INTO runkon_queue_schema_versions (version, description, applied_at) \
                 VALUES (?1, 'from a newer build', '2031-01-01T00:00:00.000000Z')",
                [QUEUE_SCHEMA_VERSION + 1],
            )
            .unwrap();
        assert!(matches!(
            SqliteQueueStore::open(&path),
            Err(QueueError::NewerSchema { .. })
        ));
    }

    #[test]
    fn migrate_refuses_a_newer_schema_and_changes_nothing() {
        let conn = newer_database();
        // A store opened before a newer build wrote its version row.
        let store = SqliteQueueStore {
            conn: Arc::clone(&conn),
        };
        assert!(matches!(
            store.migrate(),
            Err(QueueError::NewerSchema { .. })
        ));
        assert_eq!(
            version_rows(&conn),
            vec![QUEUE_SCHEMA_VERSION, QUEUE_SCHEMA_VERSION + 1]
        );
    }

    #[test]
    fn stored_times_sort_in_time_order() {
        let times = [
            t0(),
            t0() + Duration::microseconds(1),
            t0() + Duration::milliseconds(999),
            t0() + Duration::seconds(1),
            t0() + Duration::days(400),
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
    fn an_item_with_every_child_row_reads_back_whole() {
        let conn = shared();
        let store = migrated(&conn);
        let item = item_with_children(&store);
        assert!(item.park.is_some() && item.after.is_some() && item.claim.is_some());
        assert_eq!(item.attempts.len(), 1);
        assert_eq!(store.get(&item.id).unwrap(), Some(item));
        for table in CHILD_TABLES {
            assert_eq!(count(&conn, table), 1, "{table}");
        }
        let kind: String = conn
            .lock()
            .unwrap()
            .query_row("SELECT reason_kind FROM runkon_queue_parks", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(kind, "held");
    }

    #[test]
    fn remove_deletes_the_child_rows_with_foreign_keys_off() {
        let conn = shared();
        conn.lock()
            .unwrap()
            .pragma_update(None, "foreign_keys", false)
            .unwrap();
        let store = migrated(&conn);
        let item = item_with_children(&store);
        assert!(store.remove(&item.id).unwrap());
        for table in CHILD_TABLES {
            assert_eq!(count(&conn, table), 0, "{table}");
        }
        assert!(!store.remove(&item.id).unwrap());
    }

    #[test]
    fn a_sqlite_error_names_the_operation_and_item() {
        // Never migrated, so the tables are missing.
        let store = SqliteQueueStore::open_checked(shared()).unwrap();
        let item = new_item();
        let id = item.id;
        let msg = message(store.enqueue(item, t0()));
        assert!(msg.contains(&format!("enqueue item {id}: ")), "{msg}");
        let msg = message(store.reap_expired_claims(t0()));
        assert!(
            msg.contains("reap_expired_claims: read expired claims"),
            "{msg}"
        );
    }

    #[test]
    fn a_bad_row_is_a_backend_error_naming_the_item() {
        let conn = shared();
        let store = migrated(&conn);
        let item = store.enqueue(new_item(), t0()).unwrap();

        conn.lock()
            .unwrap()
            .execute("UPDATE runkon_queue_items SET payload = '{'", [])
            .unwrap();
        let err = store.get(&item.id).unwrap_err();
        assert!(matches!(err, QueueError::Backend { .. }), "{err}");
        let msg = err.to_string();
        assert!(
            msg.contains(&format!("items row of item {}", item.id)),
            "{msg}"
        );
        assert!(msg.contains("payload"), "{msg}");

        conn.lock()
            .unwrap()
            .execute(
                "UPDATE runkon_queue_items SET payload = '{}', updated_at = '!'",
                [],
            )
            .unwrap();
        let err = store.list().unwrap_err();
        assert!(matches!(err, QueueError::Backend { .. }), "{err}");
        let msg = err.to_string();
        assert!(
            msg.contains(&format!("items row of item {}", item.id)),
            "{msg}"
        );
        assert!(msg.contains("updated_at"), "{msg}");
    }

    #[test]
    fn an_unknown_claimant_kind_is_a_backend_error() {
        assert!(matches!(
            claimant_from("robot", "x".into(), "row"),
            Err(QueueError::Backend { .. })
        ));
    }
}
