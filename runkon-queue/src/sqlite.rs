//! A SQLite queue store and runner store (`sqlite` feature). All of the crate's SQL lives
//! in this module.
//!
//! Each writing method runs in one `BEGIN IMMEDIATE` transaction: it reads the whole item,
//! applies the crate's own rules ([`claim_on`](crate::claim_on),
//! [`end_claim_on`](crate::end_claim_on), [`expire_claim_on`](crate::expire_claim_on) and the
//! fenced update), and writes the item back. `renew_claim` and `attach_run` change only the
//! claim, so they read and write just the claim row and the item's `updated_at`. So each
//! method is atomic across connections and processes, not only across the
//! threads sharing this store's connection, and its semantics can't drift from the
//! in-memory store's. Times are stored as fixed-width UTC text
//! (`YYYY-MM-DDTHH:MM:SS.ffffffZ`), which sorts in time order; nothing reads the
//! database's clock. The tables are described in neutral terms in
//! `docs/storage/queue-tables.md`.

use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, Duration, Utc};
use runkon_pool::PoolKey;
use rusqlite::{
    params, params_from_iter, Connection, Params, Row, Transaction, TransactionBehavior,
};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::after::After;
use crate::claim::{
    self, same_grant, Attempt, AttemptEnd, Claim, ClaimEnd, ClaimEnded, Claimant, ClaimantKind,
    Claimed,
};
use crate::conflict::BaseConflict;
use crate::error::QueueError;
use crate::item::{truncate, wakes, ItemId, NewItem, StoredItem};
use crate::park::Park;
use crate::phase::PhaseName;
use crate::placement::{first_unstarted, reposition_moves, EnqueueBatch, Placement};
use crate::remember::RememberedResult;
use crate::remove::{remove_blocks, ItemRevision, RemoveOutcome};
use crate::runner_store::{
    acquire_runner_on, hold_log_plan, GateDeath, HoldLogEntry, Pause, PauseAllow, PoolHold,
    RunnerBeat, RunnerClaim, RunnerInfo, RunnerLease, RunnerRecord, RunnerStore, StartHold,
};
use crate::schema::{newer_schema_error, SchemaStore, SchemaVersions, QUEUE_SCHEMA_VERSION};
use crate::send_back::{SendBack, SendBackReason, SendBackStart};
use crate::state::PhaseState;
use crate::store::QueueStore;
use crate::Fenced;

/// The queue tables and their indexes, as [`SchemaStore::migrate`] creates them.
///
/// The child tables (`runkon_queue_parks`, `runkon_queue_after`, `runkon_queue_claims`,
/// `runkon_queue_attempts`, `runkon_queue_base_conflicts`, `runkon_queue_send_backs`)
/// declare `ON DELETE CASCADE`, but the store deletes their rows itself, so it is correct on a
/// shared connection with `foreign_keys` off.
/// `runkon_queue_after.after_item_id` is deliberately not a foreign key: the other item may
/// be removed, which ends the hold ([`AfterEnd::OtherLeft`](crate::AfterEnd::OtherLeft)).
/// `runkon_queue_results` refers to no item: a remembered result outlives the item.
/// The unique index on `unique_key` leaves out done items, whose keys are free again.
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
    unique_key       TEXT,
    CHECK ((phase_state = 'in_phase') = (phase_name IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS idx_runkon_queue_items_order
    ON runkon_queue_items (position, id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_runkon_queue_items_unique_key
    ON runkon_queue_items (unique_key)
    WHERE unique_key IS NOT NULL AND phase_state <> 'done';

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
    since         TEXT NOT NULL,
    phase         TEXT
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

CREATE TABLE IF NOT EXISTS runkon_queue_base_conflicts (
    item_id TEXT NOT NULL PRIMARY KEY
            REFERENCES runkon_queue_items (id) ON DELETE CASCADE,
    files   TEXT NOT NULL,
    since   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS runkon_queue_send_backs (
    item_id    TEXT    NOT NULL
               REFERENCES runkon_queue_items (id) ON DELETE CASCADE,
    ordinal    INTEGER NOT NULL,
    from_phase TEXT    NOT NULL,
    to_phase   TEXT    NOT NULL,
    run_id     TEXT,
    at         TEXT    NOT NULL,
    kind       TEXT    NOT NULL,
    text       TEXT    NOT NULL,
    details    TEXT,
    start      TEXT    NOT NULL CHECK (start IN ('continue', 'fresh')),
    counted    INTEGER NOT NULL CHECK (counted IN (0, 1)),
    PRIMARY KEY (item_id, ordinal)
);

CREATE TABLE IF NOT EXISTS runkon_queue_schema_versions (
    version     INTEGER PRIMARY KEY,
    description TEXT    NOT NULL,
    applied_at  TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS runkon_queue_runner (
    id             TEXT    NOT NULL PRIMARY KEY CHECK (id = 'runner'),
    runner_id      TEXT    NOT NULL,
    label          TEXT    NOT NULL,
    token          TEXT    NOT NULL,
    generation     INTEGER NOT NULL,
    started_at     TEXT    NOT NULL,
    heartbeat_at   TEXT    NOT NULL,
    lease_until    TEXT    NOT NULL,
    stopped_at     TEXT,
    stop_requested INTEGER NOT NULL CHECK (stop_requested IN (0, 1)),
    holds          TEXT    NOT NULL,
    stop_delivered INTEGER NOT NULL DEFAULT 0 CHECK (stop_delivered IN (0, 1)),
    drop_holds_requested INTEGER NOT NULL DEFAULT 0 CHECK (drop_holds_requested IN (0, 1)),
    start_holds    TEXT    NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS runkon_queue_run_resumes (
    run_id          TEXT    NOT NULL PRIMARY KEY,
    resumes         INTEGER NOT NULL CHECK (resumes >= 0),
    last_resumed_at TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS runkon_queue_runner_pause (
    id     TEXT NOT NULL PRIMARY KEY CHECK (id = 'pause'),
    reason TEXT NOT NULL,
    since  TEXT NOT NULL,
    until  TEXT,
    allow  TEXT NOT NULL CHECK (allow IN ('nothing', 'finish_phases')),
    allow_started_runs INTEGER NOT NULL DEFAULT 0 CHECK (allow_started_runs IN (0, 1))
);

CREATE TABLE IF NOT EXISTS runkon_queue_results (
    subject      TEXT NOT NULL,
    phase        TEXT NOT NULL,
    fingerprint  TEXT NOT NULL,
    outcome_kind TEXT NOT NULL,
    outcome      TEXT NOT NULL,
    run_id       TEXT,
    recorded_at  TEXT NOT NULL,
    PRIMARY KEY (subject, phase)
);

CREATE TABLE IF NOT EXISTS runkon_queue_gate_deaths (
    run_id      TEXT NOT NULL PRIMARY KEY,
    state       TEXT NOT NULL CHECK (state IN ('waiting', 'resumed')),
    recorded_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS runkon_queue_hold_log (
    id       TEXT NOT NULL PRIMARY KEY,
    pool     TEXT NOT NULL,
    reason   TEXT NOT NULL,
    since    TEXT NOT NULL,
    ended_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_runkon_queue_hold_log_pool_since
    ON runkon_queue_hold_log (pool, since);
CREATE INDEX IF NOT EXISTS idx_runkon_queue_hold_log_open
    ON runkon_queue_hold_log (ended_at, pool) WHERE ended_at IS NULL;
";

/// The migrations [`SchemaStore::migrate`] records, by version. Every table in
/// [`QUEUE_SCHEMA_DDL`] is created `IF NOT EXISTS`, so running it on an older database
/// adds only the tables and indexes of the later versions. Columns a later version added to
/// a table are in [`ADDED_COLUMNS`], and are added first: an index may need one.
const MIGRATIONS: [(i64, &str); 14] = [
    (1, "queue tables"),
    (2, "runner tables"),
    (3, "runner pause"),
    (4, "remembered results"),
    (5, "gate deaths"),
    (
        6,
        "started runs under a pause, stop delivery, dropped holds",
    ),
    (7, "unique keys"),
    (8, "start holds"),
    (9, "the wake counter"),
    (10, "base conflicts"),
    (11, "hold log"),
    (12, "after hold phase"),
    (13, "send-backs"),
    (14, "open holds index"),
];

/// The columns added to a table after the version that created it: the version that added
/// it, the table, the column and its definition, the same as in [`QUEUE_SCHEMA_DDL`]. Each
/// has a default or may be null, so stored rows are kept and a write by an older build still
/// open works.
const ADDED_COLUMNS: [(i64, &str, &str, &str); 6] = [
    (
        6,
        "runkon_queue_runner",
        "stop_delivered",
        "INTEGER NOT NULL DEFAULT 0 CHECK (stop_delivered IN (0, 1))",
    ),
    (
        6,
        "runkon_queue_runner",
        "drop_holds_requested",
        "INTEGER NOT NULL DEFAULT 0 CHECK (drop_holds_requested IN (0, 1))",
    ),
    (
        6,
        "runkon_queue_runner_pause",
        "allow_started_runs",
        "INTEGER NOT NULL DEFAULT 0 CHECK (allow_started_runs IN (0, 1))",
    ),
    (7, "runkon_queue_items", "unique_key", "TEXT"),
    (
        8,
        "runkon_queue_runner",
        "start_holds",
        "TEXT NOT NULL DEFAULT '[]'",
    ),
    (12, "runkon_queue_after", "phase", "TEXT"),
];

const RUNNER_COLUMNS: &str = "runner_id, label, token, generation, started_at, heartbeat_at, \
     lease_until, stopped_at, stop_requested, holds, stop_delivered, drop_holds_requested, \
     start_holds";

const ITEM_COLUMNS: &str = "id, position, payload, phases, phase, depends_on, max_attempts, \
     claim_generation, revision, created_at, updated_at, unique_key";

/// The child tables, each keyed by `item_id`, in the order their rows are deleted.
const CHILD_TABLES: [&str; 6] = [
    "runkon_queue_parks",
    "runkon_queue_after",
    "runkon_queue_claims",
    "runkon_queue_attempts",
    "runkon_queue_base_conflicts",
    "runkon_queue_send_backs",
];

/// Wrap a SQLite error, saying which operation (`op`, with its item where there is one)
/// and which step of it failed.
fn db_err<'a>(op: &'a str, step: &'a str) -> impl FnOnce(rusqlite::Error) -> QueueError + 'a {
    move |e| QueueError::backend_source(format!("SQLite queue store: {op}: {step}"), e)
}

/// A time as stored: fixed-width UTC text with microseconds, which sorts in time order.
/// Raise the wake counter (`runkon_wake`) inside the write's transaction, after a change
/// that can let an item start. On a database with no counter it does nothing.
fn raise_wake(conn: &Connection, op: &str) -> Result<(), QueueError> {
    runkon_pool::raise_wake(conn).map_err(db_err(op, "raise the wake counter"))
}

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

/// The id of an items row, read from its `id` column. The error names the row, and its text
/// is built only when the id is unreadable.
fn item_id_at(op: &str, raw: &str) -> Result<ItemId, QueueError> {
    ItemId::from_str(raw).or_else(|_| item_id_from(raw, &child_at(op, "items row", raw)))
}

/// The `phase_state` and `phase_name` columns, written from the item's [`PhaseState`].
fn phase_columns(phase: &PhaseState) -> (&'static str, Option<&str>) {
    match phase {
        PhaseState::Pending => ("pending", None),
        PhaseState::InPhase { name, .. } => ("in_phase", Some(name.as_str())),
        PhaseState::Done { .. } => ("done", None),
    }
}

/// The serde tag `tag` of `value` (`what`, for errors), for a column that names its kind: a
/// park reason's `failed`, `needs_person`, …, or a remembered outcome's `advance`, `park`.
fn serde_tag(
    value: &serde_json::Value,
    tag: &str,
    op: &str,
    what: &str,
) -> Result<String, QueueError> {
    value
        .get(tag)
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| {
            QueueError::backend(format!(
                "SQLite queue store: {op}: {what} has no `{tag}` tag"
            ))
        })
}

/// A value as JSON, to read its tag from before it is stored.
fn to_value<T: Serialize>(
    value: &T,
    op: &str,
    what: &str,
) -> Result<serde_json::Value, QueueError> {
    serde_json::to_value(value).map_err(|e| {
        QueueError::backend_source(format!("SQLite queue store: {op}: encode {what}"), e)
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
    unique_key: Option<String>,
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
        unique_key: r.get(11)?,
    })
}

type ParkRow = (String, String, String, Option<String>);
type AfterRow = (String, Option<String>, String, Option<String>);
type BaseConflictRow = (String, String);
type SendBackRow = (
    String,
    String,
    Option<String>,
    String,
    String,
    String,
    Option<String>,
    String,
    i64,
);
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

fn base_conflict_from(row: BaseConflictRow, at: &str) -> Result<BaseConflict, QueueError> {
    let (files, since) = row;
    Ok(BaseConflict {
        files: from_json(&files, &format!("{at}: files"))?,
        since: parse_time(&since, &format!("{at}: since"))?,
    })
}

fn send_back_from(row: SendBackRow, at: &str) -> Result<SendBack, QueueError> {
    let (from, to, run_id, time, kind, text, details, start, counted) = row;
    let mut reason = SendBackReason::new(kind, text);
    if let Some(details) = details {
        reason = reason.with_details(from_json(&details, &format!("{at}: details"))?);
    }
    let start = SendBackStart::parse(&start)
        .ok_or_else(|| QueueError::backend(format!("{at}: start {start:?} is not known")))?;
    let counted = match counted {
        0 => false,
        1 => true,
        other => {
            return Err(QueueError::backend(format!(
                "{at}: counted {other} is not 0 or 1"
            )))
        }
    };
    Ok(SendBack::stored(
        PhaseName::new(from),
        PhaseName::new(to),
        run_id,
        parse_time(&time, &format!("{at}: at"))?,
        reason.starting(start),
        counted,
    ))
}

fn after_from(row: AfterRow, at: &str) -> Result<After, QueueError> {
    let (after_item_id, then_option, since, phase) = row;
    Ok(After {
        item: item_id_from(&after_item_id, &format!("{at}: after_item_id"))?,
        then: then_option
            .map(|text| from_json(&text, &format!("{at}: then_option")))
            .transpose()?,
        phase: phase.map(PhaseName::from),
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

/// Which items to read.
#[derive(Clone, Copy)]
enum Select<'a> {
    All,
    /// The items that aren't done.
    Open,
    /// The item with this id.
    One(&'a str),
    /// The items whose claim's lease ran out before this stored time.
    Expired(&'a str),
    /// The items with the ids in this JSON array.
    Among(&'a str),
}

impl<'a> Select<'a> {
    /// The `WHERE` clause over `column`, the table's item id.
    fn filter(self, column: &str) -> String {
        match self {
            Select::All => String::new(),
            Select::Open => format!(
                "WHERE {column} IN \
                 (SELECT id FROM runkon_queue_items WHERE phase_state <> 'done')"
            ),
            Select::One(_) => format!("WHERE {column} = ?1"),
            Select::Expired(_) => format!(
                "WHERE {column} IN \
                 (SELECT item_id FROM runkon_queue_claims WHERE lease_until < ?1)"
            ),
            Select::Among(_) => format!("WHERE {column} IN (SELECT value FROM json_each(?1))"),
        }
    }

    fn param(self) -> Option<&'a str> {
        match self {
            Select::All | Select::Open => None,
            Select::One(value) | Select::Expired(value) | Select::Among(value) => Some(value),
        }
    }

    /// The step an error reading the items rows names.
    fn step(self) -> &'static str {
        match self {
            Select::All => "read the items",
            Select::Open => "read the open items",
            Select::One(_) => "read the item",
            Select::Expired(_) => "read expired claims",
            Select::Among(_) => "read the given items",
        }
    }
}

/// The child rows of one item, as read.
#[derive(Default)]
struct ChildRows {
    park: Option<ParkRow>,
    after: Option<AfterRow>,
    claim: Option<ClaimRow>,
    attempts: Vec<(i64, AttemptRow)>,
    base_conflict: Option<BaseConflictRow>,
    send_backs: Vec<(i64, SendBackRow)>,
}

/// The selected rows of one child table, each with its `item_id`. `map` reads `columns`,
/// which start at index 1.
fn child_rows<T>(
    conn: &Connection,
    op: &str,
    step: &str,
    table: &str,
    columns: &str,
    select: Select<'_>,
    map: impl Fn(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<(String, T)>, QueueError> {
    let filter = select.filter("item_id");
    query_all(
        conn,
        op,
        step,
        &format!("SELECT item_id, {columns} FROM {table} {filter}"),
        params_from_iter(select.param()),
        |r| Ok((r.get(0)?, map(r)?)),
    )
}

/// The selected claim rows, each with its `item_id`.
fn claim_rows(
    conn: &Connection,
    op: &str,
    select: Select<'_>,
) -> Result<Vec<(String, ClaimRow)>, QueueError> {
    child_rows(
        conn,
        op,
        "read the claim",
        "runkon_queue_claims",
        "claimant_kind, claimant_id, token, generation, lease_until, since, run_id",
        select,
        |r| {
            Ok((
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
            ))
        },
    )
}

/// The child rows of the selected items, one query per table, by item id.
fn read_children(
    conn: &Connection,
    op: &str,
    select: Select<'_>,
) -> Result<HashMap<String, ChildRows>, QueueError> {
    let mut children: HashMap<String, ChildRows> = HashMap::new();
    for (key, row) in child_rows(
        conn,
        op,
        "read the park",
        "runkon_queue_parks",
        "reason, options, since, being_fixed",
        select,
        |r| Ok((r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )? {
        children.entry(key).or_default().park = Some(row);
    }
    for (key, row) in child_rows(
        conn,
        op,
        "read the after hold",
        "runkon_queue_after",
        "after_item_id, then_option, since, phase",
        select,
        |r| Ok((r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )? {
        children.entry(key).or_default().after = Some(row);
    }
    for (key, row) in claim_rows(conn, op, select)? {
        children.entry(key).or_default().claim = Some(row);
    }
    for (key, row) in child_rows(
        conn,
        op,
        "read the attempts",
        "runkon_queue_attempts",
        "ordinal, claimant_kind, claimant_id, run_id, started, ended, end_kind, why",
        select,
        |r| {
            Ok((
                r.get(1)?,
                (
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                    r.get(8)?,
                ),
            ))
        },
    )? {
        children.entry(key).or_default().attempts.push(row);
    }
    for (key, row) in child_rows(
        conn,
        op,
        "read the base conflict",
        "runkon_queue_base_conflicts",
        "files, since",
        select,
        |r| Ok((r.get(1)?, r.get(2)?)),
    )? {
        children.entry(key).or_default().base_conflict = Some(row);
    }
    for (key, row) in child_rows(
        conn,
        op,
        "read the send-backs",
        "runkon_queue_send_backs",
        "ordinal, from_phase, to_phase, run_id, at, kind, text, details, start, counted",
        select,
        |r| {
            Ok((
                r.get(1)?,
                (
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                    r.get(8)?,
                    r.get(9)?,
                    r.get(10)?,
                ),
            ))
        },
    )? {
        children.entry(key).or_default().send_backs.push(row);
    }
    Ok(children)
}

/// Which row of which item an error is about.
fn child_at(op: &str, row: &str, key: &str) -> String {
    format!("SQLite queue store: {op}: {row} of item {key}")
}

/// The item an items row and its child rows describe.
fn item_from(op: &str, row: ItemRow, children: ChildRows) -> Result<StoredItem, QueueError> {
    let at = child_at(op, "items row", &row.id);
    let id = item_id_at(op, &row.id)?;
    let key = row.id;

    let park = children
        .park
        .map(|p| park_from(p, &child_at(op, "park row", &key)))
        .transpose()?;
    let after = children
        .after
        .map(|a| after_from(a, &child_at(op, "after row", &key)))
        .transpose()?;
    let claim = children
        .claim
        .map(|c| claim_from(id, c, &child_at(op, "claim row", &key)))
        .transpose()?;
    let mut attempt_rows = children.attempts;
    attempt_rows.sort_by_key(|(ordinal, _)| *ordinal);
    let attempts = attempt_rows
        .into_iter()
        .map(|(ordinal, a)| attempt_from(a, &child_at(op, &format!("attempt row {ordinal}"), &key)))
        .collect::<Result<Vec<_>, _>>()?;
    let base_conflict = children
        .base_conflict
        .map(|b| base_conflict_from(b, &child_at(op, "base conflict row", &key)))
        .transpose()?;
    let mut send_back_rows = children.send_backs;
    send_back_rows.sort_by_key(|(ordinal, _)| *ordinal);
    let send_backs = send_back_rows
        .into_iter()
        .map(|(ordinal, b)| {
            send_back_from(b, &child_at(op, &format!("send-back row {ordinal}"), &key))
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
        unique_key: row.unique_key,
        base_conflict,
        send_backs,
        claim_generation: u64_from_sql(row.claim_generation, &format!("{at}: claim_generation"))?,
        revision: u64_from_sql(row.revision, &format!("{at}: revision"))?,
        created_at: parse_time(&row.created_at, &format!("{at}: created_at"))?,
        updated_at: parse_time(&row.updated_at, &format!("{at}: updated_at"))?,
    })
}

/// The selected items, ordered by position and then id. Reads each table once.
fn load_items(
    conn: &Connection,
    op: &str,
    select: Select<'_>,
) -> Result<Vec<StoredItem>, QueueError> {
    let filter = select.filter("id");
    let rows = query_all(
        conn,
        op,
        select.step(),
        &format!("SELECT {ITEM_COLUMNS} FROM runkon_queue_items {filter} ORDER BY position, id"),
        params_from_iter(select.param()),
        read_item_row,
    )?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut children = read_children(conn, op, select)?;
    rows.into_iter()
        .map(|row| {
            let own = children.remove(&row.id).unwrap_or_default();
            item_from(op, row, own)
        })
        .collect()
}

/// The item with `id`, or `None`.
fn load_item(conn: &Connection, op: &str, id: &ItemId) -> Result<Option<StoredItem>, QueueError> {
    Ok(load_items(conn, op, Select::One(&id.to_string()))?.pop())
}

/// The item that isn't done and has the unique key `key`, if any. The unique index allows
/// one at most.
fn key_holder(conn: &Connection, op: &str, key: &str) -> Result<Option<ItemId>, QueueError> {
    Ok(read_open_keys(conn, op, &[key])?.remove(key))
}

/// The item that isn't done and has each of `keys`, for the keys one has.
fn read_open_keys(
    conn: &Connection,
    op: &str,
    keys: &[&str],
) -> Result<HashMap<String, ItemId>, QueueError> {
    if keys.is_empty() {
        return Ok(HashMap::new());
    }
    query_all(
        conn,
        op,
        "read the unique keys",
        "SELECT unique_key, id FROM runkon_queue_items \
         WHERE unique_key IN (SELECT value FROM json_each(?1)) AND phase_state <> 'done'",
        params![to_json(keys, op, "the unique keys")?],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
    )?
    .into_iter()
    .map(|(key, id)| Ok((key, item_id_at(op, &id)?)))
    .collect()
}

/// The revision and claim of each stored item among `ids`: what a conditional removal
/// checks, read without the rest of the item.
fn read_standings(
    conn: &Connection,
    op: &str,
    ids: &[ItemId],
) -> Result<HashMap<ItemId, (u64, Option<Claim>)>, QueueError> {
    let ids = to_json(ids, op, "the item ids")?;
    let select = Select::Among(&ids);
    let filter = select.filter("id");
    let rows = query_all(
        conn,
        op,
        select.step(),
        &format!("SELECT id, revision FROM runkon_queue_items {filter}"),
        params_from_iter(select.param()),
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
    )?;
    let mut claims: HashMap<String, ClaimRow> = claim_rows(conn, op, select)?.into_iter().collect();
    rows.into_iter()
        .map(|(key, revision)| {
            let at = child_at(op, "items row", &key);
            let id = item_id_at(op, &key)?;
            let claim = claims
                .remove(&key)
                .map(|row| claim_from(id, row, &child_at(op, "claim row", &key)))
                .transpose()?;
            let revision = u64_from_sql(revision, &format!("{at}: revision"))?;
            Ok((id, (revision, claim)))
        })
        .collect()
}

/// Every item's id and position.
fn read_positions(conn: &Connection, op: &str) -> Result<Vec<(ItemId, i64)>, QueueError> {
    query_all(
        conn,
        op,
        "read the positions",
        "SELECT id, position FROM runkon_queue_items ORDER BY position, id",
        [],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
    )?
    .into_iter()
    .map(|(id, position)| Ok((item_id_at(op, &id)?, position)))
    .collect()
}

/// The first item in list order that hasn't started. Reads only the items that aren't done:
/// a done item has always started.
fn find_first_unstarted(
    conn: &Connection,
    op: &str,
    preparatory: &[PhaseName],
    now: DateTime<Utc>,
) -> Result<Option<ItemId>, QueueError> {
    let open = list_items(conn, op, Select::Open)?;
    Ok(first_unstarted(&open, preparatory, now))
}

/// Give each item in `moves` its new position, bumping its revision and `updated_at`.
/// Writes only the items row's `position`, `revision` and `updated_at`.
fn move_items(
    conn: &Connection,
    op: &str,
    moves: &[(ItemId, i64)],
    now: DateTime<Utc>,
) -> Result<(), QueueError> {
    let now = sqlite_time(truncate(now));
    for (id, position) in moves {
        conn.execute(
            "UPDATE runkon_queue_items \
             SET position = ?2, revision = revision + 1, updated_at = ?3 WHERE id = ?1",
            params![id.to_string(), position, now],
        )
        .map_err(db_err(op, "move an item"))?;
    }
    Ok(())
}

/// The selected items, ordered by `position` and then id.
fn list_items(
    conn: &Connection,
    op: &str,
    select: Select<'_>,
) -> Result<Vec<StoredItem>, QueueError> {
    let mut list = load_items(conn, op, select)?;
    // The SQL order and this comparator agree (ULID text sorts in ULID order); sort
    // with the in-memory store's comparator anyway so the two backends can't drift.
    list.sort_by(|a, b| a.position.cmp(&b.position).then(a.id.cmp(&b.id)));
    Ok(list)
}

/// Delete the item's child rows (park, after, claim, attempts, base conflict and send-backs).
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

/// Delete the item and its child rows. Returns whether it was stored.
fn delete_item(conn: &Connection, op: &str, id: &ItemId) -> Result<bool, QueueError> {
    let key = id.to_string();
    // Deleted explicitly: a shared connection may have foreign_keys off, so the tables'
    // ON DELETE CASCADE can't be relied on.
    delete_children(conn, op, &key)?;
    let changed = conn
        .execute("DELETE FROM runkon_queue_items WHERE id = ?1", params![key])
        .map_err(db_err(op, "delete the item"))?;
    Ok(changed > 0)
}

/// Write `item`: upsert its items row, then replace its child rows.
fn save_item(conn: &Connection, op: &str, item: &StoredItem) -> Result<(), QueueError> {
    let key = item.id.to_string();
    let (phase_state, phase_name) = phase_columns(&item.phase);
    conn.execute(
        "INSERT INTO runkon_queue_items \
         (id, position, payload, phases, phase_state, phase_name, phase, depends_on, \
          max_attempts, claim_generation, revision, created_at, updated_at, unique_key) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14) \
         ON CONFLICT (id) DO UPDATE SET \
           position = excluded.position, payload = excluded.payload, \
           phases = excluded.phases, phase_state = excluded.phase_state, \
           phase_name = excluded.phase_name, phase = excluded.phase, \
           depends_on = excluded.depends_on, max_attempts = excluded.max_attempts, \
           claim_generation = excluded.claim_generation, revision = excluded.revision, \
           created_at = excluded.created_at, updated_at = excluded.updated_at, \
           unique_key = excluded.unique_key",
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
            item.unique_key,
        ],
    )
    .map_err(db_err(op, "write the item"))?;

    delete_children(conn, op, &key)?;

    if let Some(park) = &item.park {
        let reason = to_value(&park.reason, op, "the park reason")?;
        conn.execute(
            "INSERT INTO runkon_queue_parks \
             (item_id, reason_kind, reason, options, since, being_fixed) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                key,
                serde_tag(&reason, "reason", op, "a park reason")?,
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

    if let Some(conflict) = &item.base_conflict {
        conn.execute(
            "INSERT INTO runkon_queue_base_conflicts (item_id, files, since) \
             VALUES (?1, ?2, ?3)",
            params![
                key,
                to_json(&conflict.files, op, "the base conflict's files")?,
                sqlite_time(conflict.since),
            ],
        )
        .map_err(db_err(op, "write the base conflict"))?;
    }

    for (ordinal, record) in item.send_backs.iter().enumerate() {
        let ordinal = i64::try_from(ordinal).map_err(|_| {
            QueueError::backend(format!(
                "SQLite queue store: {op}: send-back ordinal {ordinal} is out of range"
            ))
        })?;
        let details = match &record.reason.details {
            serde_json::Value::Null => None,
            details => Some(to_json(details, op, "a send-back's details")?),
        };
        conn.execute(
            "INSERT INTO runkon_queue_send_backs \
             (item_id, ordinal, from_phase, to_phase, run_id, at, kind, text, details, start, \
             counted) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                key,
                ordinal,
                record.from.as_str(),
                record.to.as_str(),
                record.run_id,
                sqlite_time(record.at),
                record.reason.kind,
                record.reason.text,
                details,
                record.reason.start.as_str(),
                i64::from(record.counted),
            ],
        )
        .map_err(db_err(op, "write a send-back"))?;
    }

    if let Some(after) = &item.after {
        conn.execute(
            "INSERT INTO runkon_queue_after \
             (item_id, after_item_id, then_option, since, phase) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                key,
                after.item.to_string(),
                after
                    .then
                    .as_ref()
                    .map(|t| to_json(t, op, "the after hold's option"))
                    .transpose()?,
                sqlite_time(after.since),
                after.phase.as_ref().map(PhaseName::as_str),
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

/// Whether the database has the table `table`.
fn has_table(conn: &Connection, op: &str, table: &str) -> Result<bool, QueueError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        params![table],
        |r| r.get(0),
    )
    .map_err(db_err(op, "look for a table"))
}

/// The highest version recorded in `runkon_queue_schema_versions`, or `None` when the
/// table is missing or empty (the database was never migrated).
fn stored_schema_version(conn: &Connection, op: &str) -> Result<Option<i64>, QueueError> {
    if !has_table(conn, op, "runkon_queue_schema_versions")? {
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

/// Whether `table` has the column `column`; `false` when there is no such table.
fn has_column(conn: &Connection, op: &str, table: &str, column: &str) -> Result<bool, QueueError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2)",
        params![table, column],
        |r| r.get(0),
    )
    .map_err(db_err(op, "look for a column"))
}

/// Add each of [`ADDED_COLUMNS`] that its table, created by an older version, lacks. A
/// table that doesn't exist yet is left to [`QUEUE_SCHEMA_DDL`], which has every column.
fn add_missing_columns(conn: &Connection, op: &str) -> Result<(), QueueError> {
    for (_, table, column, definition) in ADDED_COLUMNS {
        if has_table(conn, op, table)? && !has_column(conn, op, table, column)? {
            conn.execute_batch(&format!(
                "ALTER TABLE {table} ADD COLUMN {column} {definition}"
            ))
            .map_err(db_err(op, "add a column"))?;
        }
    }
    Ok(())
}

/// Refuse a database whose queue schema is newer than this build's, returning the versions
/// it read.
fn refuse_newer_schema(conn: &Connection, op: &str) -> Result<SchemaVersions, QueueError> {
    let versions = schema_versions(conn, op)?;
    if versions.is_newer() {
        return Err(newer_schema_error(versions));
    }
    Ok(versions)
}

/// A [`QueueStore`] on SQLite.
///
/// Open it with [`open`](Self::open) or [`open_checked`](Self::open_checked), which refuse
/// a database whose queue schema is newer than this build's and never migrate, then call
/// [`SchemaStore::migrate`] at startup to create the tables (`runkon_queue_items`,
/// `runkon_queue_parks`, `runkon_queue_after`, `runkon_queue_claims`,
/// `runkon_queue_attempts`, `runkon_queue_base_conflicts`, `runkon_queue_send_backs`,
/// `runkon_queue_results`, `runkon_queue_schema_versions`, and the runner's `runkon_queue_runner`,
/// `runkon_queue_run_resumes`, `runkon_queue_runner_pause` and `runkon_queue_gate_deaths`). It is also the [`RunnerStore`] the
/// [`Runner`](crate::Runner) keeps its lease, pause, resume counts and gate deaths in.
///
/// A host that keeps the queue, pool and workflow stores in one SQLite file can open each
/// on one shared `Arc<Mutex<Connection>>`; no method joins a transaction of another store.
///
/// The store looks for the hold log's table only until it has seen the current schema
/// version: at open, in its own [`SchemaStore::migrate`] or in a later call, which reads the
/// version first while the store hasn't seen it. A database migrated elsewhere is noticed at
/// the next call that writes or reads the hold log.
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
    /// Set once a version read has found [`QUEUE_SCHEMA_VERSION`]. Migrations never drop a
    /// table, so only [`SchemaStore::schema_version`], which sets it to what it reads, ever
    /// clears it.
    schema_current: AtomicBool,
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
        let versions = refuse_newer_schema(&conn, &op)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            schema_current: AtomicBool::new(versions.is_current()),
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
        let store = Self {
            conn,
            schema_current: AtomicBool::new(false),
        };
        {
            let conn = store.lock()?;
            let versions = refuse_newer_schema(&conn, "open_checked")?;
            store.note_versions(versions);
        }
        Ok(store)
    }

    /// Note `versions`, just read: set the flag when they are current. Returns whether they
    /// are.
    fn note_versions(&self, versions: SchemaVersions) -> bool {
        let current = versions.is_current();
        if current {
            self.schema_current.store(true, Ordering::Relaxed);
        }
        current
    }

    /// Whether the schema is at [`QUEUE_SCHEMA_VERSION`], worked out inside the caller's
    /// transaction: no SQL once the store has seen it, and otherwise a read of the version.
    fn is_current(&self, conn: &Connection, op: &str) -> Result<bool, QueueError> {
        if self.schema_current.load(Ordering::Relaxed) {
            return Ok(true);
        }
        Ok(self.note_versions(schema_versions(conn, op)?))
    }

    /// Whether the database has the hold log: known without SQL on a current schema, and
    /// looked up on an older one.
    fn has_hold_log(&self, conn: &Connection, op: &str) -> Result<bool, QueueError> {
        Ok(self.is_current(conn, op)? || has_table(conn, op, HOLD_LOG_TABLE)?)
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>, QueueError> {
        self.conn
            .lock()
            .map_err(|_| QueueError::backend("SqliteQueueStore: mutex poisoned"))
    }

    /// Run `body` in one transaction, committing when it returns `Ok` and rolling back
    /// when it returns an error.
    fn transaction<T>(
        &self,
        op: &str,
        behavior: TransactionBehavior,
        body: impl FnOnce(&Connection) -> Result<T, QueueError>,
    ) -> Result<T, QueueError> {
        let conn = self.lock()?;
        let tx =
            Transaction::new_unchecked(&conn, behavior).map_err(db_err(op, "begin transaction"))?;
        let value = body(&tx)?;
        tx.commit().map_err(db_err(op, "commit"))?;
        Ok(value)
    }

    /// A read transaction, so an item and its child rows are read from one snapshot.
    fn read<T>(
        &self,
        op: &str,
        body: impl FnOnce(&Connection) -> Result<T, QueueError>,
    ) -> Result<T, QueueError> {
        self.transaction(op, TransactionBehavior::Deferred, body)
    }

    /// A `BEGIN IMMEDIATE` transaction, which takes SQLite's write lock up front so a
    /// read-then-write in one method can't interleave with another connection's.
    fn write<T>(
        &self,
        op: &str,
        body: impl FnOnce(&Connection) -> Result<T, QueueError>,
    ) -> Result<T, QueueError> {
        self.transaction(op, TransactionBehavior::Immediate, body)
    }

    /// Run `body` on the item's current claim, in a write transaction, when `claim` is
    /// still that claim. `body` returns `None`, having written nothing, to report `claim`
    /// as stale.
    fn fenced<T>(
        &self,
        op: &str,
        claim: &Claim,
        body: impl FnOnce(&Connection, Claim) -> Result<Option<T>, QueueError>,
    ) -> Result<Fenced<T>, QueueError> {
        self.write(op, |conn| {
            let key = claim.item.to_string();
            let current = claim_rows(conn, op, Select::One(&key))?
                .pop()
                .map(|(_, row)| claim_from(claim.item, row, &child_at(op, "claim row", &key)))
                .transpose()?
                .filter(|current| same_grant(current, claim));
            let Some(current) = current else {
                return Ok(Fenced::Stale);
            };
            Ok(body(conn, current)?.map_or(Fenced::Stale, Fenced::Applied))
        })
    }

    /// Apply `change` to the current claim's lease or run and stamp the item's
    /// `updated_at`, when `claim` is still that claim. Writes only those two rows, and
    /// doesn't bump the revision.
    fn update_claim(
        &self,
        op: &str,
        claim: &Claim,
        now: DateTime<Utc>,
        change: impl FnOnce(&mut Claim),
    ) -> Result<Fenced<Claim>, QueueError> {
        self.fenced(op, claim, |conn, mut current| {
            change(&mut current);
            let key = claim.item.to_string();
            let items = conn
                .execute(
                    "UPDATE runkon_queue_items SET updated_at = ?2 WHERE id = ?1",
                    params![key, sqlite_time(truncate(now))],
                )
                .map_err(db_err(op, "write the item"))?;
            if items == 0 {
                return Ok(None);
            }
            conn.execute(
                "UPDATE runkon_queue_claims SET lease_until = ?2, run_id = ?3 \
                 WHERE item_id = ?1",
                params![key, sqlite_time(current.lease_until), current.run_id],
            )
            .map_err(db_err(op, "write the claim"))?;
            Ok(Some(current))
        })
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
        self.write(&op, |conn| {
            if let Some(existing) = load_item(conn, &op, &item.id)? {
                return Ok(existing);
            }
            if let Some(key) = &item.unique_key {
                if let Some(holder) = key_holder(conn, &op, key)? {
                    return load_item(conn, &op, &holder)?.ok_or(QueueError::NotFound(holder));
                }
            }
            let position = match item.position {
                Some(position) => position,
                None => {
                    let max: Option<i64> = conn
                        .query_row("SELECT MAX(position) FROM runkon_queue_items", [], |r| {
                            r.get(0)
                        })
                        .map_err(db_err(&op, "read the highest position"))?;
                    max.map_or(0, |max| max.saturating_add(1))
                }
            };
            let stored = item.into_item(position, now);
            save_item(conn, &op, &stored)?;
            raise_wake(conn, &op)?;
            Ok(stored)
        })
    }

    fn enqueue_at(
        &self,
        items: Vec<NewItem<serde_json::Value>>,
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        let Some(batch) = EnqueueBatch::new(items)? else {
            return Ok(Vec::new());
        };
        let op = format!("enqueue_at {} items", batch.size());
        self.write(&op, |conn| {
            let stored = read_positions(conn, &op)?;
            let open_keys = read_open_keys(conn, &op, &batch.keys())?;
            let plan = batch.plan(&stored, open_keys, &place, now, |preparatory| {
                find_first_unstarted(conn, &op, preparatory, now)
            })?;
            move_items(conn, &op, &plan.moved, now)?;
            for item in &plan.new {
                save_item(conn, &op, item)?;
            }
            if !plan.moved.is_empty() || !plan.new.is_empty() {
                raise_wake(conn, &op)?;
            }
            let by_id: HashMap<ItemId, StoredItem> = load_items(conn, &op, Select::All)?
                .into_iter()
                .map(|item| (item.id, item))
                .collect();
            plan.ids
                .iter()
                .map(|id| by_id.get(id).cloned().ok_or(QueueError::NotFound(*id)))
                .collect()
        })
    }

    fn reposition(
        &self,
        items: &[ItemId],
        place: Placement,
        now: DateTime<Utc>,
    ) -> Result<Vec<StoredItem>, QueueError> {
        let op = format!("reposition {} items", items.len());
        self.write(&op, |conn| {
            let stored = read_positions(conn, &op)?;
            let moves = reposition_moves(&stored, items, &place, |preparatory| {
                find_first_unstarted(conn, &op, preparatory, now)
            })?;
            move_items(conn, &op, &moves, now)?;
            if !moves.is_empty() {
                raise_wake(conn, &op)?;
            }
            list_items(conn, &op, Select::All)
        })
    }

    fn get(&self, id: &ItemId) -> Result<Option<StoredItem>, QueueError> {
        let op = format!("get item {id}");
        self.read(&op, |conn| load_item(conn, &op, id))
    }

    fn list(&self) -> Result<Vec<StoredItem>, QueueError> {
        let op = "list";
        self.read(op, |conn| list_items(conn, op, Select::All))
    }

    fn list_open(&self) -> Result<Vec<StoredItem>, QueueError> {
        let op = "list_open";
        self.read(op, |conn| list_items(conn, op, Select::Open))
    }

    fn update(
        &self,
        item: &StoredItem,
        now: DateTime<Utc>,
    ) -> Result<Fenced<StoredItem>, QueueError> {
        item.validate()?;
        let op = format!("update item {}", item.id);
        self.write(&op, |conn| {
            let stored = load_item(conn, &op, &item.id)?.ok_or(QueueError::NotFound(item.id))?;
            if stored.revision != item.revision {
                return Ok(Fenced::Stale);
            }
            if let Some(key) = item.open_key() {
                if let Some(holder) = key_holder(conn, &op, key)?.filter(|h| *h != item.id) {
                    return Err(QueueError::KeyTaken {
                        key: key.to_string(),
                        holder,
                    });
                }
            }
            let wake = wakes(&stored, item);
            let mut next = item.clone();
            next.claim = stored.claim;
            next.claim_generation = stored.claim_generation;
            next.created_at = stored.created_at;
            next.revision = stored.revision + 1;
            next.updated_at = truncate(now);
            save_item(conn, &op, &next)?;
            if wake {
                raise_wake(conn, &op)?;
            }
            Ok(Fenced::Applied(next))
        })
    }

    fn remove(&self, id: &ItemId) -> Result<bool, QueueError> {
        let op = format!("remove item {id}");
        self.write(&op, |conn| {
            // An item holding on this one with `after` may start now.
            let removed = delete_item(conn, &op, id)?;
            if removed {
                raise_wake(conn, &op)?;
            }
            Ok(removed)
        })
    }

    fn remove_unchanged(
        &self,
        items: &[ItemRevision],
        now: DateTime<Utc>,
    ) -> Result<RemoveOutcome, QueueError> {
        if items.is_empty() {
            return Ok(RemoveOutcome::Removed);
        }
        let op = format!("remove_unchanged {} items", items.len());
        self.write(&op, |conn| {
            let ids: Vec<ItemId> = items.iter().map(|given| given.id).collect();
            let stored = read_standings(conn, &op, &ids)?;
            let blocks = remove_blocks(items, now, |id| {
                let (revision, claim) = stored.get(id)?;
                Some((*revision, claim.as_ref()))
            });
            if !blocks.is_empty() {
                return Ok(RemoveOutcome::Blocked(blocks));
            }
            let mut removed = false;
            for given in items {
                removed |= delete_item(conn, &op, &given.id)?;
            }
            if removed {
                raise_wake(conn, &op)?;
            }
            Ok(RemoveOutcome::Removed)
        })
    }

    fn claim(
        &self,
        id: &ItemId,
        claimant: &Claimant,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Claimed, QueueError> {
        let op = format!("claim item {id}");
        self.write(&op, |conn| {
            let mut item = load_item(conn, &op, id)?.ok_or(QueueError::NotFound(*id))?;
            // claim_on validates the lease before it changes anything. The item is written
            // back even when the claim is refused: an expired claim may have been recorded.
            let claimed = claim::claim_on(&mut item, claimant, lease, now)?;
            save_item(conn, &op, &item)?;
            Ok(claimed)
        })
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
        self.fenced(&op, claim, |conn, _| {
            let Some(mut item) = load_item(conn, &op, &claim.item)? else {
                return Ok(None);
            };
            let Some(ended) = claim::end_claim_on(&mut item, end, now) else {
                return Ok(None);
            };
            save_item(conn, &op, &item)?;
            Ok(Some(ended))
        })
    }

    fn reap_expired_claims(&self, now: DateTime<Utc>) -> Result<Vec<ClaimEnded>, QueueError> {
        let op = "reap_expired_claims";
        self.write(op, |conn| {
            let before = sqlite_time(truncate(now));
            let mut reaped = Vec::new();
            for mut item in load_items(conn, op, Select::Expired(&before))? {
                if let Some(ended) = claim::expire_claim_on(&mut item, now) {
                    save_item(conn, &format!("{op}: item {}", item.id), &item)?;
                    reaped.push(ended);
                }
            }
            reaped.sort_by_key(|ended| ended.item);
            Ok(reaped)
        })
    }

    fn remembered(
        &self,
        subject: &str,
        phase: &PhaseName,
    ) -> Result<Option<RememberedResult>, QueueError> {
        let op = result_op(subject, phase);
        let rows = self.read(&op, |conn| {
            query_all(
                conn,
                &op,
                "read the result",
                "SELECT fingerprint, outcome, run_id, recorded_at FROM runkon_queue_results \
                 WHERE subject = ?1 AND phase = ?2",
                params![subject, phase.as_str()],
                |r| read_result_row(r, 0),
            )
        })?;
        rows.into_iter()
            .next()
            .map(|row| result_from(subject, phase, row))
            .transpose()
    }

    fn remembered_many(
        &self,
        subjects: &[&str],
        phase: &PhaseName,
    ) -> Result<BTreeMap<String, Result<RememberedResult, QueueError>>, QueueError> {
        if subjects.is_empty() {
            return Ok(BTreeMap::new());
        }
        let op = format!(
            "remembered results of {} subjects in phase {phase}",
            subjects.len()
        );
        // One JSON array, so the number of subjects isn't limited by SQLite's bound
        // parameters.
        let keys = to_json(subjects, &op, "the subjects")?;
        let rows = self.read(&op, |conn| {
            query_all(
                conn,
                &op,
                "read the results",
                "SELECT subject, fingerprint, outcome, run_id, recorded_at \
                 FROM runkon_queue_results \
                 WHERE subject IN (SELECT value FROM json_each(?1)) AND phase = ?2",
                params![keys, phase.as_str()],
                // A column that can't be read fails only its own subject's entry.
                |r| Ok((r.get::<_, String>(0)?, read_result_row(r, 1))),
            )
        })?;
        Ok(rows
            .into_iter()
            .map(|(subject, row)| {
                let result = row
                    .map_err(db_err(&result_op(&subject, phase), "read the result"))
                    .and_then(|row| result_from(&subject, phase, row));
                (subject, result)
            })
            .collect())
    }

    fn remember(&self, result: &RememberedResult) -> Result<(), QueueError> {
        let op = format!(
            "remember subject {:?} in phase {}",
            result.subject, result.phase
        );
        let outcome = to_value(&result.outcome, &op, "the outcome")?;
        let outcome_kind = serde_tag(&outcome, "outcome", &op, "an outcome")?;
        let outcome = to_json(&outcome, &op, "the outcome")?;
        self.write(&op, |conn| {
            conn.execute(
                "INSERT INTO runkon_queue_results \
                 (subject, phase, fingerprint, outcome_kind, outcome, run_id, recorded_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) \
                 ON CONFLICT (subject, phase) DO UPDATE SET \
                   fingerprint = excluded.fingerprint, outcome_kind = excluded.outcome_kind, \
                   outcome = excluded.outcome, run_id = excluded.run_id, \
                   recorded_at = excluded.recorded_at",
                params![
                    result.subject,
                    result.phase.as_str(),
                    result.fingerprint,
                    outcome_kind,
                    outcome,
                    result.run_id,
                    sqlite_time(truncate(result.recorded_at)),
                ],
            )
            .map_err(db_err(&op, "write the result"))?;
            Ok(())
        })
    }

    fn forget(&self, subject: &str) -> Result<usize, QueueError> {
        let op = format!("forget subject {subject:?}");
        self.write(&op, |conn| {
            conn.execute(
                "DELETE FROM runkon_queue_results WHERE subject = ?1",
                params![subject],
            )
            .map_err(db_err(&op, "delete the results"))
        })
    }
}

/// One `runkon_queue_results` row, as read, without its key.
struct ResultRow {
    fingerprint: String,
    outcome: String,
    run_id: Option<String>,
    recorded_at: String,
}

/// Read `fingerprint, outcome, run_id, recorded_at` from column `first` on.
fn read_result_row(r: &Row<'_>, first: usize) -> rusqlite::Result<ResultRow> {
    Ok(ResultRow {
        fingerprint: r.get(first)?,
        outcome: r.get(first + 1)?,
        run_id: r.get(first + 2)?,
        recorded_at: r.get(first + 3)?,
    })
}

/// What an error about one remembered result calls it.
fn result_op(subject: &str, phase: &PhaseName) -> String {
    format!("remembered result of subject {subject:?} in phase {phase}")
}

fn result_from(
    subject: &str,
    phase: &PhaseName,
    row: ResultRow,
) -> Result<RememberedResult, QueueError> {
    let at = format!("SQLite queue store: {}", result_op(subject, phase));
    Ok(RememberedResult {
        subject: subject.to_string(),
        phase: phase.clone(),
        fingerprint: row.fingerprint,
        outcome: from_json(&row.outcome, &format!("{at}: outcome"))?,
        run_id: row.run_id,
        recorded_at: parse_time(&row.recorded_at, &format!("{at}: recorded_at"))?,
    })
}

/// The record and token of a runner row, read by column name.
fn record_from_row(
    r: &rusqlite::Row<'_>,
) -> rusqlite::Result<Result<(RunnerRecord, String), QueueError>> {
    let runner_id: String = r.get("runner_id")?;
    let label = r.get("label")?;
    let token = r.get("token")?;
    let generation = r.get("generation")?;
    let started: String = r.get("started_at")?;
    let beat: String = r.get("heartbeat_at")?;
    let until: String = r.get("lease_until")?;
    let stopped: Option<String> = r.get("stopped_at")?;
    let stop_requested = r.get("stop_requested")?;
    let holds: String = r.get("holds")?;
    let stop_delivered = r.get("stop_delivered")?;
    let drop_holds_requested = r.get("drop_holds_requested")?;
    let start_holds: String = r.get("start_holds")?;
    let parse = || {
        let at = format!("runner row of {runner_id:?}");
        let record = RunnerRecord {
            generation: u64_from_sql(generation, &at)?,
            started_at: parse_time(&started, &at)?,
            heartbeat_at: parse_time(&beat, &at)?,
            lease_until: parse_time(&until, &at)?,
            stopped_at: stopped.map(|s| parse_time(&s, &at)).transpose()?,
            stop_requested,
            stop_delivered,
            holds: from_json::<Vec<PoolHold>>(&holds, &at)?,
            drop_holds_requested,
            start_holds: from_json::<Vec<StartHold>>(&start_holds, &at)?,
            // Kept in its own table: the caller fills it.
            paused: None,
            runner_id,
            label,
        };
        Ok((record, token))
    };
    Ok(parse())
}

/// The runner record and its token, if a runner ever started.
fn runner_row(conn: &Connection, op: &str) -> Result<Option<(RunnerRecord, String)>, QueueError> {
    let rows = query_all(
        conn,
        op,
        "read the runner",
        &format!("SELECT {RUNNER_COLUMNS} FROM runkon_queue_runner WHERE id = 'runner'"),
        [],
        record_from_row,
    )?;
    rows.into_iter().next().transpose()
}

/// A [`PauseAllow`] as stored: the columns `allow` (which phases may start) and
/// `allow_started_runs`.
fn allow_columns(allow: PauseAllow) -> (&'static str, bool) {
    let phases = if allow.finish_phases() {
        "finish_phases"
    } else {
        "nothing"
    };
    (phases, allow.started_runs())
}

fn allow_from(phases: &str, started_runs: bool, at: &str) -> Result<PauseAllow, QueueError> {
    match (phases, started_runs) {
        ("nothing", false) => Ok(PauseAllow::Nothing),
        ("finish_phases", false) => Ok(PauseAllow::FinishPhases),
        ("nothing", true) => Ok(PauseAllow::StartedRuns),
        ("finish_phases", true) => Ok(PauseAllow::StartedRunsAndFinishPhases),
        (other, _) => Err(QueueError::backend(format!(
            "{at}: unknown pause allow {other:?}"
        ))),
    }
}

/// A [`GateDeath`] as stored.
fn gate_death_text(death: GateDeath) -> &'static str {
    match death {
        GateDeath::Waiting => "waiting",
        GateDeath::Resumed => "resumed",
    }
}

fn gate_death_from(text: &str, at: &str) -> Result<GateDeath, QueueError> {
    match text {
        "waiting" => Ok(GateDeath::Waiting),
        "resumed" => Ok(GateDeath::Resumed),
        other => Err(QueueError::backend(format!(
            "{at}: unknown gate death state {other:?}"
        ))),
    }
}

/// Delete `run_id`'s gate death. Returns whether it had one.
fn delete_gate_death(conn: &Connection, op: &str, run_id: &str) -> Result<bool, QueueError> {
    let n = conn
        .execute(
            "DELETE FROM runkon_queue_gate_deaths WHERE run_id = ?1",
            params![run_id],
        )
        .map_err(db_err(op, "delete the gate death"))?;
    Ok(n > 0)
}

/// The pause stored, if any.
fn pause_row(conn: &Connection, op: &str) -> Result<Option<Pause>, QueueError> {
    let rows = query_all(
        conn,
        op,
        "read the pause",
        "SELECT reason, since, until, allow, allow_started_runs \
         FROM runkon_queue_runner_pause WHERE id = 'pause'",
        [],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, bool>(4)?,
            ))
        },
    )?;
    let Some((reason, since, until, allow, started_runs)) = rows.into_iter().next() else {
        return Ok(None);
    };
    let at = "runner pause row";
    Ok(Some(Pause {
        reason,
        since: parse_time(&since, at)?,
        until: until.map(|u| parse_time(&u, at)).transpose()?,
        allow: allow_from(&allow, started_runs, at)?,
    }))
}

/// The runner record and its token, carrying the stored pause, if a runner ever started.
fn runner_with_pause(
    conn: &Connection,
    op: &str,
) -> Result<Option<(RunnerRecord, String)>, QueueError> {
    let Some((mut record, token)) = runner_row(conn, op)? else {
        return Ok(None);
    };
    record.paused = pause_row(conn, op)?;
    Ok(Some((record, token)))
}

/// Write the record of a runner that takes the lease, and its token, over the one row.
fn insert_runner(
    conn: &Connection,
    op: &str,
    record: &RunnerRecord,
    token: &str,
) -> Result<(), QueueError> {
    conn.execute(
        &format!(
            "INSERT OR REPLACE INTO runkon_queue_runner (id, {RUNNER_COLUMNS}) \
             VALUES ('runner', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)"
        ),
        params![
            record.runner_id,
            record.label,
            token,
            u64_to_sql(record.generation, op, "generation")?,
            sqlite_time(record.started_at),
            sqlite_time(record.heartbeat_at),
            sqlite_time(record.lease_until),
            record.stopped_at.map(sqlite_time),
            record.stop_requested,
            to_json(&record.holds, op, "holds")?,
            record.stop_delivered,
            record.drop_holds_requested,
            to_json(&record.start_holds, op, "start holds")?,
        ],
    )
    .map_err(db_err(op, "write the runner"))?;
    Ok(())
}

/// Write back the runner record read in this transaction, whose stored start holds are
/// `stored`. The columns an acquire sets for good are left alone, and so are the start holds
/// when they didn't change: the list can be long, and every heartbeat comes here.
fn update_runner(
    conn: &Connection,
    op: &str,
    record: &RunnerRecord,
    stored: &[StartHold],
) -> Result<(), QueueError> {
    conn.execute(
        "UPDATE runkon_queue_runner SET heartbeat_at = ?1, lease_until = ?2, stopped_at = ?3, \
         stop_requested = ?4, holds = ?5, stop_delivered = ?6, drop_holds_requested = ?7 \
         WHERE id = 'runner'",
        params![
            sqlite_time(record.heartbeat_at),
            sqlite_time(record.lease_until),
            record.stopped_at.map(sqlite_time),
            record.stop_requested,
            to_json(&record.holds, op, "holds")?,
            record.stop_delivered,
            record.drop_holds_requested,
        ],
    )
    .map_err(db_err(op, "write the runner"))?;
    if record.start_holds != stored {
        conn.execute(
            "UPDATE runkon_queue_runner SET start_holds = ?1 WHERE id = 'runner'",
            params![to_json(&record.start_holds, op, "start holds")?],
        )
        .map_err(db_err(op, "write the start holds"))?;
    }
    Ok(())
}

/// The hold log's table. A database not yet migrated to version 11 lacks it: the runner's
/// writes then log nothing rather than fail.
const HOLD_LOG_TABLE: &str = "runkon_queue_hold_log";

/// Log the change of the stored holds from `before` to `after` at `now` in the hold log,
/// inside the write's transaction: open an entry for each pool that entered, unless it has
/// an open one, and close the open entry of each pool that left.
fn log_holds(
    store: &SqliteQueueStore,
    conn: &Connection,
    op: &str,
    before: &[PoolHold],
    after: &[PoolHold],
    now: DateTime<Utc>,
) -> Result<(), QueueError> {
    if before == after || !store.has_hold_log(conn, op)? {
        return Ok(());
    }
    let mut stmt = conn
        .prepare("SELECT pool FROM runkon_queue_hold_log WHERE ended_at IS NULL")
        .map_err(db_err(op, "read the open hold log entries"))?;
    let open_pools = stmt
        .query_map([], |row| row.get::<_, String>(0).map(PoolKey::new))
        .and_then(|rows| rows.collect::<rusqlite::Result<Vec<PoolKey>>>())
        .map_err(db_err(op, "read the open hold log entries"))?;
    let plan = hold_log_plan(before, after, &open_pools);
    let now = sqlite_time(now);
    for pool in plan.close {
        conn.execute(
            "UPDATE runkon_queue_hold_log SET ended_at = ?2 \
             WHERE pool = ?1 AND ended_at IS NULL",
            params![pool.as_str(), now],
        )
        .map_err(db_err(op, "close a hold log entry"))?;
    }
    for hold in plan.open {
        conn.execute(
            "INSERT INTO runkon_queue_hold_log (id, pool, reason, since) \
             VALUES (?1, ?2, ?3, ?4)",
            params![
                ulid::Ulid::new().to_string(),
                hold.pool.as_str(),
                hold.reason,
                now
            ],
        )
        .map_err(db_err(op, "open a hold log entry"))?;
    }
    Ok(())
}

/// Close every open entry of the hold log at `now`, inside the write's transaction.
fn close_hold_log(
    store: &SqliteQueueStore,
    conn: &Connection,
    op: &str,
    now: DateTime<Utc>,
) -> Result<(), QueueError> {
    if !store.has_hold_log(conn, op)? {
        return Ok(());
    }
    conn.execute(
        "UPDATE runkon_queue_hold_log SET ended_at = ?1 WHERE ended_at IS NULL",
        params![sqlite_time(now)],
    )
    .map_err(db_err(op, "close the hold log"))?;
    Ok(())
}

/// What a fenced runner write logs in the hold log.
enum HoldLogWrite {
    /// The change of the stored holds, at this time.
    Change(DateTime<Utc>),
    /// Every open entry closed, at this time.
    CloseAll(DateTime<Utc>),
}

impl SqliteQueueStore {
    /// Run `body` on the runner record `lease` fences, in a write transaction, write the
    /// record back, and log its holds as `hold_log` says; [`Fenced::Stale`] when the lease
    /// isn't current or was released.
    fn fenced_runner<T>(
        &self,
        op: &str,
        lease: &RunnerLease,
        hold_log: HoldLogWrite,
        body: impl FnOnce(&mut RunnerRecord) -> T,
    ) -> Result<Fenced<T>, QueueError> {
        self.write(op, |conn| {
            let Some((mut record, token)) = runner_with_pause(conn, op)? else {
                return Ok(Fenced::Stale);
            };
            if !record.is_leased_by(&token, lease) {
                return Ok(Fenced::Stale);
            }
            let stored = record.start_holds.clone();
            let held_before = record.holds.clone();
            let value = body(&mut record);
            update_runner(conn, op, &record, &stored)?;
            match hold_log {
                HoldLogWrite::Change(now) => {
                    log_holds(self, conn, op, &held_before, &record.holds, now)?;
                }
                HoldLogWrite::CloseAll(now) => close_hold_log(self, conn, op, now)?,
            }
            Ok(Fenced::Applied(value))
        })
    }

    /// Apply `ask` to the runner record at `now`, in a write transaction, and write the
    /// record back when it returns `true`, raising the wake counter too when `wake`.
    /// `false`, writing nothing, with no record.
    fn ask_runner(
        &self,
        op: &str,
        now: DateTime<Utc>,
        ask: impl FnOnce(&mut RunnerRecord, DateTime<Utc>) -> bool,
        wake: bool,
    ) -> Result<bool, QueueError> {
        let now = truncate(now);
        self.write(op, |conn| {
            let Some((mut record, _)) = runner_row(conn, op)? else {
                return Ok(false);
            };
            let stored = record.start_holds.clone();
            if !ask(&mut record, now) {
                return Ok(false);
            }
            update_runner(conn, op, &record, &stored)?;
            if wake {
                raise_wake(conn, op)?;
            }
            Ok(true)
        })
    }
}

impl RunnerStore for SqliteQueueStore {
    fn acquire_runner(
        &self,
        info: &RunnerInfo,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<RunnerClaim, QueueError> {
        let op = "acquire_runner";
        self.write(op, |conn| {
            let previous = runner_row(conn, op)?;
            let pause = pause_row(conn, op)?;
            let previous = previous.as_ref().map(|(r, _)| r);
            Ok(
                match acquire_runner_on(previous, info, lease, now, pause.as_ref())? {
                    Ok((record, token)) => {
                        insert_runner(conn, op, &record, &token)?;
                        // A takeover ends the holds of the runner before.
                        close_hold_log(self, conn, op, record.started_at)?;
                        RunnerClaim::Granted(RunnerLease::of(&record, token))
                    }
                    Err(live) => RunnerClaim::Held(live),
                },
            )
        })
    }

    fn heartbeat(
        &self,
        lease: &RunnerLease,
        ttl: Duration,
        holds: &[PoolHold],
        start_holds: &[StartHold],
        now: DateTime<Utc>,
    ) -> Result<Fenced<RunnerBeat>, QueueError> {
        let now = truncate(now);
        let until = claim::lease_until(now, ttl)?;
        self.fenced_runner("heartbeat", lease, HoldLogWrite::Change(now), |record| {
            let pause = record.paused.clone();
            record.beat(lease, until, now, holds, start_holds, pause.as_ref())
        })
    }

    fn request_stop(&self, now: DateTime<Utc>) -> Result<bool, QueueError> {
        self.ask_runner("request_stop", now, RunnerRecord::ask_stop, false)
    }

    fn cancel_stop(&self, now: DateTime<Utc>) -> Result<bool, QueueError> {
        self.ask_runner("cancel_stop", now, RunnerRecord::cancel_stop, false)
    }

    fn drop_holds(&self, now: DateTime<Utc>) -> Result<bool, QueueError> {
        // The runner drops its admission holds at its next poll: wake it for that.
        self.ask_runner("drop_holds", now, RunnerRecord::ask_drop_holds, true)
    }

    fn release_runner(
        &self,
        lease: &RunnerLease,
        now: DateTime<Utc>,
    ) -> Result<Fenced<()>, QueueError> {
        let now = truncate(now);
        self.fenced_runner(
            "release_runner",
            lease,
            HoldLogWrite::CloseAll(now),
            |record| {
                record.release(now);
            },
        )
    }

    fn runner(&self) -> Result<Option<RunnerRecord>, QueueError> {
        let op = "runner";
        self.read(op, |conn| {
            Ok(runner_with_pause(conn, op)?.map(|(record, _)| record))
        })
    }

    fn set_paused(
        &self,
        paused: Option<Pause>,
        now: DateTime<Utc>,
    ) -> Result<Option<Pause>, QueueError> {
        let op = "set_paused";
        let paused = Pause::prepare(paused, now)?;
        self.write(op, |conn| {
            let previous = pause_row(conn, op)?;
            let changed = match &paused {
                Some(pause) => {
                    let (allow, started_runs) = allow_columns(pause.allow);
                    conn.execute(
                        "INSERT OR REPLACE INTO runkon_queue_runner_pause \
                         (id, reason, since, until, allow, allow_started_runs) \
                         VALUES ('pause', ?1, ?2, ?3, ?4, ?5)",
                        params![
                            pause.reason,
                            sqlite_time(pause.since),
                            pause.until.map(sqlite_time),
                            allow,
                            started_runs,
                        ],
                    )
                    .map_err(db_err(op, "write the pause"))?
                }
                None => conn
                    .execute(
                        "DELETE FROM runkon_queue_runner_pause WHERE id = 'pause'",
                        [],
                    )
                    .map_err(db_err(op, "clear the pause"))?,
            };
            // A pause ended or changed may let items start; a new one costs one idle poll.
            if changed > 0 {
                raise_wake(conn, op)?;
            }
            Ok(previous)
        })
    }

    fn pause(&self) -> Result<Option<Pause>, QueueError> {
        let op = "pause";
        self.read(op, |conn| pause_row(conn, op))
    }

    fn run_resumes(&self, run_id: &str) -> Result<u32, QueueError> {
        let op = format!("run_resumes of run {run_id}");
        self.read(&op, |conn| {
            let rows = query_all(
                conn,
                &op,
                "read the count",
                "SELECT resumes FROM runkon_queue_run_resumes WHERE run_id = ?1",
                params![run_id],
                |r| r.get::<_, i64>(0),
            )?;
            rows.into_iter()
                .next()
                .map_or(Ok(0), |n| u32_from_sql(n, &op))
        })
    }

    fn record_resume(&self, run_id: &str, now: DateTime<Utc>) -> Result<u32, QueueError> {
        let op = format!("record_resume of run {run_id}");
        self.write(&op, |conn| {
            conn.execute(
                "INSERT INTO runkon_queue_run_resumes (run_id, resumes, last_resumed_at) \
                 VALUES (?1, 1, ?2) \
                 ON CONFLICT (run_id) DO UPDATE SET resumes = resumes + 1, \
                 last_resumed_at = excluded.last_resumed_at",
                params![run_id, sqlite_time(truncate(now))],
            )
            .map_err(db_err(&op, "count the resume"))?;
            delete_gate_death(conn, &op, run_id)?;
            let n: i64 = conn
                .query_row(
                    "SELECT resumes FROM runkon_queue_run_resumes WHERE run_id = ?1",
                    params![run_id],
                    |r| r.get(0),
                )
                .map_err(db_err(&op, "read the count"))?;
            u32_from_sql(n, &op)
        })
    }

    fn clear_resumes(&self, run_id: &str) -> Result<bool, QueueError> {
        let op = format!("clear_resumes of run {run_id}");
        self.write(&op, |conn| {
            let n = conn
                .execute(
                    "DELETE FROM runkon_queue_run_resumes WHERE run_id = ?1",
                    params![run_id],
                )
                .map_err(db_err(&op, "delete the count"))?;
            let died_at_gate = delete_gate_death(conn, &op, run_id)?;
            Ok(n > 0 || died_at_gate)
        })
    }

    fn gate_death(&self, run_id: &str) -> Result<Option<GateDeath>, QueueError> {
        let op = format!("gate_death of run {run_id}");
        self.read(&op, |conn| {
            let rows = query_all(
                conn,
                &op,
                "read the gate death",
                "SELECT state FROM runkon_queue_gate_deaths WHERE run_id = ?1",
                params![run_id],
                |r| r.get::<_, String>(0),
            )?;
            rows.first()
                .map(|state| gate_death_from(state, &op))
                .transpose()
        })
    }

    fn set_gate_death(
        &self,
        run_id: &str,
        death: Option<GateDeath>,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        let op = format!("set_gate_death of run {run_id}");
        self.write(&op, |conn| {
            let Some(death) = death else {
                delete_gate_death(conn, &op, run_id)?;
                return Ok(());
            };
            conn.execute(
                "INSERT INTO runkon_queue_gate_deaths (run_id, state, recorded_at) \
                 VALUES (?1, ?2, ?3) \
                 ON CONFLICT (run_id) DO UPDATE SET state = excluded.state, \
                 recorded_at = excluded.recorded_at",
                params![run_id, gate_death_text(death), sqlite_time(truncate(now))],
            )
            .map_err(db_err(&op, "store the gate death"))?;
            Ok(())
        })
    }

    /// `true` when the database has the hold log (queue schema version 11); `false` when it
    /// hasn't, or it can't be read. Runs no SQL once the store has seen the current schema.
    fn records_hold_log(&self) -> bool {
        let op = "records_hold_log";
        if self.schema_current.load(Ordering::Relaxed) {
            return true;
        }
        match self.read(op, |conn| self.has_hold_log(conn, op)) {
            Ok(has) => has,
            Err(e) => {
                tracing::warn!("{op}: could not read the schema: {e}");
                false
            }
        }
    }

    fn hold_log(
        &self,
        pool: &PoolKey,
        since: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<Vec<HoldLogEntry>, QueueError> {
        let op = format!("hold_log of pool {pool}");
        self.read(&op, |conn| {
            if !self.has_hold_log(conn, &op)? {
                return Ok(Vec::new());
            }
            let rows: Vec<(String, String, String, String, Option<String>)> = query_all(
                conn,
                &op,
                "read the hold log",
                "SELECT id, pool, reason, since, ended_at FROM runkon_queue_hold_log \
                 WHERE pool = ?1 AND since < ?3 AND (ended_at IS NULL OR ended_at > ?2) \
                 ORDER BY since, id",
                params![
                    pool.as_str(),
                    sqlite_time(truncate(since)),
                    sqlite_time(truncate(until))
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )?;
            rows.into_iter()
                .map(|(id, pool, reason, since, ended_at)| {
                    let at = format!("runkon_queue_hold_log {id}");
                    Ok(HoldLogEntry {
                        since: parse_time(&since, &at)?,
                        ended_at: ended_at.map(|t| parse_time(&t, &at)).transpose()?,
                        id,
                        pool: PoolKey::new(pool),
                        reason,
                    })
                })
                .collect()
        })
    }
}

impl SchemaStore for SqliteQueueStore {
    fn schema_version(&self) -> Result<SchemaVersions, QueueError> {
        let conn = self.lock()?;
        let versions = schema_versions(&conn, "schema_version")?;
        // What it finds, either way: a database whose version went back (a test rolling
        // one back by hand) is looked up again from the next call.
        self.schema_current
            .store(versions.is_current(), Ordering::Relaxed);
        Ok(versions)
    }

    /// Refuse a newer schema, then add the columns an older database's tables lack, create
    /// the missing tables and indexes, and record versions 1 (the queue tables), 2 (the
    /// runner tables), 3 (the runner pause), 4 (the remembered results), 5 (the gate
    /// deaths), 6 (the columns for started runs under a pause, a delivered stop and dropped
    /// holds), 7 (the items' unique key), 8 (the runner's start holds), 9 (the wake counter,
    /// `runkon_wake`), 10 (the items' base conflicts), 11 (the hold log), 12 (the phase an `after` hold keeps back), 13 (the items'
    /// send-backs) and 14 (the index on the open holds of the hold log), in one transaction.
    /// Upgrades a database of any earlier version and keeps its rows. Idempotent.
    fn migrate(&self) -> Result<(), QueueError> {
        let op = "migrate";
        self.write(op, |conn| {
            refuse_newer_schema(conn, op)?;
            // Before the DDL, whose index on unique_key needs the column.
            add_missing_columns(conn, op)?;
            conn.execute_batch(QUEUE_SCHEMA_DDL)
                .map_err(db_err(op, "create the tables"))?;
            runkon_pool::create_wake_table(conn).map_err(db_err(op, "create the wake counter"))?;
            for (version, description) in MIGRATIONS {
                conn.execute(
                    "INSERT OR IGNORE INTO runkon_queue_schema_versions \
                     (version, description, applied_at) VALUES (?1, ?2, ?3)",
                    params![version, description, sqlite_time(Utc::now())],
                )
                .map_err(db_err(op, "record the schema version"))?;
            }
            Ok(())
        })?;
        // Committed: every table now exists.
        self.schema_current.store(true, Ordering::Relaxed);
        Ok(())
    }
}

/// Setup shared with the integration tests.
#[cfg(test)]
#[path = "../tests/support/sqlite.rs"]
mod test_support;

#[cfg(test)]
mod tests {
    use super::test_support::{in_memory, migrated, record_newer_version};
    use super::*;
    use crate::park::ParkReason;
    use crate::remember::RememberedOutcome;
    use crate::test_util::t0;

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

    /// The tables each migration after the first added.
    const ADDED_TABLES: [(i64, &[&str]); 7] = [
        (2, &["runkon_queue_runner", "runkon_queue_run_resumes"]),
        (3, &["runkon_queue_runner_pause"]),
        (4, &["runkon_queue_results"]),
        (5, &["runkon_queue_gate_deaths"]),
        (10, &["runkon_queue_base_conflicts"]),
        (11, &["runkon_queue_hold_log"]),
        (13, &["runkon_queue_send_backs"]),
    ];

    /// The number of tables a current database has.
    const CURRENT_TABLES: i64 = 14;

    /// The index version 7 added.
    const UNIQUE_KEY_INDEX: &str = "idx_runkon_queue_items_unique_key";

    /// The index version 14 added, on the hold log's open entries.
    const OPEN_HOLDS_INDEX: &str = "idx_runkon_queue_hold_log_open";

    /// Whether the database has the index `name`.
    fn has_index(conn: &Arc<Mutex<Connection>>, name: &str) -> bool {
        conn.lock()
            .unwrap()
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = ?1)",
                [name],
                |r| r.get(0),
            )
            .unwrap()
    }

    /// Turn a current database back into one a build of schema `version` left.
    fn roll_back(conn: &Arc<Mutex<Connection>>, store: &SqliteQueueStore, version: i64) {
        let mut expected = CURRENT_TABLES;
        for (_, tables) in ADDED_TABLES.iter().filter(|(added, _)| *added > version) {
            for table in *tables {
                conn.lock()
                    .unwrap()
                    .execute_batch(&format!("DROP TABLE {table}"))
                    .unwrap();
                expected -= 1;
            }
        }
        {
            let conn = conn.lock().unwrap();
            if version < 14 {
                // Gone already with its table below version 11.
                conn.execute_batch(&format!("DROP INDEX IF EXISTS {OPEN_HOLDS_INDEX}"))
                    .unwrap();
            }
            if version < 9 {
                // Not a `runkon_queue_` table, so `expected` doesn't count it.
                conn.execute_batch("DROP TABLE runkon_wake").unwrap();
            }
            if version < 7 {
                // Before its column: SQLite refuses to drop an indexed one.
                conn.execute_batch(&format!("DROP INDEX {UNIQUE_KEY_INDEX}"))
                    .unwrap();
            }
            for (_, table, column, _) in ADDED_COLUMNS.iter().filter(|(v, ..)| *v > version) {
                // Gone already when the older version lacks the table.
                if has_column(&conn, "test", table, column).unwrap() {
                    conn.execute_batch(&format!("ALTER TABLE {table} DROP COLUMN {column}"))
                        .unwrap();
                }
            }
        }
        conn.lock()
            .unwrap()
            .execute(
                "DELETE FROM runkon_queue_schema_versions WHERE version > ?1",
                [version],
            )
            .unwrap();
        assert_eq!(table_count(conn), expected);
        let versions = store.schema_version().unwrap();
        assert_eq!(versions.stored, Some(version));
        assert!(!versions.is_current());
    }

    /// The columns of `table`: name, type, whether it is `NOT NULL`, and its default.
    fn columns(
        conn: &Arc<Mutex<Connection>>,
        table: &str,
    ) -> Vec<(String, String, bool, Option<String>)> {
        query_all(
            &conn.lock().unwrap(),
            "test",
            "read the columns",
            "SELECT name, type, \"notnull\", dflt_value FROM pragma_table_info(?1) ORDER BY cid",
            [table],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap()
    }

    /// Every table, the unique key's index and the open holds' index are there, with the columns of a fresh
    /// database, and every version is recorded, once each.
    fn assert_current(conn: &Arc<Mutex<Connection>>, store: &SqliteQueueStore) {
        assert_eq!(table_count(conn), CURRENT_TABLES);
        let fresh = in_memory();
        migrated(&fresh);
        for (_, table, column, _) in ADDED_COLUMNS {
            let found = columns(conn, table);
            assert!(found.iter().any(|(name, ..)| name == column), "{found:?}");
            assert_eq!(found, columns(&fresh, table), "{table}");
        }
        assert!(has_index(conn, UNIQUE_KEY_INDEX));
        assert!(has_index(conn, OPEN_HOLDS_INDEX));
        assert_eq!(count(conn, "runkon_wake"), 1, "the wake counter's one row");
        let all: Vec<i64> = (1..=QUEUE_SCHEMA_VERSION).collect();
        assert_eq!(version_rows(conn), all);
        assert!(store.schema_version().unwrap().is_current());
    }

    /// A migrated database with a version row from a newer build added.
    fn newer_database() -> Arc<Mutex<Connection>> {
        let conn = in_memory();
        migrated(&conn);
        record_newer_version(&conn.lock().unwrap());
        conn
    }

    #[test]
    fn an_unreadable_items_row_id_names_the_operation_and_the_row() {
        let error = item_id_at("list", "not-an-id").unwrap_err().to_string();
        assert!(
            error.contains(
                "SQLite queue store: list: items row of item not-an-id: \
                 unreadable item id \"not-an-id\""
            ),
            "{error}"
        );
    }

    fn new_item() -> NewItem<serde_json::Value> {
        NewItem::new(serde_json::json!({"n": 1}), vec!["run".into()])
    }

    fn message<T: std::fmt::Debug>(result: Result<T, QueueError>) -> String {
        result.unwrap_err().to_string()
    }

    /// An item with a row in every child table: parked, held after another item, claimed,
    /// with one failed attempt, a base conflict and a send-back (set before the park).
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
            phase: Some("run".into()),
            since: t0(),
        });
        edited
            .set_base_conflict(vec!["src/lib.rs".into(), "Cargo.toml".into()], t0())
            .unwrap();
        edited.send_backs.push(SendBack::stored(
            "finish".into(),
            "run".into(),
            Some("r1".into()),
            t0(),
            SendBackReason::new("base_moved", "the base moved")
                .with_details(serde_json::json!({ "files": ["src/lib.rs"] }))
                .starting(SendBackStart::Fresh),
            true,
        ));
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
        let conn = in_memory();
        let store = SqliteQueueStore::open_checked(Arc::clone(&conn)).unwrap();
        assert_eq!(table_count(&conn), 0);
        assert_eq!(store.schema_version().unwrap().stored, None);
    }

    #[test]
    fn migrate_twice_records_one_version() {
        let conn = in_memory();
        let store = migrated(&conn);
        store.migrate().unwrap();
        assert_current(&conn, &store);
    }

    #[test]
    fn migrate_upgrades_a_version_1_database_and_keeps_its_items() {
        let conn = in_memory();
        let store = migrated(&conn);
        let item = store.enqueue(new_item(), t0()).unwrap();
        roll_back(&conn, &store, 1);

        store.migrate().unwrap();
        assert_current(&conn, &store);
        assert_eq!(store.get(&item.id).unwrap(), Some(item));
        assert_eq!(store.run_resumes("r").unwrap(), 0);
        assert_eq!(store.record_resume("r", t0()).unwrap(), 1);
    }

    #[test]
    fn migrate_upgrades_a_version_2_database_and_keeps_its_runner() {
        let conn = in_memory();
        let store = migrated(&conn);
        let info = RunnerInfo::new("host");
        assert!(matches!(
            store.acquire_runner(&info, Duration::seconds(60), t0()),
            Ok(RunnerClaim::Granted(_))
        ));
        roll_back(&conn, &store, 2);

        store.migrate().unwrap();
        assert_current(&conn, &store);
        let record = store.runner().unwrap().expect("the runner row is kept");
        assert_eq!(record.runner_id, info.id);
        assert_eq!(record.paused, None);
        let pause = Pause::new("release", t0());
        assert_eq!(store.set_paused(Some(pause.clone()), t0()).unwrap(), None);
        assert_eq!(store.pause().unwrap(), Some(pause));
    }

    fn remembered_park() -> RememberedResult {
        RememberedResult {
            subject: "ticket-1".into(),
            phase: "check".into(),
            fingerprint: "v1".into(),
            outcome: RememberedOutcome::Park {
                kind: "questions".into(),
                reason: "which page?".into(),
            },
            run_id: Some("r".into()),
            recorded_at: t0(),
        }
    }

    #[test]
    fn migrate_upgrades_a_version_3_database_and_keeps_its_rows() {
        let conn = in_memory();
        let store = migrated(&conn);
        let item = item_with_children(&store);
        let pause = Pause::new("release", t0());
        store.set_paused(Some(pause.clone()), t0()).unwrap();
        roll_back(&conn, &store, 3);

        store.migrate().unwrap();
        assert_current(&conn, &store);
        // A version 3 database has no base-conflict or send-back table, so neither.
        // Nor a phase on the hold: it holds whichever phase starts next.
        let item = StoredItem {
            base_conflict: None,
            send_backs: Vec::new(),
            after: item.after.map(|after| After {
                phase: None,
                ..after
            }),
            ..item
        };
        assert_eq!(store.get(&item.id).unwrap(), Some(item));
        assert_eq!(store.pause().unwrap(), Some(pause));
        let result = remembered_park();
        store.remember(&result).unwrap();
        assert_eq!(
            store.remembered("ticket-1", &"check".into()).unwrap(),
            Some(result)
        );
    }

    #[test]
    fn migrate_upgrades_a_version_4_database_and_keeps_its_resume_counts() {
        let conn = in_memory();
        let store = migrated(&conn);
        store.record_resume("r", t0()).unwrap();
        store.record_resume("r", t0()).unwrap();
        roll_back(&conn, &store, 4);

        store.migrate().unwrap();
        assert_current(&conn, &store);
        assert_eq!(store.run_resumes("r").unwrap(), 2);
        assert_eq!(store.gate_death("r").unwrap(), None);
        store
            .set_gate_death("r", Some(GateDeath::Waiting), t0())
            .unwrap();
        assert_eq!(store.gate_death("r").unwrap(), Some(GateDeath::Waiting));
        assert_eq!(store.run_resumes("r").unwrap(), 2);
    }

    #[test]
    fn migrate_upgrades_a_version_5_database_and_keeps_its_runner_and_pause() {
        let conn = in_memory();
        let store = migrated(&conn);
        let info = RunnerInfo::new("host");
        let claim = store.acquire_runner(&info, Duration::seconds(60), t0());
        let Ok(RunnerClaim::Granted(lease)) = claim else {
            panic!("expected a grant, got {claim:?}");
        };
        let pause = Pause::new("release", t0()).allowing(PauseAllow::FinishPhases);
        store.set_paused(Some(pause.clone()), t0()).unwrap();
        roll_back(&conn, &store, 5);

        store.migrate().unwrap();
        assert_current(&conn, &store);
        let record = store.runner().unwrap().expect("the runner row is kept");
        assert_eq!(record.runner_id, info.id);
        assert!(!record.stop_delivered && !record.drop_holds_requested);
        assert_eq!(record.paused, Some(pause));

        let pause = Pause::new("release", t0()).allowing(PauseAllow::StartedRunsAndFinishPhases);
        store.set_paused(Some(pause.clone()), t0()).unwrap();
        assert_eq!(store.pause().unwrap(), Some(pause));
        assert!(store.request_stop(t0()).unwrap());
        assert!(store.drop_holds(t0()).unwrap());
        assert!(store.runner().unwrap().unwrap().drop_holds_requested);
        let beat = store
            .heartbeat(&lease, Duration::seconds(60), &[], &[], t0())
            .unwrap()
            .applied()
            .expect("the lease still holds");
        assert!(beat.stop_requested && beat.drop_holds);
        assert!(store.runner().unwrap().unwrap().stop_delivered);
    }

    #[test]
    fn migrate_upgrades_a_version_6_database_and_then_enforces_keys() {
        let conn = in_memory();
        let store = migrated(&conn);
        let item = item_with_children(&store);
        // A version 6 database has no base-conflict or send-back table, so neither.
        // Nor a phase on a hold: it holds whichever phase starts next.
        let unmarked = |item: StoredItem| StoredItem {
            base_conflict: None,
            send_backs: Vec::new(),
            after: item.after.map(|after| After {
                phase: None,
                ..after
            }),
            ..item
        };
        let before: Vec<StoredItem> = store.list().unwrap().into_iter().map(unmarked).collect();
        roll_back(&conn, &store, 6);

        store.migrate().unwrap();
        assert_current(&conn, &store);
        assert_eq!(store.list().unwrap(), before);

        // A key set on an item stored before the upgrade.
        let mut keyed = unmarked(item);
        keyed.unique_key = Some("ticket-1".into());
        let keyed = store.update(&keyed, t0()).unwrap().applied().unwrap();
        let again = new_item().with_unique_key("ticket-1");
        assert_eq!(store.enqueue(again, t0()).unwrap(), keyed);
        assert_eq!(store.list().unwrap().len(), before.len());
    }

    fn acquired(store: &SqliteQueueStore) -> RunnerLease {
        let info = RunnerInfo::new("host");
        let claim = store.acquire_runner(&info, Duration::seconds(60), t0());
        let Ok(RunnerClaim::Granted(lease)) = claim else {
            panic!("expected a grant, got {claim:?}");
        };
        lease
    }

    fn beat(
        store: &SqliteQueueStore,
        lease: &RunnerLease,
        holds: &[PoolHold],
        start_holds: &[StartHold],
    ) {
        assert!(store
            .heartbeat(lease, Duration::seconds(60), holds, start_holds, t0())
            .unwrap()
            .is_applied());
    }

    fn start_hold(reason: &str) -> StartHold {
        StartHold {
            item: ItemId::new(),
            phase: "run".into(),
            reason: reason.into(),
        }
    }

    /// What 0.20.0-alpha leaves.
    #[test]
    fn migrate_upgrades_a_version_7_database_and_keeps_its_runner_and_holds() {
        let conn = in_memory();
        let store = migrated(&conn);
        let lease = acquired(&store);
        let holds = [PoolHold {
            pool: "agent".into(),
            until: None,
            reason: "usage limit".into(),
        }];
        beat(&store, &lease, &holds, &[]);
        let before = store.runner().unwrap();
        roll_back(&conn, &store, 7);

        store.migrate().unwrap();
        assert_current(&conn, &store);
        let record = store.runner().unwrap().expect("the runner row is kept");
        assert_eq!(record.holds, holds);
        assert!(record.start_holds.is_empty());
        assert_eq!(Some(record), before);

        let held = [start_hold("a merge is going on")];
        beat(&store, &lease, &holds, &held);
        assert_eq!(store.runner().unwrap().unwrap().start_holds, held);
    }

    /// What 0.21.0-alpha leaves: every table but the wake counter.
    #[test]
    fn migrate_upgrades_a_version_8_database_and_creates_the_wake_counter() {
        let conn = in_memory();
        let store = migrated(&conn);
        store.enqueue(new_item(), t0()).unwrap();
        let lease = acquired(&store);
        beat(&store, &lease, &[], &[]);
        let items = store.list_open().unwrap();
        let runner = store.runner().unwrap();
        roll_back(&conn, &store, 8);

        store.migrate().unwrap();
        assert_current(&conn, &store);
        assert_eq!(count(&conn, "runkon_wake WHERE id = 1 AND count = 0"), 1);
        assert_eq!(store.list_open().unwrap(), items);
        assert_eq!(store.runner().unwrap(), runner);
    }

    /// What 0.22.0-alpha leaves: every table but the base conflicts.
    #[test]
    fn migrate_upgrades_a_version_9_database_and_reads_its_items_with_no_base_conflict() {
        let conn = in_memory();
        let store = migrated(&conn);
        let mut item = store.enqueue(new_item(), t0()).unwrap();
        item.advance(t0()).unwrap();
        let item = store.update(&item, t0()).unwrap().applied().unwrap();
        roll_back(&conn, &store, 9);
        assert_eq!(table_count(&conn), CURRENT_TABLES - 3);

        store.migrate().unwrap();
        assert_current(&conn, &store);
        let read = store.get(&item.id).unwrap().expect("the item is kept");
        assert_eq!(read.base_conflict, None);
        assert_eq!(read, item);

        let mut marked = read;
        marked
            .set_base_conflict(vec!["src/lib.rs".into()], t0())
            .unwrap();
        let marked = store.update(&marked, t0()).unwrap().applied().unwrap();
        assert_eq!(store.get(&item.id).unwrap(), Some(marked));
        assert_eq!(count(&conn, "runkon_queue_base_conflicts"), 1);
    }

    fn pool_hold(pool: &str) -> PoolHold {
        PoolHold {
            pool: PoolKey::new(pool),
            until: None,
            reason: "usage limit".into(),
        }
    }

    /// What a version 10 build leaves: every table but the hold log. Its runner keeps
    /// beating, logging nothing, until the database is migrated; then holds are logged.
    #[test]
    fn migrate_upgrades_a_version_10_database_with_the_hold_log() {
        let conn = in_memory();
        let store = migrated(&conn);
        let lease = acquired(&store);
        roll_back(&conn, &store, 10);
        assert_eq!(table_count(&conn), CURRENT_TABLES - 2);
        assert!(!store.records_hold_log());

        beat(&store, &lease, &[pool_hold("agents")], &[]);
        let pool = PoolKey::new("agents");
        let window = (t0(), t0() + Duration::days(1));
        assert!(store
            .hold_log(&pool, window.0, window.1)
            .unwrap()
            .is_empty());
        let runner = store.runner().unwrap();

        store.migrate().unwrap();
        assert_current(&conn, &store);
        assert!(store.records_hold_log());
        assert_eq!(store.runner().unwrap(), runner);
        beat(&store, &lease, &[], &[]);
        beat(&store, &lease, &[pool_hold("agents")], &[]);
        let log = store.hold_log(&pool, window.0, window.1).unwrap();
        assert_eq!(log.len(), 1);
        assert!(log[0].ended_at.is_none());
    }

    thread_local! {
        /// The SQL traced on this thread, so tests running in parallel don't mix.
        static TRACED: std::cell::RefCell<Vec<String>> =
            const { std::cell::RefCell::new(Vec::new()) };
    }

    fn record_statement(sql: &str) {
        TRACED.with_borrow_mut(|traced| traced.push(sql.to_string()));
    }

    /// Run `f` with every statement on `conn` traced: its result and the SQL it ran.
    fn traced<T>(conn: &Arc<Mutex<Connection>>, f: impl FnOnce() -> T) -> (T, Vec<String>) {
        TRACED.with_borrow_mut(Vec::clear);
        conn.lock().unwrap().trace(Some(record_statement));
        let out = f();
        conn.lock().unwrap().trace(None);
        // SQLite's legacy trace turned the recorder's profile callback off; turn it back on.
        runkon_test_support::sql::record_shared(conn);
        (out, TRACED.with_borrow_mut(std::mem::take))
    }

    /// A migrated store knows it has the hold log: telling so runs no SQL, and its writes
    /// and reads of the log look for no table and read no schema version.
    #[test]
    fn a_migrated_store_looks_up_no_table_for_the_hold_log() {
        let conn = in_memory();
        let store = migrated(&conn);
        let lease = acquired(&store);
        let (records, sql) = traced(&conn, || store.records_hold_log());
        assert!(records);
        assert!(sql.is_empty(), "{sql:#?}");

        let pool = PoolKey::new("agents");
        // The entry opens and closes at `t0`, so the window starts before it.
        let window = (t0() - Duration::days(1), t0() + Duration::days(1));
        let (log, sql) = traced(&conn, || {
            beat(&store, &lease, &[pool_hold("agents")], &[]);
            beat(&store, &lease, &[], &[]);
            store.hold_log(&pool, window.0, window.1).unwrap()
        });
        assert_eq!(log.len(), 1, "{log:?}");
        assert!(log[0].ended_at.is_some(), "{log:?}");
        assert!(
            sql.iter().any(|s| s.contains("runkon_queue_hold_log")),
            "{sql:#?}"
        );
        let lookups: Vec<&String> = sql
            .iter()
            .filter(|s| {
                (s.contains("sqlite_master") && !s.contains("runkon_wake"))
                    || s.contains("table_info")
                    || s.contains("runkon_queue_schema_versions")
            })
            .collect();
        assert!(lookups.is_empty(), "{lookups:#?}");
    }

    /// A store opened before another store migrates the database finds the hold log at
    /// its next call.
    #[test]
    fn a_store_notices_a_migration_another_store_made() {
        let conn = in_memory();
        let store = migrated(&conn);
        roll_back(&conn, &store, 10);
        let opened = SqliteQueueStore::open_checked(Arc::clone(&conn)).unwrap();
        assert!(!opened.records_hold_log());
        store.migrate().unwrap();
        assert!(opened.records_hold_log());
        let (records, sql) = traced(&conn, || opened.records_hold_log());
        assert!(records);
        assert!(sql.is_empty(), "{sql:#?}");
    }

    /// What 0.25.0-alpha leaves (schema 11): no send-backs table, and no phase on an `after`
    /// hold. Its holds read back with no phase once migrated, and a hold on a phase is kept.
    #[test]
    fn migrate_upgrades_a_version_11_database_and_keeps_its_after_holds() {
        let conn = in_memory();
        let store = migrated(&conn);
        let other = store.enqueue(new_item(), t0()).unwrap();
        let phases = vec!["check".into(), "run".into()];
        let mut item = store
            .enqueue(NewItem::new(serde_json::json!({"n": 2}), phases), t0())
            .unwrap();
        item.after = Some(After {
            item: other.id,
            then: None,
            phase: None,
            since: t0(),
        });
        let item = store.update(&item, t0()).unwrap().applied().unwrap();
        roll_back(&conn, &store, 11);
        assert_eq!(table_count(&conn), CURRENT_TABLES - 1);
        assert!(!has_column(&conn.lock().unwrap(), "test", "runkon_queue_after", "phase").unwrap());

        store.migrate().unwrap();
        assert_current(&conn, &store);
        let read = store.get(&item.id).unwrap().expect("the item is kept");
        assert_eq!(
            read.after.as_ref().map(|a| (a.item, a.phase.clone())),
            Some((other.id, None))
        );
        assert_eq!(read, item);

        let mut phased = read;
        phased.after.as_mut().unwrap().phase = Some("run".into());
        let phased = store.update(&phased, t0()).unwrap().applied().unwrap();
        let back = store.get(&item.id).unwrap().unwrap();
        assert_eq!(back.after.unwrap().phase, Some(PhaseName::new("run")));
        assert_eq!(
            store.list_open().unwrap().iter().find(|i| i.id == item.id),
            Some(&phased)
        );
    }

    /// What the last release leaves (schema 12): every table but the send-backs. Its items
    /// read back with none, and a send-back is stored once the database is migrated.
    #[test]
    fn migrate_upgrades_a_version_12_database_and_reads_its_items_with_no_send_backs() {
        let conn = in_memory();
        let store = migrated(&conn);
        let plan = vec!["check".into(), "run".into(), "finish".into()];
        let mut item = store
            .enqueue(NewItem::new(serde_json::json!({"n": 1}), plan), t0())
            .unwrap();
        item.advance(t0()).unwrap();
        let item = store.update(&item, t0()).unwrap().applied().unwrap();
        roll_back(&conn, &store, 12);
        assert_eq!(table_count(&conn), CURRENT_TABLES - 1);

        store.migrate().unwrap();
        assert_current(&conn, &store);
        let read = store.get(&item.id).unwrap().expect("the item is kept");
        assert!(read.send_backs.is_empty());
        assert_eq!(read, item);

        let phases = crate::Phases::new(vec![
            crate::PhaseDef::new("check", "check-ticket", "check"),
            crate::PhaseDef::new("run", "ticket-to-pr", "agent"),
            crate::PhaseDef::new("finish", "verify-and-merge", "merge"),
        ])
        .unwrap();
        let mut sent = read;
        sent.phase = PhaseState::in_phase("finish", crate::PhaseStep::Waiting);
        sent.send_back(
            &phases,
            &"run".into(),
            SendBackReason::new("base_moved", "the base moved"),
            t0(),
        )
        .unwrap();
        let sent = store.update(&sent, t0()).unwrap().applied().unwrap();
        assert_eq!(sent.send_backs.len(), 1);
        assert_eq!(store.get(&item.id).unwrap(), Some(sent));
        assert_eq!(count(&conn, "runkon_queue_send_backs"), 1);
    }

    /// Every row of the hold log: id, pool, reason, since and end, by id.
    #[allow(clippy::type_complexity)]
    fn hold_log_rows(
        conn: &Arc<Mutex<Connection>>,
    ) -> Vec<(String, String, String, String, Option<String>)> {
        query_all(
            &conn.lock().unwrap(),
            "test",
            "read the hold log",
            "SELECT id, pool, reason, since, ended_at FROM runkon_queue_hold_log ORDER BY id",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .unwrap()
    }

    /// What the last release leaves (schema 13): every table, but no index on the hold
    /// log's open entries. Its ended and open entries are kept, and the index is added.
    #[test]
    fn migrate_upgrades_a_version_13_database_and_keeps_its_hold_log() {
        let conn = in_memory();
        let store = migrated(&conn);
        let lease = acquired(&store);
        // Ends one `agents` entry, leaves `reviews` open, and opens a second `agents` one.
        beat(
            &store,
            &lease,
            &[pool_hold("agents"), pool_hold("reviews")],
            &[],
        );
        beat(&store, &lease, &[pool_hold("reviews")], &[]);
        beat(
            &store,
            &lease,
            &[pool_hold("agents"), pool_hold("reviews")],
            &[],
        );
        let before = hold_log_rows(&conn);
        assert_eq!(before.len(), 3, "{before:?}");
        assert_eq!(
            before.iter().filter(|r| r.4.is_some()).count(),
            1,
            "{before:?}"
        );
        assert_eq!(
            before.iter().filter(|r| r.4.is_none()).count(),
            2,
            "{before:?}"
        );
        roll_back(&conn, &store, 13);
        assert_eq!(table_count(&conn), CURRENT_TABLES);
        assert!(!has_index(&conn, OPEN_HOLDS_INDEX));

        store.migrate().unwrap();
        assert_current(&conn, &store);
        assert!(has_index(&conn, OPEN_HOLDS_INDEX));
        let partial: bool = conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT partial FROM pragma_index_list('runkon_queue_hold_log') WHERE name = ?1",
                [OPEN_HOLDS_INDEX],
                |r| r.get(0),
            )
            .unwrap();
        assert!(partial, "the index covers only the open entries");
        assert_eq!(hold_log_rows(&conn), before);

        // The store finds the open entries through the index and ends them.
        beat(&store, &lease, &[], &[]);
        let window = (t0() - Duration::days(1), t0() + Duration::days(1));
        for pool in ["agents", "reviews"] {
            let log = store
                .hold_log(&PoolKey::new(pool), window.0, window.1)
                .unwrap();
            assert!(log.iter().all(|e| e.ended_at.is_some()), "{pool}: {log:?}");
        }
    }

    #[test]
    fn send_backs_are_stored_in_order_with_their_details() {
        let conn = in_memory();
        let store = migrated(&conn);
        let mut item = store.enqueue(new_item(), t0()).unwrap();
        for (n, counted) in [(0, false), (1, true), (2, true)] {
            let reason = SendBackReason::new(format!("k{n}"), format!("t{n}"));
            let reason = match n {
                1 => reason.with_details(serde_json::json!({ "files": ["a.rs"], "n": 1 })),
                _ => reason,
            };
            item.send_backs.push(SendBack::stored(
                "finish".into(),
                "run".into(),
                (n != 2).then(|| format!("r{n}")),
                t0() + Duration::seconds(n),
                reason,
                counted,
            ));
        }
        let stored = store.update(&item, t0()).unwrap().applied().unwrap();
        let read = store.get(&item.id).unwrap().unwrap();
        assert_eq!(read, stored);
        let kinds: Vec<&str> = read
            .send_backs
            .iter()
            .map(|b| b.reason.kind.as_str())
            .collect();
        assert_eq!(kinds, ["k0", "k1", "k2"]);
        assert_eq!(read.send_backs[1].reason.details["n"], 1);
        assert_eq!(read.send_backs[0].reason.details, serde_json::Value::Null);
        assert!(!read.send_backs[0].counted);
        assert_eq!(read.send_backs[2].run_id, None);

        // Fewer records written replace the stored ones.
        let mut fewer = read;
        fewer.send_backs.truncate(1);
        let fewer = store.update(&fewer, t0()).unwrap().applied().unwrap();
        assert_eq!(store.get(&item.id).unwrap(), Some(fewer));
        assert_eq!(count(&conn, "runkon_queue_send_backs"), 1);
    }

    #[test]
    fn start_holds_are_written_only_when_they_change() {
        let conn = in_memory();
        let store = migrated(&conn);
        conn.lock()
            .unwrap()
            .execute_batch(
                "CREATE TABLE start_holds_writes (n INTEGER);
                 CREATE TRIGGER count_start_holds_writes
                 AFTER UPDATE OF start_holds ON runkon_queue_runner
                 BEGIN INSERT INTO start_holds_writes VALUES (1); END;",
            )
            .unwrap();
        let writes = || count(&conn, "start_holds_writes");
        let lease = acquired(&store);
        beat(&store, &lease, &[], &[]);
        assert_eq!(writes(), 0, "none before and none after");

        let held = [start_hold("a"), start_hold("b")];
        for _ in 0..3 {
            beat(&store, &lease, &[], &held);
        }
        assert_eq!(writes(), 1);
        assert!(store.request_stop(t0()).unwrap());
        assert!(store.cancel_stop(t0()).unwrap());
        assert!(store.drop_holds(t0()).unwrap());
        beat(&store, &lease, &[], &held);
        assert_eq!(writes(), 1);
        assert_eq!(store.runner().unwrap().unwrap().start_holds, held);

        beat(&store, &lease, &[], &held[..1]);
        assert_eq!(writes(), 2);
        assert!(store.release_runner(&lease, t0()).unwrap().is_applied());
        assert_eq!(writes(), 3);
        assert!(store.runner().unwrap().unwrap().start_holds.is_empty());
    }

    /// The index holds for a write that goes around the store's own check.
    #[test]
    fn the_index_refuses_a_second_open_item_with_a_key() {
        let conn = in_memory();
        let store = migrated(&conn);
        store
            .enqueue(new_item().with_unique_key("ticket-1"), t0())
            .unwrap();
        let other = store.enqueue(new_item(), t0()).unwrap();
        let set_key = || {
            conn.lock().unwrap().execute(
                "UPDATE runkon_queue_items SET unique_key = 'ticket-1' WHERE id = ?1",
                [other.id.to_string()],
            )
        };
        assert!(set_key().is_err());
        let mut done = other.clone();
        done.close_as_done(t0()).unwrap();
        store.update(&done, t0()).unwrap().applied().unwrap();
        assert_eq!(set_key().unwrap(), 1, "a done item isn't counted");
    }

    #[test]
    fn a_remembered_outcome_is_stored_with_its_kind_and_a_bad_one_is_a_backend_error() {
        let conn = in_memory();
        let store = migrated(&conn);
        store.remember(&remembered_park()).unwrap();
        let kind: String = conn
            .lock()
            .unwrap()
            .query_row("SELECT outcome_kind FROM runkon_queue_results", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(kind, "park");

        conn.lock()
            .unwrap()
            .execute("UPDATE runkon_queue_results SET outcome = '{'", [])
            .unwrap();
        let err = store.remembered("ticket-1", &"check".into()).unwrap_err();
        assert!(matches!(err, QueueError::Backend { .. }), "{err}");
        let msg = err.to_string();
        assert!(msg.contains("ticket-1") && msg.contains("outcome"), "{msg}");
    }

    #[test]
    fn an_unreadable_result_is_an_error_in_its_own_entry_only() {
        let conn = in_memory();
        let store = migrated(&conn);
        let subjects = ["bad-outcome", "bad-time", "bad-type", "good"];
        for subject in subjects {
            let result = RememberedResult {
                subject: subject.into(),
                ..remembered_park()
            };
            store.remember(&result).unwrap();
        }
        for (subject, set) in [
            ("bad-outcome", "outcome = '{'"),
            ("bad-time", "recorded_at = 'yesterday'"),
            ("bad-type", "fingerprint = x'00'"),
        ] {
            let sql = format!("UPDATE runkon_queue_results SET {set} WHERE subject = ?1");
            let changed = conn.lock().unwrap().execute(&sql, [subject]).unwrap();
            assert_eq!(changed, 1, "{subject}");
        }

        let mut results = store.remembered_many(&subjects, &"check".into()).unwrap();
        let good = results.remove("good").unwrap().unwrap();
        assert_eq!(good.subject, "good");
        assert_eq!(good.outcome, remembered_park().outcome);
        assert_eq!(results.len(), 3);
        for (subject, result) in results {
            let err = result.unwrap_err();
            assert!(matches!(err, QueueError::Backend { .. }), "{err}");
            assert!(err.to_string().contains(&subject), "{err}");
            let single = store.remembered(&subject, &"check".into());
            assert_eq!(err.to_string(), message(single), "as `remembered` says it");
        }
    }

    #[test]
    fn remembered_many_reads_nothing_for_an_empty_list() {
        // Without the tables, any read fails.
        let store = SqliteQueueStore::open_checked(in_memory()).unwrap();
        let results = store.remembered_many(&[], &"check".into()).unwrap();
        assert!(results.is_empty());
        let err = store.remembered_many(&["t"], &"check".into()).unwrap_err();
        assert!(matches!(err, QueueError::Backend { .. }), "{err}");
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
        record_newer_version(&Connection::open(&path).unwrap());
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
            schema_current: AtomicBool::new(false),
        };
        assert!(matches!(
            store.migrate(),
            Err(QueueError::NewerSchema { .. })
        ));
        assert_eq!(
            version_rows(&conn),
            (1..=QUEUE_SCHEMA_VERSION + 1).collect::<Vec<_>>()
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
        let conn = in_memory();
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
    fn list_and_reap_give_each_item_its_own_child_rows() {
        let conn = in_memory();
        let store = migrated(&conn);
        let first = item_with_children(&store);
        let second = item_with_children(&store);
        let list = store.list().unwrap();
        assert_eq!(list.len(), 4);
        for item in &list {
            assert_eq!(store.get(&item.id).unwrap().as_ref(), Some(item));
        }
        assert!(list.contains(&first) && list.contains(&second));

        let reaped = store
            .reap_expired_claims(t0() + Duration::seconds(61))
            .unwrap();
        let ids: Vec<ItemId> = reaped.iter().map(|ended| ended.item).collect();
        // Reaped claims are ordered by item id, and ids made in one millisecond need not be
        // in enqueue order.
        let mut expected = vec![first.id, second.id];
        expected.sort();
        assert_eq!(ids, expected);
        for before in [first, second] {
            let after = store.get(&before.id).unwrap().unwrap();
            assert_eq!(after.claim, None);
            assert_eq!(after.attempts.len(), 2);
            assert_eq!(after.attempts[0], before.attempts[0]);
            assert_eq!(after.after, before.after);
        }
    }

    #[test]
    fn renewing_and_attaching_a_run_write_only_the_claim_and_updated_at() {
        let conn = in_memory();
        let store = migrated(&conn);
        let before = item_with_children(&store);
        let held = before.claim.clone().unwrap();
        let changes = || conn.lock().unwrap().total_changes();
        let now = t0() + Duration::seconds(5);

        let start = changes();
        let renewed = store
            .renew_claim(&held, Duration::seconds(60), now)
            .unwrap()
            .applied()
            .unwrap();
        assert_eq!(changes() - start, 2);
        let attached = store
            .attach_run(&held, "run-1", now)
            .unwrap()
            .applied()
            .unwrap();
        assert_eq!(changes() - start, 4);
        assert_eq!(attached.lease_until, renewed.lease_until);

        let mut expected = before;
        expected.claim = Some(attached);
        expected.updated_at = now;
        assert_eq!(store.get(&expected.id).unwrap(), Some(expected));

        // A right token with another generation is fenced off, writing nothing.
        let stale = Claim {
            generation: held.generation + 1,
            ..held
        };
        assert!(store.attach_run(&stale, "run-2", now).unwrap().is_stale());
        assert_eq!(changes() - start, 4);
    }

    #[test]
    fn a_reposition_writes_only_the_moved_items_row() {
        let conn = in_memory();
        let store = migrated(&conn);
        let with_children = item_with_children(&store);
        let mut gapped = new_item();
        gapped.position = Some(with_children.position + 10);
        let last = store.enqueue(gapped, t0()).unwrap();
        let mut moving = new_item();
        moving.position = Some(last.position + 1);
        let moving = store.enqueue(moving, t0()).unwrap();
        let changes = || conn.lock().unwrap().total_changes();
        let now = t0() + Duration::seconds(5);

        let start = changes();
        let order = store
            .reposition(&[moving.id], Placement::Before(last.id), now)
            .unwrap();
        // The block fits in the gap: one items row and the wake counter written, no child
        // rows.
        assert_eq!(changes() - start, 2);
        let ids: Vec<ItemId> = order.iter().map(|i| i.id).collect();
        assert_eq!(
            ids.len(),
            4,
            "the item with children holds after one more item"
        );
        assert!(
            ids.ends_with(&[with_children.id, moving.id, last.id]),
            "{ids:?}"
        );
        assert_eq!(store.get(&with_children.id).unwrap(), Some(with_children));
        assert_eq!(
            store.get(&last.id).unwrap().unwrap().revision,
            last.revision
        );
        let moved = store.get(&moving.id).unwrap().unwrap();
        assert_eq!(moved.revision, moving.revision + 1);
        assert_eq!(moved.updated_at, now);
    }

    #[test]
    fn remove_deletes_the_child_rows_with_foreign_keys_off() {
        let conn = in_memory();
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
    fn remove_unchanged_deletes_the_child_rows_with_foreign_keys_off() {
        let conn = in_memory();
        conn.lock()
            .unwrap()
            .pragma_update(None, "foreign_keys", false)
            .unwrap();
        let store = migrated(&conn);
        let given = [
            ItemRevision::of(&item_with_children(&store)),
            ItemRevision::of(&item_with_children(&store)),
        ];
        // Both claims ran out, and weren't reaped.
        let now = t0() + Duration::seconds(61);
        assert!(store.remove_unchanged(&given, now).unwrap().is_removed());
        for table in CHILD_TABLES {
            assert_eq!(count(&conn, table), 0, "{table}");
        }
        assert_eq!(store.list().unwrap().len(), 2, "the items held on stay");
    }

    #[test]
    fn a_sqlite_error_names_the_operation_and_item() {
        // Never migrated, so the tables are missing.
        let store = SqliteQueueStore::open_checked(in_memory()).unwrap();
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
        let conn = in_memory();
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
    fn list_open_never_decodes_a_done_item() {
        let conn = in_memory();
        let store = migrated(&conn);
        let open = item_with_children(&store);
        let mut done = item_with_children(&store);
        let done_id = done.id;
        done.close_as_done(t0()).unwrap();
        store.update(&done, t0()).unwrap().applied().unwrap();

        // Neither the done item's own row nor its attempts can be read any more.
        {
            let conn = conn.lock().unwrap();
            for sql in [
                "UPDATE runkon_queue_items SET payload = '{' WHERE id = ?1",
                "UPDATE runkon_queue_attempts SET started = '!' WHERE item_id = ?1",
            ] {
                assert_eq!(conn.execute(sql, [done_id.to_string()]).unwrap(), 1);
            }
        }
        let msg = message(store.list());
        assert!(msg.contains(&done_id.to_string()), "{msg}");

        let listed = store.list_open().unwrap();
        assert_eq!(listed.len(), 3, "the open item and both items held on");
        assert!(listed.contains(&open), "whole, with its child rows");
        assert!(listed.iter().all(|item| item.id != done_id));
    }

    #[test]
    fn an_unknown_claimant_kind_is_a_backend_error() {
        assert!(matches!(
            claimant_from("robot", "x".into(), "row"),
            Err(QueueError::Backend { .. })
        ));
    }
}
