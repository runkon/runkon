-- The queue tables as 0.25.0-alpha leaves them (queue schema version 11): QUEUE_SCHEMA_DDL at
-- that release, the wake counter its migrate creates, and the version rows it records. Don't
-- change it with the schema.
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

CREATE TABLE IF NOT EXISTS runkon_queue_base_conflicts (
    item_id TEXT NOT NULL PRIMARY KEY
            REFERENCES runkon_queue_items (id) ON DELETE CASCADE,
    files   TEXT NOT NULL,
    since   TEXT NOT NULL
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

CREATE TABLE IF NOT EXISTS runkon_wake (
    id    INTEGER PRIMARY KEY CHECK (id = 1),
    count INTEGER NOT NULL
);
INSERT OR IGNORE INTO runkon_wake (id, count) VALUES (1, 0);

INSERT INTO runkon_queue_schema_versions (version, description, applied_at) VALUES
    (1, 'queue tables', '2026-12-23T00:00:00.000000Z'),
    (2, 'runner tables', '2026-12-23T00:00:00.000000Z'),
    (3, 'runner pause', '2026-12-23T00:00:00.000000Z'),
    (4, 'remembered results', '2026-12-23T00:00:00.000000Z'),
    (5, 'gate deaths', '2026-12-23T00:00:00.000000Z'),
    (6, 'started runs under a pause, stop delivery, dropped holds', '2026-12-23T00:00:00.000000Z'),
    (7, 'unique keys', '2026-12-23T00:00:00.000000Z'),
    (8, 'start holds', '2026-12-23T00:00:00.000000Z'),
    (9, 'the wake counter', '2026-12-23T00:00:00.000000Z'),
    (10, 'base conflicts', '2026-12-23T00:00:00.000000Z'),
    (11, 'hold log', '2026-12-23T00:00:00.000000Z');
