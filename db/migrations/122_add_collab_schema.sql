-- 122_add_collab_schema.sql
--
-- State of the local collaboration service (InvestCollab, collab_service.py).
-- The service is the only writer of every table in this schema; nothing else
-- in the repo reads or writes it yet.
--
-- The Google Sheet "協作介面" is a projection of these tables, not the record:
-- if the sheet is damaged, the service rebuilds it from here.
--
-- Design: docs/collab/design_2026-11-15.md (sections 4, 5, 8). Only what phase 1
-- calls is created here; stop-loss fields, rule versions and the owner/handoff
-- columns get their own migrations in the phases that use them.

CREATE SCHEMA IF NOT EXISTS collab;

-- One row per compute round (every 5 minutes). Every input of a report or a
-- judgement is taken from a single snapshot_id, never mixed across times.
CREATE TABLE IF NOT EXISTS collab.snapshot (
    snapshot_id UUID PRIMARY KEY,
    taken_at    TIMESTAMPTZ NOT NULL,
    session     JSONB NOT NULL,
    inputs      JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS snapshot_taken_at_idx ON collab.snapshot (taken_at);

COMMENT ON TABLE collab.snapshot IS
    'One row per compute round. session: trading day, phase, closure source. inputs: array of {id, value, unit, source, data_time, timepoint}; a missing value is JSON null, never 0.';
COMMENT ON COLUMN collab.snapshot.inputs IS
    'id is the data ID quoted by later phases, e.g. TAIEX.last.20261120T1005 or 2891.close.20261113; data_time is when the source wrote the value, not the bucket label.';

-- One row per heartbeat tick (every minute) and per compute round. The
-- watchdog ceiling is set from the duration distribution recorded here.
CREATE TABLE IF NOT EXISTS collab.round_log (
    id          BIGSERIAL PRIMARY KEY,
    kind        TEXT NOT NULL CHECK (kind IN ('heartbeat', 'compute')),
    started_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL,
    duration_ms INTEGER NOT NULL,
    ok          BOOLEAN NOT NULL,
    steps       JSONB NOT NULL,
    snapshot_id UUID REFERENCES collab.snapshot (snapshot_id)
);
CREATE INDEX IF NOT EXISTS round_log_started_at_idx ON collab.round_log (started_at);

COMMENT ON TABLE collab.round_log IS
    'One row per heartbeat tick and per compute round. ok is FALSE when any step failed; the tick still ran to its end, which is what the program heartbeat records.';
COMMENT ON COLUMN collab.round_log.steps IS
    '{step: {"ok": bool, "ms": int, "error": text|null}}, one key per step attempted in that tick.';

-- Latest value of each of the four heartbeats; history lives in round_log.
CREATE TABLE IF NOT EXISTS collab.heartbeat (
    name            TEXT PRIMARY KEY CHECK (name IN ('program', 'feed', 'sheet', 'db')),
    last_ok_at      TIMESTAMPTZ,
    last_attempt_at TIMESTAMPTZ,
    last_error      TEXT
);

COMMENT ON TABLE collab.heartbeat IS
    'program: last tick that ran to its end. feed: newest tw.intraday_quotes.updated_at seen. sheet: last successful write to the sheet. db: last successful write to this database.';

-- Every outbound Telegram message is written here before it is sent.
-- Delivered means the Bot API accepted it and returned message_id.
CREATE TABLE IF NOT EXISTS collab.outbox (
    event_id        UUID PRIMARY KEY,
    kind            TEXT NOT NULL,
    text            TEXT NOT NULL,
    reply_markup    JSONB,
    status          TEXT NOT NULL CHECK (status IN ('pending', 'sending', 'delivered', 'failed', 'expired')),
    attempts        SMALLINT NOT NULL DEFAULT 0,
    restart_resends SMALLINT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL,
    expires_at      TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at         TIMESTAMPTZ,
    message_id      BIGINT,
    last_error      TEXT
);
CREATE INDEX IF NOT EXISTS outbox_due_idx ON collab.outbox (next_attempt_at)
    WHERE status IN ('pending', 'sending', 'failed');

COMMENT ON TABLE collab.outbox IS
    'pending -> sending -> delivered | failed; expired once expires_at passes unsent. Retries every 30s up to 5 attempts; 429 sets next_attempt_at from retry_after. On restart, sending/failed rows still before expires_at are re-sent, at most a capped number of restarts per row (restart_resends).';

-- Small service state: getUpdates offset, "already notified for this outage"
-- markers for the sheet and db heartbeats.
CREATE TABLE IF NOT EXISTS collab.kv (
    key        TEXT PRIMARY KEY,
    value      JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE collab.kv IS
    'Service state that must survive a restart: telegram getUpdates offset, per-alert notified markers.';
