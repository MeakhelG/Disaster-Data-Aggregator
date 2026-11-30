-- ======================================================
-- Result Backend schema — Disaster Data Aggregator
-- ======================================================

CREATE TABLE IF NOT EXISTS raw_events (
    id            BIGSERIAL PRIMARY KEY,
    source        TEXT        NOT NULL,            -- usgs | bmkg | eonet | csv
    source_id     TEXT        NOT NULL,            -- id asli dari sumber
    format        TEXT        NOT NULL,            -- json | xml | csv
    payload       JSONB       NOT NULL,            -- raw payload (as dict)
    fetched_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (source, source_id)
);

CREATE TABLE IF NOT EXISTS disasters (
    id             BIGSERIAL PRIMARY KEY,
    source         TEXT        NOT NULL,
    source_id      TEXT        NOT NULL,
    event_type     TEXT,                           -- earthquake | flood | volcano | ...
    title          TEXT,
    country        TEXT,
    region         TEXT,
    latitude       DOUBLE PRECISION,
    longitude      DOUBLE PRECISION,
    magnitude      DOUBLE PRECISION,               -- utk gempa; NULL utk lain
    severity       TEXT,                           -- low | moderate | high | severe
    occurred_at    TIMESTAMPTZ,
    keywords       TEXT[],                         -- hasil NLP sederhana
    group_key      TEXT,                           -- utk entity-matching antar-sumber
    loaded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (source, source_id)
);

CREATE INDEX IF NOT EXISTS idx_disasters_type       ON disasters (event_type);
CREATE INDEX IF NOT EXISTS idx_disasters_country    ON disasters (country);
CREATE INDEX IF NOT EXISTS idx_disasters_occurred   ON disasters (occurred_at DESC);
CREATE INDEX IF NOT EXISTS idx_disasters_group_key  ON disasters (group_key);

CREATE TABLE IF NOT EXISTS job_log (
    id           BIGSERIAL PRIMARY KEY,
    worker_name  TEXT        NOT NULL,
    stage        TEXT        NOT NULL,       -- extract | transform | load
    routing_key  TEXT,
    source       TEXT,
    status       TEXT        NOT NULL,       -- ok | error
    message      TEXT,
    duration_ms  INTEGER,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
