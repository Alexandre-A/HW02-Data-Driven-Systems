CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.file_registry (
    path          TEXT PRIMARY KEY,
    zone          TEXT NOT NULL,
    source        TEXT NOT NULL,
    arrival_date  DATE NOT NULL,
    size_bytes    BIGINT NOT NULL,
    etag          TEXT,
    format        TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'registered',
    registered_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per query run through `lake query`. The middleware reads latency from here.
CREATE TABLE IF NOT EXISTS ops.query_log (
    id          BIGSERIAL PRIMARY KEY,
    ts          TIMESTAMPTZ NOT NULL DEFAULT now(),
    sql         TEXT NOT NULL,
    sources     TEXT[] NOT NULL,      -- bronze sources the query reads
    duration_ms DOUBLE PRECISION NOT NULL,
    ok          BOOLEAN NOT NULL
);
