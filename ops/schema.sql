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
