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
-- Who ran it (access.py, the app). Empty for `lake query`, which runs with the key in .env.
ALTER TABLE ops.query_log ADD COLUMN IF NOT EXISTS username TEXT;
ALTER TABLE ops.query_log ADD COLUMN IF NOT EXISTS tenant   TEXT;   -- NULL: admin
ALTER TABLE ops.query_log ADD COLUMN IF NOT EXISTS rows     BIGINT;

-- Tenants (brands). Each has its own RustFS user, limited to public data + its own zone.
-- Only the access key is kept: the secret is handed to the tenant once and lives only in RustFS.
CREATE TABLE IF NOT EXISTS ops.tenants (
    tenant_id          TEXT PRIMARY KEY,
    storage_access_key TEXT NOT NULL UNIQUE,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    rotated_at         TIMESTAMPTZ
);
ALTER TABLE ops.tenants DROP COLUMN IF EXISTS storage_secret_enc;   -- older versions kept it, encrypted
ALTER TABLE ops.tenants ADD COLUMN IF NOT EXISTS rotated_at TIMESTAMPTZ;

-- Current version of each Delta table (optimized/<zone>/<source>): the bronze views reopen a table
-- when it changes (a compaction or an optimize).
CREATE TABLE IF NOT EXISTS ops.delta_tables (
    source      TEXT NOT NULL,
    zone        TEXT NOT NULL,
    version     BIGINT NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source, zone)
);

-- Identity is the storage key (see lakehouse/tenants.py): no users table.
DROP TABLE IF EXISTS ops.users;
