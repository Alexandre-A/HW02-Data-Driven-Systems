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

-- Readers of a Delta table lease the version they read; vacuum keeps those versions' files
-- (lakehouse/leases.py). A lease expires if its reader stops renewing it.
CREATE TABLE IF NOT EXISTS ops.delta_leases (
    holder      TEXT NOT NULL,
    source      TEXT NOT NULL,
    zone        TEXT NOT NULL,
    version     BIGINT NOT NULL,
    expires_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (holder, source, zone)
);

-- Schema drift (lakehouse/drift.py): every schema each source has sent, per file format...
CREATE TABLE IF NOT EXISTS ops.schemas (
    source      TEXT NOT NULL,
    format      TEXT NOT NULL,
    version     INT NOT NULL,
    columns     JSONB NOT NULL,          -- [[name, type], ...] as DuckDB reads them
    first_file  TEXT NOT NULL,
    seen_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source, format, version)
);

-- Per zone: each tenant (and public) has its own reference schema, so one brand's change never
-- moves another's. Rows from before the zone column take the zone of the file that set them.
ALTER TABLE ops.schemas ADD COLUMN IF NOT EXISTS zone TEXT;
UPDATE ops.schemas s SET zone = r.zone FROM ops.file_registry r WHERE s.zone IS NULL AND r.path = s.first_file;
UPDATE ops.schemas SET zone = 'public' WHERE zone IS NULL;
ALTER TABLE ops.schemas ALTER COLUMN zone SET NOT NULL;
ALTER TABLE ops.schemas DROP CONSTRAINT IF EXISTS schemas_pkey;
ALTER TABLE ops.schemas ADD PRIMARY KEY (zone, source, format, version);

-- ... and each change, with the file that brought it.
CREATE TABLE IF NOT EXISTS ops.schema_changes (
    id           BIGSERIAL PRIMARY KEY,
    ts           TIMESTAMPTZ NOT NULL DEFAULT now(),
    path         TEXT NOT NULL REFERENCES ops.file_registry (path),
    source       TEXT NOT NULL,
    format       TEXT NOT NULL,
    change       TEXT NOT NULL CHECK (change IN ('added', 'removed', 'type')),
    column_name  TEXT NOT NULL,
    old_type     TEXT,
    new_type     TEXT
);
-- An admin may quarantine a file (`lake drift reject`: kept in raw/, never read): recorded here.
ALTER TABLE ops.schema_changes ADD COLUMN IF NOT EXISTS resolution  TEXT;   -- rejected (older rows: confirmed)
ALTER TABLE ops.schema_changes ADD COLUMN IF NOT EXISTS resolved_by TEXT;
ALTER TABLE ops.schema_changes ADD COLUMN IF NOT EXISTS resolved_at TIMESTAMPTZ;
-- For a type change: how many of the file's values there are, how many fit the reference type as they
-- are (the rest is rescued in bronze), and how many silver's values.to_type recovers.
ALTER TABLE ops.schema_changes ADD COLUMN IF NOT EXISTS values_total     INT;
ALTER TABLE ops.schema_changes ADD COLUMN IF NOT EXISTS values_converted INT;
ALTER TABLE ops.schema_changes ADD COLUMN IF NOT EXISTS values_fit       INT;   -- fit as they are (the rest is rescued)
-- Files an admin quarantined (`lake drift reject`), with or without a schema change.
CREATE TABLE IF NOT EXISTS ops.quarantine (
    path  TEXT PRIMARY KEY REFERENCES ops.file_registry (path) ON DELETE CASCADE,
    by    TEXT NOT NULL,
    at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- deleting a file from the registry (tests, offboarding) takes its changes with it
ALTER TABLE ops.schema_changes DROP CONSTRAINT IF EXISTS schema_changes_path_fkey;
ALTER TABLE ops.schema_changes ADD CONSTRAINT schema_changes_path_fkey
    FOREIGN KEY (path) REFERENCES ops.file_registry (path) ON DELETE CASCADE;

-- Renames the admin decided (lakehouse/matching.py), per zone, as CONTRACT.md names it: a file's
-- column `from_name` is the source's old `to_name`; silver reads it as such for that zone's rows.
-- to_name NULL: the admin said it is not a rename (not suggested again).
CREATE TABLE IF NOT EXISTS ops.column_mappings (
    zone        TEXT NOT NULL,
    source      TEXT NOT NULL,
    from_name   TEXT NOT NULL,
    to_name     TEXT,
    confidence  DOUBLE PRECISION,
    decided_by  TEXT NOT NULL,
    decided_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (zone, source, from_name)
);

-- Identity is the storage key (see lakehouse/tenants.py): no users table.
DROP TABLE IF EXISTS ops.users;
