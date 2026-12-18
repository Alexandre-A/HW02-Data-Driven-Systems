# HW02 – Multi-tenant lakehouse (Person 1: the platform)

## Requirements

- Docker or Podman, with compose
- [uv](https://docs.astral.sh/uv/) 

## Setup (once)

```bash
cp .env.example .env      # Podman users: read the WEBHOOK_HOST note in it
uv sync
```

## Run

```bash
./run.sh
```

Starts RustFS and Postgres, prepares them (`lake up`), then runs the watcher and the middleware
in this one terminal, each line prefixed `[watch]` or `[middleware]`. **Ctrl+C stops everything**,
containers included; the data stays in their volumes.

Use a second terminal for the rest:

```bash
uv run lake datagen news --files 200 --rows 5    # drop files
uv run lake shell                                # query them
```

Without `run.sh`, run each piece yourself: `docker compose up -d`, `uv run lake up`,
`uv run lake watch`, `uv run lake middleware run`.

## Commands

Run as `uv run lake …`, or just `lake …` after `source .venv/bin/activate`.

| Command | What it does |
|---|---|
| `lake up` | Creates the bucket, subscribes the webhook to `raw/`, applies `ops/schema.sql`. Safe to repeat. |
| `lake datagen SOURCE [--format F] [--files N] [--rows N] [--tenant T] [--drift add\|drop\|type]` | Drops synthetic files into `raw/`. Any source in any format; `--drift` changes the schema. |
| `lake watch` | Registers every file that lands in `raw/` (RustFS webhook) and checks its schema. Catches up on start. |
| `lake drift list [--source S]` / `pending` | Schema changes noticed (column added, removed, new type) and the files waiting for a decision. |
| `lake drift confirm FILE` / `reject FILE` | A file with a type change: back into the views, or quarantined. Admin only. |
| `lake query "SQL"` | Runs one query over the `bronze_<source>` views. |
| `lake shell` | Interactive SQL. Also `.status`, `.compact` / `.optimize <source> <zone> <day>`, `.quit`. |
| `lake middleware status` | Per partition: raw files, size, compacted files; per source: queries and p95; Delta files per partition. |
| `lake middleware compact SOURCE ZONE DAY` | Compacts one partition's raw files into Delta, by hand. |
| `lake middleware optimize SOURCE ZONE DAY` | Rewrites one Delta partition into one file, by hand. |
| `lake middleware run [--once] [--dry-run]` | Compacts, optimizes and vacuums automatically, by the policy below. |
| `lake tenants add T` / `key T` / `list` | Creates a tenant; its secret goes to the clipboard (`--show` prints it). `key` rotates it. Admin only. |
| `lake whoami` | Who the key in `.env` is: admin, or which tenant. `query` and `shell` say it too. |

Sources: `news`, `pageviews` (public); `kpis`, `contracts` (private, per tenant: `nike`, `adidas`).
Formats: `jsonl`, `csv`, `parquet`, `xlsx`, `pdf`.

## How it works

### Arrival

A file's **folder** says what it is: `raw/public/news/…` or `raw/private/tenant_id=nike/kpis/…`.
Its **extension** says how to read it. RustFS calls `lake watch` for each new object, which
records it in `ops.file_registry` (zone, source, format, size, arrival date). Nothing is
converted or moved.

### Reading (bronze)

There is one view per source, `bronze_<source>`, built from the registry. A source can mix formats;
each format has its reader (`lakehouse/bronze.py`, `READERS`):

| Format | Read by |
|---|---|
| jsonl, json, csv, parquet | DuckDB directly, many files at once |
| xlsx | DuckDB's `read_xlsx`, one file at a time |
| pdf | DuckDB fetches the bytes (`read_blob`); our `pdf_text()` parses them at query time |

Every view adds `arrival_date`, `tenant_id` (NULL for public data), `visibility` and
`_source_file` (always the original file in `raw/`). Schemas are **read, not stored**: columns
are the union of all files' columns (`UNION ALL BY NAME`).

Query times shown (and logged to `ops.query_log`) include building the views, because opening
every raw file to learn its columns is part of what reading raw files costs:
`5 rows in 1,104 ms (views 740 + query 364)`.

### Compaction

`compact(source, zone, day)`:

1. reads the partition's raw files and appends them to the Delta table
   `optimized/<zone>/<source>` (partitioned by `arrival_date`) in **one atomic commit**;
2. only then marks those files `compacted` in the registry, in one Postgres transaction.

Each view joins *raw files still `registered`* with *Delta rows whose `_source_file` is
`compacted`*, from one registry read, so a file is read from exactly one place. Raw files are
never moved or deleted, so a query that started before the swap still finishes. Each zone has
its own Delta table: tenants are never mixed.

Each compaction adds files to the Delta table, so its partitions fragment too. `optimize(source,
zone, day)` rewrites one Delta partition into one file in **one commit** (same rows). The old files
stay until `vacuum` deletes them, once no version newer than `COMPACT_VACUUM_HOURS` uses them: a query
that started on the previous version still finishes. `ops.delta_tables` keeps each table's version,
so an open `lake shell` reopens a table when it changes. The views read the files of the current
version (from the Delta log) with DuckDB's `read_parquet`.

### Policy (`lake middleware run`)

A partition is compacted when all four hold. Thresholds come from `.env`:

| Condition | Variables | Default |
|---|---|---|
| **used**: its source was queried recently | `COMPACT_MIN_QUERIES` in `COMPACT_WINDOW_MIN` min | 1 in 60 min |
| **slow**: those queries' p95 | `COMPACT_MIN_P95_MS` | 500 ms |
| **fragmented**: many small raw files | `COMPACT_MIN_FILES`, `COMPACT_MAX_AVG_KB` | 20, avg < 1024 KB |
| **closed**: no new file for a while | `COMPACT_QUIET_MIN` | 5 min |
| how often it checks | `COMPACT_INTERVAL_S` | 30 s |
| then: **optimize** a Delta partition with many files | `COMPACT_DELTA_MIN_FILES` | 10 |
| then: **vacuum** Delta files unused for | `COMPACT_VACUUM_HOURS` | 1 h |

Each decision is printed with its reasons, e.g.
`compact  kpis/nike/2026-12-16: queries 3>=1, p95 2,260>=500ms, files 21>=20, avg 4.9<1024KB, quiet 12>=5min`.

For a quick demo, lower them on the command line:

```bash
COMPACT_WINDOW_MIN=5 COMPACT_MIN_P95_MS=200 COMPACT_QUIET_MIN=0.5 COMPACT_INTERVAL_S=5 uv run lake middleware run
```

### Schema drift

When `lake watch` registers a file, it reads the file's columns (name and type, as DuckDB sees them)
and compares them with the last accepted schema of the same source **and format** (formats type
things differently: an Excel number is a `DOUBLE`, a JSON one a `BIGINT`). The first file sets it.
Each difference goes to `ops.schema_changes`, with the file:

- **added / removed column**: accepted on its own. Views read files by column name, so the column is
  `NULL` where a file doesn't have it; it never leaves the view. The file's schema becomes the new
  version in `ops.schemas`.
- **type change**: one file would change the column's type for the whole view (numbers become
  text). The file becomes **`pending`**: out of every view until an admin decides.
  `lake drift confirm <file>` puts it back (`registered`) and accepts its types;
  `lake drift reject <file>` keeps it out for good (`quarantined`: still in `raw/`, never read).
  A confirmed type change can't be appended to the Delta table, so the policy leaves that partition
  raw (`NOT no type drift`); it stays queryable.

```bash
uv run lake datagen kpis --tenant nike --format csv                 # reference
uv run lake datagen kpis --tenant nike --format csv --drift add     # DRIFT kpis/csv: added channel VARCHAR
uv run lake datagen kpis --tenant nike --format csv --drift type    # DRIFT ... type Impressions BIGINT -> VARCHAR, PENDING
uv run lake drift list                                              # every change (PENDING / confirmed / rejected)
uv run lake drift pending                                           # what waits for an admin
uv run lake drift confirm kpis_..._xxxx.csv                         # or: reject
```

### Tenants

`lake tenants add <t>` creates a RustFS user, `tenant-<t>`, with a generated secret and a policy
that reaches only `raw|optimized/public/` and `raw|optimized/private/tenant_id=<t>/` (uploads: its
own `raw` only). The secret is generated, set in RustFS and copied to the clipboard once (`--show`
prints it): it is **stored nowhere** on our side, `ops.tenants` only maps access keys to tenants.
`lake tenants key <t>` rotates it: a new secret, and the old one stops working at once. Even SQL that names another tenant's file by hand is refused by RustFS (`AccessDenied`):
put the tenant's key in `LAKE_ACCESS_KEY` / `LAKE_SECRET_KEY` and try it.

**Identity is the key.** The CLI uses `LAKE_ACCESS_KEY` / `LAKE_SECRET_KEY` from `.env`, or, when
they are not set, the RustFS root account (`RUSTFS_ROOT_USER` / `RUSTFS_ROOT_PASSWORD`, which the
container also uses). The root account is the admin; a tenant's key identifies that tenant
(`lake whoami`). There are no separate users or passwords. `lake up` and `lake tenants …` need the
admin key; `watch` and `middleware` too, as they read every zone.

Using this to restrict queries (`tenants.whoami()`, then building the views only from `public` and
that tenant's files) is the access layer: Person 2. Until then, a tenant's `lake query` fails with `403` on other tenants'
files rather than hiding them.

## Tests

```bash
uv run pytest
```
They run on local folders, without RustFS or Postgres.
