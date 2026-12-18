# HW02: Multi-tenant lakehouse

Query files and databases with SQL, right where they are. Files arrive in any format into an S3
object store and can be queried at once, with no load step. The platform also:

- compacts the small files that people actually query into Delta/Parquet, without breaking running queries;
- detects schema changes when a file arrives, and keeps going without stopping ingestion;
- cleans the data (silver) and models it (gold) into one star schema, together with a Postgres CRM;
- keeps tenants apart: each one sees only public data and its own.

Example use case: brands (`nike`, `adidas`) combine public news and pageviews with their private
campaign KPIs (Excel), contracts (PDF) and budgets (CRM) to get numbers such as the cost per 1,000
impressions per athlete and month.

![Dashboard](docs/img/app-dashboard.png)

## Quick start

You need Docker (or Podman) and [uv](https://docs.astral.sh/uv/).

```bash
cp .env.example .env
uv sync
./run.sh
```

`run.sh` starts everything in one terminal: the storage (RustFS), Postgres, the file watcher, the
compaction middleware and the web app. **Ctrl+C stops it all**; the data is kept.

In a second terminal, create demo tenants and data:

```bash
uv run lake tenants add nike --show          # prints the tenant's secret key, once
uv run lake datagen news --files 20
uv run lake datagen kpis --tenant nike --format xlsx --files 3
uv run lake shell                            # SQL over the lake
```

Open the app at http://localhost:8501. Sign in as admin with the RustFS root account from `.env`, or as
a tenant with its key.

## How it works

**1. Arrival.** A file's folder says what it is (`raw/public/news/...` or
`raw/private/tenant_id=nike/kpis/...`) and its extension says how to read it. The watcher records each
new file in Postgres. Nothing is converted. APIs work the same way: `lake api URL --source S` saves the
response as a file.

**2. Bronze.** One view per source (`bronze_news`, `bronze_kpis`, ...) reads the files as delivered, in
any of: jsonl, json, csv, parquet, avro, orc, xml, xlsx, pdf. A new file is visible at the next query.

**3. Compaction.** Many small files make queries slow. When a partition is queried often, is slow and
has many small files, the middleware writes its rows into a Delta table (Parquet) in one atomic step.
The view then reads those rows from Parquet instead of the raw files: same SQL, same result, faster.
Raw files are never deleted. Readers *lease* the version they read, so cleaning up old Parquet files
never pulls data from under a running query.

**4. Schema changes.** Each new file is compared with what its source sent before:

- added or removed columns are accepted;
- a renamed column is suggested as a rename, and the data owner accepts it in the app;
- a value of the wrong type (a number sent as text) is kept in `_rescued_data`, so nothing is lost;
- an unreadable file is quarantined, so it can't break queries.

**5. Silver and gold.** Silver fixes types, drops duplicate deliveries and recognises the same athlete
under different spellings (`"RCS"`, `"R. Silva"`). Gold joins everything, the CRM included, into a star
schema and one view, `gold_overview`, with the business metrics. Every number keeps a list of the files
it came from.

**6. Tenants.** Each tenant has its own storage key, which can only read public data and its own folder.
Its app session only sees its own files, reads the CRM through a database role that shows only its rows,
and accepts read-only SQL. Even a query that names another tenant's file is refused by the storage.

## The web app

| Page | What it does |
|---|---|
| Query | Run SQL on any view you can see |
| Dashboard | Headline numbers and charts from `gold_overview`, and the files behind each row |
| Catalog | Tables by layer, your files, and a lineage graph |
| Upload | Add a file or an API URL to your own folder |
| Schema changes | Decide suggested renames, see the history of changes |
| Activity (admin) | Every query: who, what, how long |

| | |
|---|---|
| ![Query page](docs/img/app-query.png) | ![Schema changes page](docs/img/app-schema-changes.png) |
| ![Lineage graph](docs/img/app-lineage.png) | |

## Commands

| Command | What it does |
|---|---|
| `lake datagen SOURCE [--format F] [--tenant T]` | Create synthetic files |
| `lake api URL --source S` | Save an API response as a file |
| `lake query "SQL"` / `lake shell` | Query the lake |
| `lake drift list` / `reject FILE` | See schema changes / quarantine a file |
| `lake middleware status` / `run` | See partitions / compact automatically |
| `lake tenants add T` / `key T` / `list` | Manage tenants and their keys |
| `lake bench run` / `report` | Run the benchmarks |

Run them as `uv run lake ...`. Compaction thresholds are in `.env` (`COMPACT_*`).

## Benchmarks

`uv run lake bench run` measures the platform through its real code and checks every result. Main
results (one machine, 20 CPUs):

| | Result |
|---|---|
| Small files | same rows in 100× more files: 28× slower; 100× more rows: only 7.7× slower |
| Compaction | 3,000 files: 515 ms raw, 94 ms after compaction; pays off after 3 queries |
| No disruption | 0 failed queries during compaction with leases, 785 of 1,107 without |
| Arrival | a new file is visible in under 1 s |
| Smart policy | only the queried partition gets compacted |
| Layers | gold: 571 ms on raw files, 98 ms after compaction |
| Isolation | 10 of 10 attempts to read another tenant's data were refused |
| Renames | 86% of suggestions are right, 76% of renames are found |
| Many users | 16 users: 131 queries/s by default, 398 queries/s with the CPU shared out |

| | |
|---|---|
| ![Files vs rows](docs/img/bench-e1-e13.png) | ![Failed queries with and without leases](docs/img/bench-e4.png) |
| ![Query time per layer](docs/img/bench-e8.png) | ![Throughput with more users](docs/img/bench-e12.png) |

## Tests

```bash
uv run pytest
```

Integration tests need `./run.sh` running and are skipped without it.

## Project layout

| Path | Contents |
|---|---|
| `lakehouse/` | the platform: arrival, bronze, drift, middleware, silver, gold, access, CLI |
| `app/` | the Streamlit web app |
| `datagen/` | synthetic data generator |
| `ops/`, `postgres/` | database schemas |
| `tests/` | tests |
