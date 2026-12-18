"""Compaction: a partition's small raw files become rows of one Delta table (Parquet + log).

Order matters, so that no query sees a file twice or not at all:
1. read the partition's 'registered' files and append them to the Delta table (one atomic commit);
2. only then mark those files 'compacted' in ops.file_registry (one Postgres transaction).
Raw files are never moved or deleted, so a query that started before the swap still finishes.

Each compaction adds files to the Delta table, so its partitions fragment too. optimize() rewrites a
partition's Delta files into one, in one commit. vacuum() then deletes the files no version uses,
except those of versions a reader has leased (leases.py), so a query on an older version finishes.
ops.delta_tables keeps each table's version: the bronze views read that version.
Every writer takes the table's writer lock: one writer per Delta table at a time.
"""
from datetime import date

import duckdb
from deltalake import DeltaTable, write_deltalake

from lakehouse import bronze, leases


def write_delta(duck: duckdb.DuckDBPyConnection, root: str, source: str, zone: str,
                files: list[tuple[str, str]], storage_options: dict | None = None, rescue: dict | None = None) -> int:
    """Append the rows of (format, key) files to the source's Delta table. Returns the new version.
    `rescue` ({key: {column: reference type}}): files that sent a column with another type, read with
    their values rescued exactly as the bronze view reads them (bronze.rescued_sql), so they fit the table."""
    rescue = {f"{root}/{k}": t for k, t in (rescue or {}).items()}
    rows = duck.sql(bronze.files_sql([(fmt, f"{root}/{key}") for fmt, key in files], rescue)).to_arrow_table()
    uri = bronze.optimized_uri(root, zone, source)
    write_deltalake(uri, rows, mode="append", partition_by=["arrival_date"], schema_mode="merge",
                    storage_options=storage_options)
    return DeltaTable(uri, storage_options=storage_options).version()


def compact(duck: duckdb.DuckDBPyConnection, pg, root: str, source: str, zone: str, day: date,
            storage_options: dict | None = None, max_files: int | None = None) -> tuple[int, int | None]:
    """Compact one partition. Returns (files compacted, new Delta version).
    `max_files` caps one commit (e.g. to compact in batches); None compacts them all."""
    with pg.transaction():
        leases.lock_writer(pg, source, zone)
        files = pg.execute(
            "SELECT format, path FROM ops.file_registry "
            "WHERE source = %s AND zone = %s AND arrival_date = %s AND status = 'registered' ORDER BY path LIMIT %s",
            (source, zone, day, max_files),
        ).fetchall()
        readable = [(fmt, key) for fmt, key in files if fmt in bronze.READERS]
        if not readable:
            return 0, None
        rescue = {}
        for path, column, reference in pg.execute(
                "SELECT path, column_name, old_type FROM ops.schema_changes WHERE path = ANY(%s) AND change = 'type'",
                ([key for _, key in readable],)).fetchall():
            rescue.setdefault(path, {})[column] = reference
        version = write_delta(duck, root, source, zone, readable, storage_options, rescue)   # 1. atomic Delta commit
        pg.execute("UPDATE ops.file_registry SET status = 'compacted' WHERE path = ANY(%s)",    # 2. then the swap
                   ([key for _, key in readable],))
        record_version(pg, source, zone, version)
    return len(readable), version


def optimize(pg, root: str, source: str, zone: str, day: date,
             storage_options: dict | None = None) -> tuple[int, int, int]:
    """Rewrite one partition of the Delta table into as few files as possible (one commit; the rows
    don't change). Returns (files removed, files added, new version)."""
    with pg.transaction():
        leases.lock_writer(pg, source, zone)
        table = DeltaTable(bronze.optimized_uri(root, zone, source), storage_options=storage_options)
        metrics = table.optimize.compact(partition_filters=[("arrival_date", "=", str(day))])
        version = table.version()
        record_version(pg, source, zone, version)
    return metrics["numFilesRemoved"], metrics["numFilesAdded"], version


def vacuum(pg, root: str, source: str, zone: str, retention_hours: int, storage_options: dict | None = None,
           use_leases: bool = True) -> int:
    """Delete the Delta files no version uses (after `retention_hours`), except those of leased versions.
    Returns how many. `use_leases=False` ignores the leases (only for the benchmark that shows why they exist)."""
    uri = bronze.optimized_uri(root, zone, source)
    with pg.transaction():
        leases.lock_writer(pg, source, zone)
        keep = leases.leased_versions(pg, source, zone) if use_leases else []
        table = DeltaTable(uri, storage_options=storage_options)
        removed = table.vacuum(retention_hours=retention_hours, dry_run=False, enforce_retention_duration=False,
                               keep_versions=keep or None)
    # delta-rs lists a removed file again on every vacuum until the log forgets it, sometimes as a full
    # path and sometimes relative: count each (partition folder + file name) once
    paths = {"/".join(p.split("/")[-2:]) for p in removed}
    new = paths - _vacuumed.setdefault(uri, set())
    _vacuumed[uri] |= paths
    return len(new)


_vacuumed: dict[str, set] = {}


def record_version(pg, source: str, zone: str, version: int) -> None:
    pg.execute(
        "INSERT INTO ops.delta_tables (source, zone, version) VALUES (%s, %s, %s) "
        "ON CONFLICT (source, zone) DO UPDATE SET version = excluded.version, updated_at = now()",
        (source, zone, version),
    )
