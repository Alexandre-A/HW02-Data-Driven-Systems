"""Compaction: a partition's small raw files become rows of one Delta table (Parquet + log).

Order matters, so that no query sees a file twice or not at all:
1. read the partition's 'registered' files and append them to the Delta table (one atomic commit);
2. only then mark those files 'compacted' in ops.file_registry (one Postgres transaction).
Raw files are never moved or deleted, so a query that started before the swap still finishes.
"""
from datetime import date

import duckdb
from deltalake import DeltaTable, write_deltalake

from lakehouse import bronze


def write_delta(duck: duckdb.DuckDBPyConnection, root: str, source: str, zone: str,
                files: list[tuple[str, str]], storage_options: dict | None = None) -> int:
    """Append the rows of (format, key) files to the source's Delta table. Returns the new version."""
    rows = duck.sql(bronze.read_files_sql([(fmt, f"{root}/{key}") for fmt, key in files])).to_arrow_table()
    uri = bronze.optimized_uri(root, zone, source)
    write_deltalake(uri, rows, mode="append", partition_by=["arrival_date"], schema_mode="merge",
                    storage_options=storage_options)
    return DeltaTable(uri, storage_options=storage_options).version()


def compact(duck: duckdb.DuckDBPyConnection, pg, root: str, source: str, zone: str, day: date,
            storage_options: dict | None = None) -> tuple[int, int | None]:
    """Compact one partition. Returns (files compacted, new Delta version)."""
    files = pg.execute(
        "SELECT format, path FROM ops.file_registry "
        "WHERE source = %s AND zone = %s AND arrival_date = %s AND status = 'registered' ORDER BY path",
        (source, zone, day),
    ).fetchall()
    readable = [(fmt, key) for fmt, key in files if fmt in bronze.READERS]
    if not readable:
        return 0, None

    version = write_delta(duck, root, source, zone, readable, storage_options)     # 1. atomic Delta commit
    with pg.transaction():                                                       # 2. then the swap
        pg.execute("UPDATE ops.file_registry SET status = 'compacted' WHERE path = ANY(%s)",
                   ([key for _, key in readable],))
    return len(readable), version
