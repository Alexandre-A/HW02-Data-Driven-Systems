"""What the middleware looks at: how fragmented each partition is (raw files and Delta files), and how slow queries are."""
import re
import time

from lakehouse import ops


def sources_in(sql: str) -> list[str]:
    """Bronze sources a query mentions (bronze_news -> news)."""
    return sorted(set(re.findall(r"\bbronze_(\w+)", sql)))


def log_query(sql: str, duration_ms: float, ok: bool, *, username: str | None = None,
              tenant: str | None = None, rows: int | None = None, sources: list[str] | None = None) -> int:
    """One row in ops.query_log. Returns its id.
    `sources` defaults to the bronze views the SQL names; a query on silver or gold names none,
    so its caller passes the bronze sources behind it (the middleware's latency signal is per source)."""
    with ops.connect() as con:
        return con.execute(
            "INSERT INTO ops.query_log (sql, sources, duration_ms, ok, username, tenant, rows) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING id",
            (sql, sorted(sources) if sources is not None else sources_in(sql), duration_ms, ok,
             username, tenant, rows),
        ).fetchone()[0]


def timed(fn):
    """Run fn(), return (result, milliseconds)."""
    start = time.perf_counter()
    result = fn()
    return result, (time.perf_counter() - start) * 1000


# benchmark sources (lake bench) are left to the benchmark's own middleware loop
NOT_BENCH = r"(%s::text[] IS NOT NULL AND source = ANY(%s) OR %s::text[] IS NULL AND source NOT LIKE 'bench\_%%')"


def partitions(sources: list[str] | None = None) -> list[tuple]:
    """(source, zone, arrival_date, raw files, raw bytes, avg raw bytes, compacted files, last raw arrival)
    per partition. Raw files are those still read in their original format (status 'registered').
    `sources`: only these (default: every source but the benchmarks')."""
    with ops.connect() as con:
        return con.execute("""
            SELECT source, zone, arrival_date,
                   count(*) FILTER (WHERE status = 'registered'),
                   coalesce(sum(size_bytes) FILTER (WHERE status = 'registered'), 0),
                   coalesce(avg(size_bytes) FILTER (WHERE status = 'registered'), 0)::BIGINT,
                   count(*) FILTER (WHERE status = 'compacted'),
                   max(registered_at) FILTER (WHERE status = 'registered')
            FROM ops.file_registry
            WHERE """ + NOT_BENCH + """
            GROUP BY source, zone, arrival_date
            ORDER BY source, zone, arrival_date
        """, (sources, sources, sources)).fetchall()


def latency(minutes: int) -> dict[str, tuple]:
    """source -> (queries, p95 ms) over the last `minutes`, from ops.query_log."""
    with ops.connect() as con:
        rows = con.execute("""
            SELECT s, count(*), percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms)
            FROM ops.query_log, unnest(sources) AS s
            WHERE ok AND ts > now() - make_interval(mins => %s)
            GROUP BY s
        """, (minutes,)).fetchall()
    return {s: (n, p95) for s, n, p95 in rows}


def delta_partitions(root: str, storage_options: dict | None = None, sources: list[str] | None = None) -> list[tuple]:
    """(source, zone, arrival_date, files, bytes) of the live files of every Delta table, per partition.
    `sources`: only these (default: every source but the benchmarks')."""
    import pyarrow as pa
    from deltalake import DeltaTable

    from lakehouse import bronze

    with ops.connect() as con:
        tables = con.execute("SELECT DISTINCT source, zone FROM ops.file_registry WHERE status = 'compacted' "
                             "AND " + NOT_BENCH + " ORDER BY source, zone", (sources, sources, sources)).fetchall()
    out = []
    for source, zone in tables:
        actions = pa.table(DeltaTable(bronze.optimized_uri(root, zone, source), storage_options=storage_options)
                           .get_add_actions(flatten=True))
        per_day = {}
        for day, size in zip(actions.column("partition.arrival_date").to_pylist(), actions.column("size_bytes").to_pylist()):
            files, total = per_day.get(day, (0, 0))
            per_day[day] = (files + 1, total + size)
        out += [(source, zone, day, files, total) for day, (files, total) in sorted(per_day.items())]
    return out


def type_drift(sources: list[str] | None = None) -> set[tuple]:
    """(source, zone, arrival_date) of partitions with a raw file that changed a column's type."""
    with ops.connect() as con:
        return set(con.execute("""
            SELECT DISTINCT r.source, r.zone, r.arrival_date
            FROM ops.schema_changes c JOIN ops.file_registry r USING (path)
            WHERE c.change = 'type' AND r.status = 'registered'
        """).fetchall())
