"""What the middleware looks at: how fragmented each partition is, and how slow queries are."""
import re
import time

from lakehouse import ops


def sources_in(sql: str) -> list[str]:
    """Bronze sources a query mentions (bronze_news -> news)."""
    return sorted(set(re.findall(r"\bbronze_(\w+)", sql)))


def log_query(sql: str, duration_ms: float, ok: bool) -> None:
    with ops.connect() as con:
        con.execute(
            "INSERT INTO ops.query_log (sql, sources, duration_ms, ok) VALUES (%s, %s, %s, %s)",
            (sql, sources_in(sql), duration_ms, ok),
        )


def timed(fn):
    """Run fn(), return (result, milliseconds)."""
    start = time.perf_counter()
    result = fn()
    return result, (time.perf_counter() - start) * 1000


def partitions() -> list[tuple]:
    """(source, zone, arrival_date, raw files, raw bytes, avg raw bytes, compacted files, last raw arrival)
    per partition. Raw files are those still read in their original format (status 'registered')."""
    with ops.connect() as con:
        return con.execute("""
            SELECT source, zone, arrival_date,
                   count(*) FILTER (WHERE status = 'registered'),
                   coalesce(sum(size_bytes) FILTER (WHERE status = 'registered'), 0),
                   coalesce(avg(size_bytes) FILTER (WHERE status = 'registered'), 0)::BIGINT,
                   count(*) FILTER (WHERE status = 'compacted'),
                   max(registered_at) FILTER (WHERE status = 'registered')
            FROM ops.file_registry
            GROUP BY source, zone, arrival_date
            ORDER BY source, zone, arrival_date
        """).fetchall()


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
