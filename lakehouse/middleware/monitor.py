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
    """(source, zone, arrival_date, files, total_bytes, avg_bytes) for every raw partition."""
    with ops.connect() as con:
        return con.execute("""
            SELECT source, zone, arrival_date, count(*), sum(size_bytes), avg(size_bytes)::BIGINT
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
