"""The admin's view of ops.query_log: who ran what, how long it took, and what was refused.

Admin only. Tenants' DuckDB sessions do not attach ops at all, and the app offers them no such page,
so no filter here stands between one tenant and another.
"""
from lakehouse import ops
from lakehouse.access import User


def _admin_only(user: User) -> None:
    if user.tenant is not None or user.role != "admin":
        raise PermissionError("the activity log is for the admin")


def _rows(sql: str, params: tuple) -> list[dict]:
    with ops.connect() as pg:
        cur = pg.execute(sql, params)
        cols = [d.name for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


def recent(user: User, limit: int = 100, only_refused: bool = False) -> list[dict]:
    """The latest queries, newest first."""
    _admin_only(user)
    return _rows("""
        SELECT ts, username, coalesce(tenant, CASE WHEN username IS NULL THEN 'cli' ELSE 'admin' END) AS tenant,
               ok, rows, round(duration_ms::numeric, 1) AS ms, sources, sql
        FROM ops.query_log WHERE NOT %s OR NOT ok
        ORDER BY id DESC LIMIT %s""", (only_refused, limit))


def summary(user: User, hours: int = 24) -> list[dict]:
    """Per tenant over the last `hours`: queries, refused, p95 latency."""
    _admin_only(user)
    return _rows("""
        SELECT coalesce(tenant, CASE WHEN username IS NULL THEN 'cli' ELSE 'admin' END) AS tenant,
               count(*) AS queries, count(*) FILTER (WHERE NOT ok) AS refused,
               round(percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms)::numeric, 1) AS p95_ms
        FROM ops.query_log WHERE ts > now() - make_interval(hours => %s)
        GROUP BY 1 ORDER BY queries DESC""", (hours,))
