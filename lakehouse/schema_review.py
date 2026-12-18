"""The admin's review of schema drift (detected by drift.py at arrival): what waits, what it would
change, and the decision.

- pending: files held out of every view because a column changed type, with the changes, the zone
  and who that zone reaches (one tenant, or every tenant for public data).
- affected: the views a source feeds, bottom up (bronze -> silver -> gold), from the same
  dependency lists the lineage graph uses. Source level: every view that reads the source.
- confirm / reject: P1's drift.confirm / drift.reject, recorded with the admin's name.

Pending files and their decision are the admin's (until a confirmed type change keeps the canonical
type: see the plan's postponed value fix). The history is shown to a tenant for its own zone only.
"""
from lakehouse import bronze, drift, gold, ops, silver
from lakehouse.access import User
from lakehouse.activity import admin_only
from lakehouse.config import settings

LAYER = {"bronze": 0, "silver": 1, "dim": 1, "gold": 2}


def affected(source: str) -> list[str]:
    """Every view that reads `source`, directly or through other views, bronze first."""
    reached = {f"bronze_{source}"}
    reached |= {v for v, sources in silver.DEPENDS.items() if source in sources}
    changed = True
    while changed:                                   # gold views reading reached views, until none is new
        new = {v for v, reads in gold.READS.items() if v not in reached and reached & set(reads)}
        reached |= new
        changed = bool(new)
    return sorted(reached, key=lambda v: (LAYER[v.split("_", 1)[0]], v))


def reaches(zone: str) -> str:
    return "every tenant" if zone == "public" else f"{zone} only"


def _rows(sql: str, params: tuple = ()) -> list[dict]:
    with ops.connect() as pg:
        cur = pg.execute(sql, params)
        cols = [d.name for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


def pending(user: User) -> list[dict]:
    """Files waiting for a decision, oldest first, each with its type changes and what it reaches."""
    admin_only(user)
    rows = _rows("""
        SELECT r.path, r.zone, r.source, r.format, r.registered_at,
               array_agg(ARRAY[c.column_name, c.old_type, c.new_type] ORDER BY c.id) AS changes
        FROM ops.file_registry r JOIN ops.schema_changes c USING (path)
        WHERE r.status = 'pending' AND c.change = 'type'
        GROUP BY r.path, r.zone, r.source, r.format, r.registered_at
        ORDER BY r.registered_at, r.path""")
    for r in rows:
        r["changes"] = [tuple(c) for c in r["changes"]]
        r["reaches"] = reaches(r["zone"])
        r["affected"] = affected(r["source"])
    return rows


def history(user: User, limit: int = 200) -> list[dict]:
    """Every schema change, newest first: added / removed (accepted on arrival) and type (decided).
    A tenant gets its own zone's only; the admin every zone."""
    zone = None if user.tenant is None and user.role == "admin" else user.tenant
    if zone is None and not (user.tenant is None and user.role == "admin"):
        raise PermissionError("only the admin or a tenant sees schema changes")
    return _rows("""
        SELECT c.ts, r.zone, c.source, c.format, c.change, c.column_name AS column, c.old_type, c.new_type,
               regexp_replace(c.path, '^.*/', '') AS file,
               CASE WHEN r.status = 'pending' THEN 'pending'
                    WHEN c.change = 'type' THEN coalesce(c.resolution, '') ELSE 'accepted' END AS state,
               c.resolved_by, c.resolved_at, c.path
        FROM ops.schema_changes c JOIN ops.file_registry r USING (path)
        WHERE %s::text IS NULL OR r.zone = %s
        ORDER BY c.id DESC LIMIT %s""", (zone, zone, limit))


def confirm(user: User, path: str, root: str | None = None) -> str:
    """Accept the file's new schema for its zone: the file enters the views."""
    admin_only(user)
    with ops.connect() as pg:
        return drift.confirm(pg, bronze.duck(), root or f"s3://{settings.bucket}", path, user.username)


def reject(user: User, path: str) -> str:
    """Keep the file out for good ('quarantined': still in raw/, never read)."""
    admin_only(user)
    with ops.connect() as pg:
        return drift.reject(pg, path, user.username)
