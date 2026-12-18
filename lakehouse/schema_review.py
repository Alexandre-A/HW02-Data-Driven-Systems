"""Schema drift review (detected by drift.py at arrival): what changed, what it reaches, and quarantine.

No file waits for a decision: a column sent with another type keeps its type, and the values that don't
fit are rescued in bronze (`_rescued_data`) and read back by silver (values.to_type).

- history: every change, with how many values were rescued and how many silver recovers; a tenant sees
  its own zone only.
- affected: the views a source feeds, bottom up (bronze -> silver -> gold), from the same dependency
  lists the lineage graph uses. Source level: every view that reads the source.
- reject: quarantine a file that is plain wrong (P1's drift.reject), the admin only.
"""
from lakehouse import drift, gold, ops, silver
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


def history(user: User, limit: int = 200) -> list[dict]:
    """Every schema change, newest first: added / removed (accepted) and type (values rescued), with the
    counts of a type change: values, values that fit as they are, values silver recovers.
    A tenant gets its own zone's only; the admin every zone."""
    zone = None if user.tenant is None and user.role == "admin" else user.tenant
    if zone is None and not (user.tenant is None and user.role == "admin"):
        raise PermissionError("only the admin or a tenant sees schema changes")
    return _rows("""
        SELECT c.ts, r.zone, c.source, c.format, c.change, c.column_name AS column, c.old_type, c.new_type,
               regexp_replace(c.path, '^.*/', '') AS file,
               CASE WHEN r.status = 'quarantined' THEN 'quarantined'
                    WHEN c.change = 'type' THEN 'rescued' ELSE 'accepted' END AS state,
               c.values_total, c.values_fit, c.values_converted,
               c.resolved_by, c.resolved_at, c.path
        FROM ops.schema_changes c JOIN ops.file_registry r USING (path)
        WHERE %s::text IS NULL OR r.zone = %s
        ORDER BY c.id DESC LIMIT %s""", (zone, zone, limit))


def reject(user: User, path: str) -> str:
    """Quarantine a file for good ('quarantined': still in raw/, never read)."""
    admin_only(user)
    with ops.connect() as pg:
        return drift.reject(pg, path, user.username)
