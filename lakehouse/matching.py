"""Rename matching: drift.py records a renamed column as one column removed and another added. When a
file does both, with the same type and similar names (`Impressions` -> `Imps`), suggest that it is a
rename. The zone's owner decides (the tenant for its own zone: it knows what its columns mean, and the
mapping touches only its rows; the admin for public data, and anywhere); an accepted rename goes to
ops.column_mappings for that zone, and silver reads the new name as the old one for that zone's rows
only (silver._pick).

Who sees and decides what is checked here, in code: these tables are read with the platform's
Postgres login, so no storage or database rule stands behind it (tests: test_matching).

Without this, the renamed column is simply empty in silver for that file: drift accepts added and
removed columns on its own, so nothing would hold the file back.
"""
import re
from difflib import SequenceMatcher

from lakehouse import ops, silver
from lakehouse.access import User

THRESHOLD = 0.5


def _norm(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", name.lower())


def _subsequence(short: str, long: str) -> bool:
    it = iter(long)
    return all(c in it for c in short)


def similarity(a: str, b: str) -> float:
    """0..1. Edit similarity of the normalised names; an abbreviation (`imps` in `impressions`, same
    first letter) or a prefix counts as at least 0.7."""
    x, y = sorted((_norm(a), _norm(b)), key=len)
    if not x:
        return 0.0
    score = SequenceMatcher(None, x, y).ratio()
    if len(x) >= 3 and x[0] == y[0] and (y.startswith(x) or _subsequence(x, y)):
        score = max(score, 0.7)
    return round(score, 2)


def pairs(removed: list[tuple[str, str]], added: list[tuple[str, str]]) -> list[tuple[str, str, float]]:
    """[(new name, old name, confidence)]: same type, similar enough, each column used once, best first."""
    candidates = sorted(((similarity(new, old), new, old) for old, t_old in removed for new, t_new in added
                         if t_old == t_new), reverse=True)
    used, out = set(), []
    for score, new, old in candidates:
        if score >= THRESHOLD and new not in used and old not in used:
            used |= {new, old}
            out.append((new, old, score))
    return out


def _is_admin(user: User) -> bool:
    return user.tenant is None and user.role == "admin"


def _own_zone(user: User) -> str | None:
    """The zone a user decides for: its tenant's (None for the admin: every zone)."""
    if _is_admin(user):
        return None
    if not user.tenant:
        raise PermissionError("only the admin or a tenant decides renames")
    return user.tenant


def suggestions(user: User) -> list[dict]:
    """Renames not decided yet, one per (file, column pair), newest file first: the user's own zone
    (every zone for the admin)."""
    zone = _own_zone(user)
    with ops.connect() as pg:
        rows = pg.execute("""
            SELECT c.path, r.zone, c.source, c.format, max(c.ts) AS ts,
                   array_agg(ARRAY[c.column_name, c.old_type]) FILTER (WHERE c.change = 'removed') AS removed,
                   array_agg(ARRAY[c.column_name, c.new_type]) FILTER (WHERE c.change = 'added') AS added
            FROM ops.schema_changes c JOIN ops.file_registry r USING (path)
            WHERE %s::text IS NULL OR r.zone = %s
            GROUP BY c.path, r.zone, c.source, c.format
            HAVING count(*) FILTER (WHERE c.change = 'removed') > 0 AND count(*) FILTER (WHERE c.change = 'added') > 0
            ORDER BY max(c.ts) DESC""", (zone, zone)).fetchall()
        decided = {tuple(r) for r in pg.execute("SELECT zone, source, from_name FROM ops.column_mappings")}
    out = []
    for path, zone, source, fmt, ts, removed, added in rows:
        for new, old, score in pairs([tuple(c) for c in removed], [tuple(c) for c in added]):
            if (zone, source, new) not in decided:
                out.append({"zone": zone, "source": source, "format": fmt, "file": path.rsplit("/", 1)[-1],
                            "from_name": new, "to_name": old, "confidence": score, "ts": ts, "path": path})
    return out


def decide(user: User, zone: str, source: str, from_name: str, to_name: str, accept: bool,
           confidence: float | None = None) -> None:
    """Record a decision: a rename (silver reads `from_name` as `to_name` for `zone`) or not. A tenant
    decides only for its own zone; public data reaches every tenant, so only the admin decides there."""
    own = _own_zone(user)
    if own is not None and zone != own:
        raise PermissionError(f"{user.username} decides renames for {own} only")
    with ops.connect() as pg:
        pg.execute("""
            INSERT INTO ops.column_mappings (zone, source, from_name, to_name, confidence, decided_by)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (zone, source, from_name) DO UPDATE
            SET to_name = EXCLUDED.to_name, confidence = EXCLUDED.confidence,
                decided_by = EXCLUDED.decided_by, decided_at = now()""",
                   (zone, source, from_name, to_name if accept else None, confidence, user.username))


GONE = "(gone) "        # from_name prefix of a dismissal: the column really disappeared


def unmatched(user: User) -> list[dict]:
    """Columns silver reads that a file dropped with nothing to replace them: no synonym among the
    columns it added, no pending suggestion and no decision yet. Each comes with the file's added
    columns as candidates. The user's own zone (every zone for the admin)."""
    zone = _own_zone(user)
    with ops.connect() as pg:
        rows = pg.execute("""
            SELECT c.path, r.zone, c.source, c.format, max(c.ts) AS ts,
                   array_agg(ARRAY[c.column_name, c.old_type]) FILTER (WHERE c.change = 'removed') AS removed,
                   coalesce(array_agg(ARRAY[c.column_name, c.new_type]) FILTER (WHERE c.change = 'added'),
                            '{}') AS added
            FROM ops.schema_changes c JOIN ops.file_registry r USING (path)
            WHERE %s::text IS NULL OR r.zone = %s
            GROUP BY c.path, r.zone, c.source, c.format
            HAVING count(*) FILTER (WHERE c.change = 'removed') > 0
            ORDER BY max(c.ts) DESC""", (zone, zone)).fetchall()
        decisions = pg.execute("SELECT zone, source, from_name, to_name FROM ops.column_mappings").fetchall()
    decided_from = {(z, s, f) for z, s, f, _ in decisions}
    resolved = {(z, s, f, (t or "").lower()) for z, s, f, t in decisions}
    mapped = {(z, s, f.lower()): t for z, s, f, t in decisions if t}      # accepted renames: new -> old
    out = []
    for path, zone_, source, fmt, ts, removed, added in rows:
        added = [tuple(c) for c in added]
        pending = {old for new, old, _ in pairs([tuple(c) for c in removed], added)
                   if (zone_, source, new) not in decided_from}
        for column, _type in removed:
            canonical = silver.needed(source, column)
            if canonical is None and (zone_, source, column.lower()) in mapped:      # needed through a rename
                canonical = silver.needed(source, mapped[(zone_, source, column.lower())])
            if canonical is None or column in pending:
                continue
            if any(silver.needed(source, a) == canonical for a, _ in added):        # a synonym arrived
                continue
            if (zone_, source, GONE + column) in decided_from:                       # owner said: gone
                continue
            if any((zone_, source, a, column.lower()) in resolved for a, _ in added):  # mapped already
                continue
            out.append({"zone": zone_, "source": source, "format": fmt, "file": path.rsplit("/", 1)[-1],
                        "path": path, "missing": column, "becomes": canonical, "candidates": added, "ts": ts})
    return out


def dismiss(user: User, zone: str, source: str, column: str) -> None:
    """The owner says `column` really is gone (no new column replaces it): stop asking."""
    decide(user, zone, source, GONE + column, column, False)


def to_decide(user: User, path: str | None = None) -> list[dict]:
    """Decisions waiting in the user's zone (every zone for the admin): renames to confirm (kind 'rename')
    and needed columns a file dropped (kind 'missing'). With `path`, only that file's: the upload page
    shows them right after the upload, the sidebar counts them all. Until each is decided, the column
    it is about is empty in silver for that file."""
    waiting = [dict(s, kind="rename") for s in suggestions(user)] + [dict(m, kind="missing") for m in unmatched(user)]
    return [d for d in waiting if path is None or d["path"] == path]


def mappings(zones: list[str] | None) -> list[tuple[str, str, str, str]]:
    """Accepted renames (zone, source, new name, old name) of `zones` (None: all), for silver."""
    with ops.connect() as pg:
        return [tuple(r) for r in pg.execute(
            "SELECT zone, source, from_name, to_name FROM ops.column_mappings "
            "WHERE to_name IS NOT NULL AND (%s::text[] IS NULL OR zone = ANY(%s)) ORDER BY 1, 2, 3",
            (zones, zones))]


def history(user: User) -> list[dict]:
    """Every decision, newest first: the user's own zone (every zone for the admin)."""
    zone = _own_zone(user)
    with ops.connect() as pg:
        cur = pg.execute("SELECT zone, source, from_name, CASE WHEN from_name LIKE '(gone) %%' THEN '(really gone)' "
                         "ELSE coalesce(to_name, '(not a rename)') END AS to_name, "
                         "confidence, decided_by, decided_at FROM ops.column_mappings "
                         "WHERE %s::text IS NULL OR zone = %s ORDER BY decided_at DESC", (zone, zone))
        cols = [d.name for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]
