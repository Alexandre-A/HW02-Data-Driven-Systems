"""Schema drift: notice when a new file's columns differ from what its source used to send.

Each new file's columns (name and type, as DuckDB reads them) are compared with the last accepted
schema of the same zone, source and format (each tenant, and public, has its own reference: one
brand's change never moves another's), and each difference is recorded in ops.schema_changes.

- added / removed column: accepted on its own. The bronze views read files by column name, so the
  column is NULL where it is missing. The file's schema becomes the new version in ops.schemas.
- type change: one file would change the column's type for the whole view (a number becomes text),
  and a Delta table can't take it. So the file is 'pending': out of every view until an admin
  confirms it (`lake drift confirm`: back to 'registered', its schema accepted) or rejects it
  (`lake drift reject`: 'quarantined', kept in raw/ but never read).
"""
import json

from lakehouse import bronze

# columns we add to every file ourselves (bronze.PATH_COLUMNS), not the source's
OURS = {"arrival_date", "tenant_id", "visibility", "_source_file"}


def file_schema(con, fmt: str, path: str) -> list[tuple[str, str]]:
    """[(column, type)] of one file, in order."""
    rows = con.execute(f"DESCRIBE {bronze.read_files_sql([(fmt, path)])}").fetchall()
    return [(name, typ) for name, typ, *_ in rows if name not in OURS]


def diff(old: list[tuple[str, str]], new: list[tuple[str, str]]) -> list[tuple[str, str, str | None, str | None]]:
    """[(change, column, old type, new type)], change being 'added', 'removed' or 'type'."""
    before, after = dict(old), dict(new)
    return ([("added", c, None, t) for c, t in new if c not in before]
            + [("removed", c, t, None) for c, t in old if c not in after]
            + [("type", c, before[c], t) for c, t in new if c in before and before[c] != t])


def needs_confirmation(changes: list[tuple]) -> bool:
    return any(change == "type" for change, *_ in changes)


def _last_schema(pg, zone: str, source: str, fmt: str):
    return pg.execute(
        "SELECT version, columns FROM ops.schemas WHERE zone = %s AND source = %s AND format = %s "
        "ORDER BY version DESC LIMIT 1",
        (zone, source, fmt),
    ).fetchone()


def _accept(pg, zone: str, source: str, fmt: str, columns: list, path: str) -> None:
    last = _last_schema(pg, zone, source, fmt)
    pg.execute("INSERT INTO ops.schemas (zone, source, format, version, columns, first_file) "
               "VALUES (%s, %s, %s, %s, %s, %s)",
               (zone, source, fmt, (last[0] + 1) if last else 1, json.dumps(columns), path))


def check(pg, con, root: str, f) -> list[tuple]:
    """Compare a newly registered file (watcher.RawFile) with its source's last accepted schema for
    its format; the first file sets it. Returns the changes (empty: same schema). If one is a type
    change, the file is now 'pending'."""
    columns = file_schema(con, f.format, f"{root}/{f.path}")
    last = _last_schema(pg, f.zone, f.source, f.format)
    changes = diff([tuple(c) for c in last[1]], columns) if last else []
    if last is None or changes:
        with pg.transaction():
            for change, column, old, new in changes:
                pg.execute("INSERT INTO ops.schema_changes (path, source, format, change, column_name, old_type, new_type) "
                           "VALUES (%s, %s, %s, %s, %s, %s, %s)", (f.path, f.source, f.format, change, column, old, new))
            if needs_confirmation(changes):
                pg.execute("UPDATE ops.file_registry SET status = 'pending' WHERE path = %s", (f.path,))
            else:
                _accept(pg, f.zone, f.source, f.format, columns, f.path)
    return changes


def find_pending(pg, name: str) -> tuple[str, str, str, str]:
    """(path, zone, source, format) of the pending file whose path or file name is `name`."""
    rows = pg.execute("SELECT path, zone, source, format FROM ops.file_registry WHERE status = 'pending' "
                      "AND (path = %s OR path LIKE %s)", (name, "%/" + name)).fetchall()
    if len(rows) != 1:
        raise KeyError(f"{'no' if not rows else 'more than one'} pending file named {name!r} (see `lake drift pending`)")
    return rows[0]


def confirm(pg, con, root: str, name: str, by: str) -> str:
    """Accept a pending file's schema: it is read again, and becomes the schema to compare with."""
    path, zone, source, fmt = find_pending(pg, name)
    columns = file_schema(con, fmt, f"{root}/{path}")
    with pg.transaction():
        _accept(pg, zone, source, fmt, columns, path)
        pg.execute("UPDATE ops.file_registry SET status = 'registered' WHERE path = %s", (path,))
        pg.execute("UPDATE ops.schema_changes SET resolution = 'confirmed', resolved_by = %s, resolved_at = now() "
                   "WHERE path = %s", (by, path))
    return path


def reject(pg, name: str, by: str) -> str:
    """Keep a pending file out for good: 'quarantined' (still in raw/, never read)."""
    path, *_ = find_pending(pg, name)
    with pg.transaction():
        pg.execute("UPDATE ops.file_registry SET status = 'quarantined' WHERE path = %s", (path,))
        pg.execute("UPDATE ops.schema_changes SET resolution = 'rejected', resolved_by = %s, resolved_at = now() "
                   "WHERE path = %s", (by, path))
    return path
