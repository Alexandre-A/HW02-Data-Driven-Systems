"""Schema drift: notice when a new file's columns differ from what its source used to send.

Each new file's columns (name and type, as DuckDB reads them) are compared with the last accepted
schema of the same zone, source and format (each tenant, and public, has its own reference: one
brand's change never moves another's), and each difference is recorded in ops.schema_changes.
No file waits for a decision:

- added / removed column: accepted. The bronze views read files by column name, so the column is NULL
  where it is missing. The file's columns become the new version of the reference (ops.schemas).
- type change (a number sent as text, say): the column keeps its reference type. Bronze reads the
  file with its values *rescued* (bronze.rescued_sql): a value that fits the type exactly as it is is
  cast, any other is NULL in the column and kept, as it came, in `_rescued_data`. Nothing is lost,
  the column's type never changes because of one file, and the rows always fit the Delta table.
  Interpreting the rescued text ("4,530,829" -> 4530829) is silver's job (values.to_type). The check
  records how many values fit as they are and how many silver's rule recovers, for whoever looks.
- `lake drift reject`: an admin quarantines a file that is plain wrong ('quarantined': kept in raw/,
  never read).
- a file that can't be read at all (a truncated spreadsheet, say) is quarantined by the platform at
  once (check_or_quarantine): left registered, it would make every view of its source fail, and with
  them signing in for everyone who sees that zone.
"""
import json
from pathlib import Path

import duckdb

from lakehouse import bronze, storage, values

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


def _ident(name: str) -> str:
    """A SQL identifier. Column names come from uploaded files."""
    return '"' + name.replace('"', '""') + '"'


def counts(con, fmt: str, path: str, column: str, typ: str) -> tuple[int, int, int]:
    """(values, values that fit `typ` exactly as they are, values silver's values.to_type recovers)
    of one column of one file: what bronze rescues is values - fit."""
    col = _ident(column)
    fit = f"CAST(TRY_CAST({col} AS {typ}) AS VARCHAR) IS NOT DISTINCT FROM CAST({col} AS VARCHAR)"
    return con.execute(f"SELECT count({col}), count({col}) FILTER (WHERE {fit}), count({values.to_type(col, typ)}) "
                       f"FROM ({bronze.read_files_sql([(fmt, path)])})").fetchone()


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
    """Compare a newly registered file (watcher.RawFile) with its zone's last accepted schema of its source
    and format; the first file sets it. Returns the changes (empty: same schema). The file is read in any
    case; a column that changed type keeps its reference type (its values are rescued, see above)."""
    columns = file_schema(con, f.format, f"{root}/{f.path}")
    last = _last_schema(pg, f.zone, f.source, f.format)
    changes = diff([tuple(c) for c in last[1]], columns) if last else []
    typed = {column: old for change, column, old, _ in changes if change == "type"}
    stats = {column: counts(con, f.format, f"{root}/{f.path}", column, old) for column, old in typed.items()}
    if last is None or changes:
        with pg.transaction():
            for change, column, old, new in changes:
                total, fit, recovered = stats.get(column, (None, None, None))
                pg.execute("INSERT INTO ops.schema_changes (path, source, format, change, column_name, old_type, new_type, "
                           "values_total, values_fit, values_converted) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                           (f.path, f.source, f.format, change, column, old, new, total, fit, recovered))
            # the new reference: the file's columns, with the reference type for any that changed type
            _accept(pg, f.zone, f.source, f.format, [(c, typed.get(c, t)) for c, t in columns], f.path)
    return changes


def type_changes(pg, path: str) -> list[tuple]:
    """(column, reference type, values, values that fit as they are, values silver recovers) of a file's
    type changes."""
    return [tuple(r) for r in pg.execute(
        "SELECT column_name, old_type, values_total, values_fit, values_converted FROM ops.schema_changes "
        "WHERE path = %s AND change = 'type' ORDER BY column_name", (path,)).fetchall()]


def find(pg, name: str) -> str:
    """The path of the read file (registered or compacted) whose path or file name is `name`."""
    rows = pg.execute("SELECT path FROM ops.file_registry WHERE status IN ('registered', 'compacted') "
                      "AND (path = %s OR path LIKE %s)", (name, "%/" + name)).fetchall()
    if len(rows) != 1:
        raise KeyError(f"{'no' if not rows else 'more than one'} file named {name!r} (see `lake drift list`)")
    return rows[0][0]


class Unreadable(Exception):
    """A file that could not be read, and was quarantined."""


def _reachable(root: str, path: str) -> bool:
    """Whether the storage answers and has the file. DuckDB raises the same IOException for a corrupt
    file as for a storage that is down; only the first is the file's fault."""
    if root.startswith("s3://"):
        try:
            return storage.exists(path)
        except Exception:
            return False
    return Path(f"{root}/{path}").is_file()


def check_or_quarantine(pg, con, root: str, f) -> list[tuple]:
    """check(), for a file that just arrived. A file that can't be read, while the storage has it, is
    quarantined ('platform') and Unreadable raised; any other error is raised as it is, the file untouched.
    It is read twice before that: a storage that times out once under load (it answers the HEAD but
    not the read) must not get a good file quarantined."""
    for attempt in (1, 2):
        try:
            return check(pg, con, root, f)
        except duckdb.Error as e:
            if not _reachable(root, f.path):
                raise
            if attempt == 2:
                quarantine(pg, f.path, "platform")
                raise Unreadable(f"{f.path}: cannot read it ({' '.join(str(e).split())[:200]})") from e


def quarantine(pg, path: str, by: str) -> None:
    """Mark a file 'quarantined' (still in raw/, never read again, even if it was compacted: bronze only
    reads Delta rows of 'compacted' files)."""
    with pg.transaction():
        pg.execute("UPDATE ops.file_registry SET status = 'quarantined' WHERE path = %s", (path,))
        pg.execute("UPDATE ops.schema_changes SET resolution = 'rejected', resolved_by = %s, resolved_at = now() "
                   "WHERE path = %s", (by, path))
        pg.execute("INSERT INTO ops.quarantine (path, by) VALUES (%s, %s) ON CONFLICT (path) DO NOTHING", (path, by))


def reject(pg, name: str, by: str) -> str:
    """An admin quarantines a file that is plain wrong (see quarantine)."""
    path = find(pg, name)
    quarantine(pg, path, by)
    return path
