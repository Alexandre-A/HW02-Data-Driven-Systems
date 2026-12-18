"""Bronze views: SQL straight over the raw files, in whatever format they arrived (no conversion).

A source's view is built from ops.file_registry: one SELECT per format present in that
source, joined with UNION ALL BY NAME. So one source can mix formats (JSON lines and CSV,
say), and a file in a new format shows up as soon as READERS knows how to read it.
Partitions the middleware has compacted are read from their Delta table instead.
"""
import io
import re
from collections import defaultdict
from urllib.parse import urlparse

import duckdb
from duckdb.sqltypes import BLOB, VARCHAR

from lakehouse import ops, storage
from lakehouse.config import settings

# Added to every source's own columns. arrival_date and tenant_id come from the folder names.
PATH_COLUMNS = """
    CAST(regexp_extract(filename, 'arrival_date=([0-9-]+)', 1) AS DATE) AS arrival_date,
    NULLIF(regexp_extract(filename, 'tenant_id=([^/]+)', 1), '') AS tenant_id,
    CASE WHEN filename LIKE '%/raw/private/%' THEN 'private' ELSE 'public' END AS visibility,
    filename AS _source_file"""


def _lit(text: str) -> str:
    """A SQL string literal. File names come from uploads, so a quote in one must not end the string."""
    return "'" + text.replace("'", "''") + "'"


def _files(paths: list[str]) -> str:
    return "[" + ", ".join(_lit(p) for p in paths) + "]"


def _native(reader: str):
    """Formats DuckDB reads itself, many files at once."""
    return lambda paths: (f"SELECT * EXCLUDE (filename), {PATH_COLUMNS} "
                          f"FROM {reader}({_files(paths)}, filename = true, union_by_name = true, hive_partitioning = false)")


def _xlsx(paths: list[str]) -> str:
    """DuckDB reads one spreadsheet per call, so one SELECT per file."""
    return " UNION ALL BY NAME ".join(
        f"SELECT * EXCLUDE (filename), {PATH_COLUMNS} FROM (SELECT *, {_lit(p)} AS filename FROM read_xlsx({_lit(p)}))"
        for p in paths
    )


def _pdf(paths: list[str]) -> str:
    """DuckDB fetches the bytes; our pdf_text function parses them, at query time."""
    return f"SELECT pdf_text(content) AS text, {PATH_COLUMNS} FROM read_blob({_files(paths)})"


# file format (extension) -> SQL that reads a list of files of that format
READERS = {
    "jsonl": _native("read_json"),
    "json": _native("read_json"),
    "csv": _native("read_csv"),
    "parquet": _native("read_parquet"),
    "xlsx": _xlsx,
    "pdf": _pdf,
}


def pdf_text(content: bytes) -> str:
    from pypdf import PdfReader

    reader = PdfReader(io.BytesIO(content))
    return "\n".join(page.extract_text() or "" for page in reader.pages)


def prepare(con: duckdb.DuckDBPyConnection) -> None:
    """Give a DuckDB connection the readers bronze needs (Excel extension, pdf_text)."""
    con.execute("INSTALL excel; LOAD excel;")
    con.create_function("pdf_text", pdf_text, [BLOB], VARCHAR)


def read_files_sql(files: list[tuple[str, str]]) -> str:
    """SQL reading (format, full path) files with the right reader, joined by column name.
    Files in formats without a reader are left out."""
    by_format = defaultdict(list)
    for fmt, path in files:
        if fmt in READERS:
            by_format[fmt].append(path)
    return " UNION ALL BY NAME ".join(READERS[fmt](paths) for fmt, paths in sorted(by_format.items()))


# reference types a value can be checked against; anything fancier is left as it came
SIMPLE_TYPE = re.compile(r"^[A-Z]+( WITH TIME ZONE)?(\(\d+(, ?\d+)?\))?$")


def _ident(name: str) -> str:
    """A SQL identifier. Column names come from uploaded files."""
    return '"' + name.replace('"', '""') + '"'


def rescued_sql(fmt: str, path: str, types: dict[str, str]) -> str:
    """SQL reading one file that sent some columns with another type than their reference
    ({column: reference type}). Each such column keeps its reference type: a value that fits it exactly
    as it is (its text is the same once cast) is cast; any other is NULL there and kept, as it came, in
    `_rescued_data` (JSON {column: original text}; NULL when nothing was rescued). Bronze interprets
    nothing: making "4,530,829" a number is silver's job (values.to_type)."""
    types = {c: t.upper() for c, t in types.items() if SIMPLE_TYPE.match(t.upper())}
    if not types:
        return read_files_sql([(fmt, path)])
    fits = {c: f"(CAST(TRY_CAST({_ident(c)} AS {t}) AS VARCHAR) IS NOT DISTINCT FROM CAST({_ident(c)} AS VARCHAR))"
            for c, t in types.items()}
    casts = ", ".join(f"CASE WHEN {fits[c]} THEN TRY_CAST({_ident(c)} AS {t}) END AS {_ident(c)}"
                      for c, t in types.items())
    entries = ", ".join(f"{{'key': {_lit(c)}, 'value': CASE WHEN NOT {fits[c]} THEN CAST({_ident(c)} AS VARCHAR) END}}"
                        for c in types)
    rescued = f"nullif(CAST(to_json(map_from_entries(list_filter([{entries}], lambda e: e.value IS NOT NULL))) AS VARCHAR), '{{}}')"
    return f"SELECT * REPLACE ({casts}), {rescued} AS _rescued_data FROM ({read_files_sql([(fmt, path)])})"


def files_sql(files: list[tuple[str, str]], rescue: dict | None = None) -> str:
    """read_files_sql, except the files in `rescue` ({path: {column: reference type}}): rescued_sql each."""
    rescue = rescue or {}
    plain = [f for f in files if f[1] not in rescue]
    parts = ([read_files_sql(plain)] if plain else []) + \
        [rescued_sql(fmt, path, rescue[path]) for fmt, path in files if path in rescue and fmt in READERS]
    return " UNION ALL BY NAME ".join(p for p in parts if p)


def zone_dir(zone: str) -> str:
    return "public" if zone == "public" else f"private/tenant_id={zone}"


def optimized_uri(root: str, zone: str, source: str) -> str:
    """The Delta table holding a source's compacted partitions for one zone."""
    return f"{root}/optimized/{zone_dir(zone)}/{source}"


def register_bronze_views(con: duckdb.DuckDBPyConnection, root: str, files: list[tuple],
                          storage_options: dict | None = None, delta_versions: dict | None = None,
                          rescue: dict | None = None) -> None:
    """Create bronze_<source> for every source in `files`: (source, zone, format, key under root, status).

    A view joins two parts: raw files still 'registered', read in their own format, and the
    Delta table rows of files already 'compacted'. Both come from the same registry snapshot,
    so a file is read from exactly one of the two.
    `delta_versions` ({(source, zone): version}): the Delta version to read (default: the newest).
    `rescue` ({key: {column: reference type}}): raw files that sent a column with another type (drift.py),
    read with their values rescued (rescued_sql).
    """
    delta_versions = delta_versions or {}
    rescue = {f"{root}/{k}": t for k, t in (rescue or {}).items()}
    raw = defaultdict(list)                                  # source -> [(format, path)]
    compacted = defaultdict(lambda: defaultdict(list))       # source -> zone -> [path]
    for source, zone, fmt, key, status in files:
        path = f"{root}/{key}"
        if status == "compacted":
            compacted[source][zone].append(path)
        elif fmt in READERS:
            raw[source].append((fmt, path))

    if compacted:
        from deltalake import DeltaTable

    for source in sorted(set(raw) | set(compacted)):
        parts = [files_sql(raw[source], rescue)] if raw[source] else []
        for zone, paths in compacted[source].items():
            # the Delta log says which Parquet files make up the current version; DuckDB reads them
            # (arrival_date, the partition column, is in their folder name)
            uris = DeltaTable(optimized_uri(root, zone, source), version=delta_versions.get((source, zone)),
                              storage_options=storage_options).file_uris()
            parts.append(f"SELECT * FROM read_parquet({_files(uris)}, hive_partitioning = true, union_by_name = true) "
                         f"WHERE _source_file IN ({', '.join(_lit(p) for p in paths)})")
        con.execute(f"CREATE OR REPLACE VIEW bronze_{source} AS " + " UNION ALL BY NAME ".join(parts))


def duck() -> duckdb.DuckDBPyConnection:
    """DuckDB connection that reads the lake on RustFS (no views yet), with the key in .env."""
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    endpoint = urlparse(settings.s3_endpoint)
    con.execute(
        "CREATE SECRET lake (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE 'path', USE_SSL ?, REGION 'us-east-1')",
        [settings.s3_access_key, settings.s3_secret_key, endpoint.netloc, endpoint.scheme == "https"],
    )
    con.execute("SET enable_http_metadata_cache = true")   # don't ask RustFS twice about the same file
    con.execute(f"SET force_download = {str(settings.s3_whole_files).lower()}")   # one GET per file (config.py)
    prepare(con)
    return con


def refresh(con: duckdb.DuckDBPyConnection, sources: list[str] | None = None, built: dict | None = None,
            zones: list[str] | None = None) -> dict:
    """Build the bronze views of `sources` (default: all) from the current registry.

    Creating a view is the slow part of reading raw files: DuckDB opens every file to learn its
    columns. So a view is only (re)built when its source's files or Delta versions changed since
    `built`, what this connection's views were built from. Returns the updated dict.

    The Delta part reads the version recorded in ops.delta_tables (with the registry it matches), and
    this connection leases it, so vacuum keeps its files while the view may still read them.

    `zones` ("public" and/or tenant ids, default: all) limits the views to files of those zones:
    a tenant's connection can only read its own zone and public, so other zones must stay out.

    Only files 'registered' or 'compacted' are read: a 'pending' file (older drift rule, waiting for its
    owner) or a 'quarantined' one would put rows the silver layer can't map into every query.
    """
    from lakehouse import leases

    built = {} if built is None else built
    with ops.connect() as pg:
        files = pg.execute(
            "SELECT source, zone, format, path, status FROM ops.file_registry "
            "WHERE (%s::text[] IS NULL OR source = ANY(%s)) AND (%s::text[] IS NULL OR zone = ANY(%s)) "
            "AND status IN ('registered', 'compacted') ORDER BY path",
            (sources, sources, zones, zones),
        ).fetchall()
        versions = pg.execute(
            "SELECT source, zone, version FROM ops.delta_tables "
            "WHERE (%s::text[] IS NULL OR source = ANY(%s)) AND (%s::text[] IS NULL OR zone = ANY(%s))",
            (sources, sources, zones, zones),
        ).fetchall()
        # lease the Delta versions these views read, so vacuum keeps their files (leases.py)
        leases.lease(pg, leases.holder(con), {(s, z): v for s, z, v in versions})
        # raw files that sent a column with another type than its reference: read with rescue (drift.py)
        rescues = pg.execute(
            "SELECT r.source, c.path, c.column_name, c.old_type FROM ops.schema_changes c "
            "JOIN ops.file_registry r USING (path) WHERE c.change = 'type' AND r.status = 'registered' "
            "AND (%s::text[] IS NULL OR r.source = ANY(%s)) AND (%s::text[] IS NULL OR r.zone = ANY(%s)) "
            "ORDER BY c.path, c.column_name",
            (sources, sources, zones, zones),
        ).fetchall()
    by_source = defaultdict(list)
    for row in files:
        by_source[row[0]].append(row)
    rescue = defaultdict(lambda: defaultdict(dict))          # source -> key -> {column: reference type}
    for source, path, column, reference in rescues:
        rescue[source][path][column] = reference
    for source, rows in by_source.items():
        state = (rows, sorted(v for v in versions if v[0] == source),
                 sorted((k, sorted(t.items())) for k, t in rescue[source].items()))
        if built.get(source) != state:
            register_bronze_views(con, f"s3://{settings.bucket}", rows, storage.delta_options(),
                                  {(s, z): v for s, z, v in versions if s == source}, dict(rescue[source]))
            built[source] = state
    return built
