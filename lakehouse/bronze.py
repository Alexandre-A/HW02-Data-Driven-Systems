"""Bronze views: SQL straight over the raw files, in whatever format they arrived (no conversion).

A source's view is built from ops.file_registry: one SELECT per format present in that
source, joined with UNION ALL BY NAME. So one source can mix formats (JSON lines and CSV,
say), and a file in a new format shows up as soon as READERS knows how to read it.
Partitions the middleware has compacted are read from their Delta table instead.
"""
import io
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


def _files(paths: list[str]) -> str:
    return "[" + ", ".join(f"'{p}'" for p in paths) + "]"


def _native(reader: str):
    """Formats DuckDB reads itself, many files at once."""
    return lambda paths: (f"SELECT * EXCLUDE (filename), {PATH_COLUMNS} "
                          f"FROM {reader}({_files(paths)}, filename = true, union_by_name = true, hive_partitioning = false)")


def _xlsx(paths: list[str]) -> str:
    """DuckDB reads one spreadsheet per call, so one SELECT per file."""
    return " UNION ALL BY NAME ".join(
        f"SELECT * EXCLUDE (filename), {PATH_COLUMNS} FROM (SELECT *, '{p}' AS filename FROM read_xlsx('{p}'))"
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


def zone_dir(zone: str) -> str:
    return "public" if zone == "public" else f"private/tenant_id={zone}"


def optimized_uri(root: str, zone: str, source: str) -> str:
    """The Delta table holding a source's compacted partitions for one zone."""
    return f"{root}/optimized/{zone_dir(zone)}/{source}"


def register_bronze_views(con: duckdb.DuckDBPyConnection, root: str, files: list[tuple],
                          storage_options: dict | None = None) -> None:
    """Create bronze_<source> for every source in `files`: (source, zone, format, key under root, status).

    A view joins two parts: raw files still 'registered', read in their own format, and the
    Delta table rows of files already 'compacted'. Both come from the same registry snapshot,
    so a file is read from exactly one of the two.
    """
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
        parts = [read_files_sql(raw[source])] if raw[source] else []
        for zone, paths in compacted[source].items():
            name = f"_optimized_{source}_{zone}"
            con.register(name, DeltaTable(optimized_uri(root, zone, source), storage_options=storage_options)
                         .to_pyarrow_dataset())
            parts.append(f"SELECT * FROM {name} WHERE _source_file IN ({', '.join(repr(p) for p in paths)})")
        con.execute(f"CREATE OR REPLACE VIEW bronze_{source} AS " + " UNION ALL BY NAME ".join(parts))


def duck() -> duckdb.DuckDBPyConnection:
    """DuckDB connection that can read the lake on RustFS (no views yet)."""
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    endpoint = urlparse(settings.s3_endpoint)
    con.execute(
        "CREATE SECRET lake (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE 'path', USE_SSL ?, REGION 'us-east-1')",
        [settings.s3_access_key, settings.s3_secret_key, endpoint.netloc, endpoint.scheme == "https"],
    )
    prepare(con)
    return con


def refresh(con: duckdb.DuckDBPyConnection, previous: list | None = None) -> list:
    """(Re)build the bronze views from the current registry, picking up new and compacted files.

    Creating the views makes DuckDB read every file's schema, which is the slow part, so
    nothing is rebuilt when the registry is unchanged since `previous`. Returns the registry rows.
    """
    with ops.connect() as pg:
        files = pg.execute("SELECT source, zone, format, path, status FROM ops.file_registry ORDER BY path").fetchall()
    if files != previous:
        register_bronze_views(con, f"s3://{settings.bucket}", files, storage.delta_options())
    return files


def connect() -> duckdb.DuckDBPyConnection:
    """DuckDB connection with a bronze view per registered source."""
    con = duck()
    refresh(con)
    return con
