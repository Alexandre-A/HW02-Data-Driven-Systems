"""Bronze views: SQL straight over the raw files, in whatever format they arrived (no conversion).

A source's view is built from ops.file_registry: one SELECT per format present in that
source, joined with UNION ALL BY NAME. So one source can mix formats (JSON lines and CSV,
say), and a file in a new format shows up as soon as READERS knows how to read it.
"""
import io
from collections import defaultdict
from urllib.parse import urlparse

import duckdb
from duckdb.sqltypes import BLOB, VARCHAR
from pypdf import PdfReader

from lakehouse import ops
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
    reader = PdfReader(io.BytesIO(content))
    return "\n".join(page.extract_text() or "" for page in reader.pages)


def register_bronze_views(con: duckdb.DuckDBPyConnection, root: str, files: list[tuple[str, str, str]]) -> None:
    """Create bronze_<source> for every source in `files`, a list of (source, format, key under root)."""
    con.execute("INSTALL excel; LOAD excel;")
    con.create_function("pdf_text", pdf_text, [BLOB], VARCHAR)

    by_source = defaultdict(lambda: defaultdict(list))
    for source, fmt, key in files:
        if fmt in READERS:
            by_source[source][fmt].append(f"{root}/{key}")

    for source, formats in by_source.items():
        parts = [READERS[fmt](paths) for fmt, paths in sorted(formats.items())]
        con.execute(f"CREATE OR REPLACE VIEW bronze_{source} AS " + " UNION ALL BY NAME ".join(parts))


def connect() -> duckdb.DuckDBPyConnection:
    """DuckDB connection that reads the lake on RustFS, with a bronze view per registered source."""
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    endpoint = urlparse(settings.s3_endpoint)
    con.execute(
        "CREATE SECRET lake (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE 'path', USE_SSL ?, REGION 'us-east-1')",
        [settings.s3_access_key, settings.s3_secret_key, endpoint.netloc, endpoint.scheme == "https"],
    )
    with ops.connect() as pg:
        files = pg.execute("SELECT source, format, path FROM ops.file_registry ORDER BY path").fetchall()
    register_bronze_views(con, f"s3://{settings.bucket}", files)
    return con
