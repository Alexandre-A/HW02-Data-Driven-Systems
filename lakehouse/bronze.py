"""Bronze views: SQL straight over the raw files, in their original format (no conversion)."""
from urllib.parse import urlparse

import duckdb

from lakehouse.config import settings

# source -> (file extension, DuckDB reader)
PUBLIC_SOURCES = {
    "news": ("jsonl", "read_json"),
    "pageviews": ("csv", "read_csv"),
}


def connect() -> duckdb.DuckDBPyConnection:
    """DuckDB connection that can read the lake on RustFS, with the bronze views registered."""
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    endpoint = urlparse(settings.s3_endpoint)
    con.execute(
        "CREATE SECRET lake (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE 'path', USE_SSL ?, REGION 'us-east-1')",
        [settings.s3_access_key, settings.s3_secret_key, endpoint.netloc, endpoint.scheme == "https"],
    )
    register_bronze_views(con, f"s3://{settings.bucket}")
    return con


def register_bronze_views(con: duckdb.DuckDBPyConnection, root: str) -> None:
    """Create one view per public source, bronze_<source>, over root/raw/public/<source>/.

    Columns: the source's own, plus _source_file, arrival_date (from the folder name),
    tenant_id (NULL for public data) and visibility.
    """
    for source, (ext, reader) in PUBLIC_SOURCES.items():
        glob = f"{root}/raw/public/{source}/arrival_date=*/*.{ext}"
        con.execute(f"""
            CREATE OR REPLACE VIEW bronze_{source} AS
            SELECT * EXCLUDE (filename), filename AS _source_file,
                   CAST(NULL AS VARCHAR) AS tenant_id, 'public' AS visibility
            FROM {reader}('{glob}', hive_partitioning = true, filename = true, union_by_name = true)
        """)
