"""Settings loaded from .env (see .env.example)."""
import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    s3_endpoint: str = os.getenv("S3_ENDPOINT", "http://localhost:9000")
    # The CLI's identity: LAKE_* if set (e.g. a tenant's key), else the RustFS root account (admin).
    # Both come from the same pair, never one from each.
    s3_access_key: str = os.getenv("LAKE_ACCESS_KEY") or os.getenv("RUSTFS_ROOT_USER", "")
    s3_secret_key: str = (os.getenv("LAKE_SECRET_KEY", "") if os.getenv("LAKE_ACCESS_KEY")
                          else os.getenv("RUSTFS_ROOT_PASSWORD", ""))
    bucket: str = os.getenv("LAKE_BUCKET", "lake")
    webhook_port: int = int(os.getenv("WEBHOOK_PORT", "3020"))
    # Compaction policy (`lake middleware run`): a partition is compacted when its source is
    # used and slow, and the partition is fragmented and closed. See lakehouse/middleware/policy.py.
    compact_interval_s: float = float(os.getenv("COMPACT_INTERVAL_S", "30"))     # how often the loop checks
    compact_window_min: int = int(os.getenv("COMPACT_WINDOW_MIN", "60"))         # query history it looks at
    compact_min_queries: int = int(os.getenv("COMPACT_MIN_QUERIES", "1"))        # used: at least this many queries
    compact_min_p95_ms: float = float(os.getenv("COMPACT_MIN_P95_MS", "500"))    # slow: p95 at least this
    compact_min_files: int = int(os.getenv("COMPACT_MIN_FILES", "20"))           # fragmented: at least this many raw files
    compact_max_avg_kb: float = float(os.getenv("COMPACT_MAX_AVG_KB", "1024"))   # ... averaging under this size
    compact_quiet_min: float = float(os.getenv("COMPACT_QUIET_MIN", "5"))        # closed: no new file for this long
    compact_delta_min_files: int = int(os.getenv("COMPACT_DELTA_MIN_FILES", "10"))  # optimize a Delta partition with this many files
    compact_vacuum_hours: int = int(os.getenv("COMPACT_VACUUM_HOURS", "0"))         # extra margin before vacuum deletes
    lease_ttl_s: int = int(os.getenv("LEASE_TTL_S", "600"))      # a reader's lease on a Delta version lasts this long unrenewed
    # Read each object from S3 in one GET instead of many range requests. Raw files are small, and
    # DuckDB's Excel reader does dozens of range requests per file (about 1 s per file on RustFS,
    # benchmark E2); whole-file reads cut that to milliseconds. The cost: a query that needs only part
    # of a big Parquet file downloads all of it. See bench E2 before turning it off.
    s3_whole_files: bool = os.getenv("S3_WHOLE_FILES", "true").lower() == "true"
    pg_dsn: str = (
        f"host={os.getenv('POSTGRES_HOST', 'localhost')} port={os.getenv('POSTGRES_PORT', '5432')} "
        f"user={os.getenv('POSTGRES_USER', 'lake')} password={os.getenv('POSTGRES_PASSWORD', 'lake-dev')} "
        f"dbname={os.getenv('POSTGRES_DB', 'lake')}"
    )


settings = Settings()
