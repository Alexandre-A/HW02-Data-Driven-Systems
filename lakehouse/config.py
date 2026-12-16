"""Settings loaded from .env (see .env.example)."""
import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    s3_endpoint: str = os.getenv("S3_ENDPOINT", "http://localhost:9000")
    s3_access_key: str = os.getenv("RUSTFS_ACCESS_KEY", "")
    s3_secret_key: str = os.getenv("RUSTFS_SECRET_KEY", "")
    bucket: str = os.getenv("LAKE_BUCKET", "lake")
    webhook_port: int = int(os.getenv("WEBHOOK_PORT", "3020"))
    pg_dsn: str = (
        f"host={os.getenv('POSTGRES_HOST', 'localhost')} port={os.getenv('POSTGRES_PORT', '5432')} "
        f"user={os.getenv('POSTGRES_USER', 'lake')} password={os.getenv('POSTGRES_PASSWORD', 'lake-dev')} "
        f"dbname={os.getenv('POSTGRES_DB', 'lake')}"
    )


settings = Settings()
