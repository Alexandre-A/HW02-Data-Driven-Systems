"""Postgres connection (ops schema)."""
from pathlib import Path

import psycopg

from lakehouse.config import settings

SCHEMA_FILE = Path(__file__).resolve().parent.parent / "ops" / "schema.sql"


def connect() -> psycopg.Connection:
    return psycopg.connect(settings.pg_dsn)


def apply_schema() -> None:
    with connect() as con:
        con.execute(SCHEMA_FILE.read_text())
