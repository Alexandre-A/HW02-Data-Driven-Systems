"""Shared fixtures: a small lake on local folders (no RustFS, no Postgres), like P1's bronze tests."""
import random
from datetime import datetime, timezone

import duckdb
import pytest

from datagen.generate import FORMATS, make_file
from lakehouse.bronze import prepare, register_bronze_views

NOW = datetime(2026, 12, 16, tzinfo=timezone.utc)


class Lake:
    """Files written under tmp_path in the raw/ layout, plus the registry rows bronze needs."""

    def __init__(self, root):
        self.root = root
        self.files = []          # (source, zone, format, key, status)
        self.rng = random.Random(7)

    def add(self, source: str, rows: list[dict], fmt: str = "jsonl", tenant: str | None = None,
            day: str = "2026-12-16") -> str:
        """Write `rows` of `source` as one file in format `fmt`. Returns its key."""
        return self._write(source, FORMATS[fmt](rows), fmt, tenant, day)

    def gen(self, source: str, fmt: str = "jsonl", tenant: str | None = None, n: int = 3,
            day: str = "2026-12-16") -> str:
        """Write one file of synthetic rows from datagen."""
        return self._write(source, make_file(source, fmt, self.rng, n, NOW, tenant), fmt, tenant, day)

    def redeliver(self, key: str, day: str) -> str:
        """The same file arriving again on another day (same bytes, same name)."""
        source, zone, fmt, _, _ = next(f for f in self.files if f[3] == key)
        tenant = None if zone == "public" else zone
        return self._write(source, (self.root / key).read_bytes(), fmt, tenant, day)

    def _write(self, source, data, fmt, tenant, day) -> str:
        zone = f"private/tenant_id={tenant}" if tenant else "public"
        key = f"raw/{zone}/{source}/arrival_date={day}/f{len(self.files)}.{fmt}"
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        self.files.append((source, tenant or "public", fmt, key, "registered"))
        return key

    def bronze(self, rescue: dict | None = None) -> duckdb.DuckDBPyConnection:
        """A DuckDB connection with the bronze views of every file written so far. `rescue`: files with a
        type change ({key: {column: reference type}}), read with their values rescued (bronze.rescued_sql)."""
        con = duckdb.connect()
        prepare(con)
        if self.files:
            register_bronze_views(con, str(self.root), self.files, rescue=rescue)
        return con


@pytest.fixture
def bronze_lake(tmp_path):
    return Lake(tmp_path)


# ---------- integration: tests that need the docker stack (Postgres, RustFS) ----------

def pytest_configure(config):
    config.addinivalue_line("markers", "integration: needs the docker stack running (skipped otherwise)")


@pytest.fixture(scope="session")
def pg_admin():
    """Postgres as the platform (owner of ops and crm). Skips the test when Postgres is down."""
    import psycopg

    from lakehouse import ops

    try:
        con = ops.connect()
    except psycopg.OperationalError:
        pytest.skip("Postgres is not running (docker compose up -d)")
    con.autocommit = True
    yield con
    con.close()
