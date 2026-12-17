"""refresh(zones=...) builds bronze views over the given zones only (integration: needs the stack up)."""
import uuid

import psycopg
import pytest

from lakehouse import bronze, ops, storage
from lakehouse.arrival import watcher
from lakehouse.config import settings


@pytest.fixture
def three_zones():
    """One CSV each in public, nike and adidas, under a throwaway source name."""
    try:
        with ops.connect():
            pass
    except psycopg.OperationalError:
        pytest.skip("Postgres not reachable")
    source = f"zt{uuid.uuid4().hex[:8]}"
    keys = [f"raw/public/{source}/arrival_date=2026-12-01/a.csv",
            f"raw/private/tenant_id=nike/{source}/arrival_date=2026-12-01/a.csv",
            f"raw/private/tenant_id=adidas/{source}/arrival_date=2026-12-01/a.csv"]
    for key, who in zip(keys, ["public", "nike", "adidas"]):
        storage.put_bytes(key, f"who\n{who}\n".encode())
    watcher.scan_once()
    yield source
    with ops.connect() as pg:
        pg.execute("DELETE FROM ops.file_registry WHERE source = %s", (source,))
    for key in keys:
        storage.s3_client().delete_object(Bucket=settings.bucket, Key=key)


def rows(con, source):
    return sorted(r[0] for r in con.execute(f"SELECT who FROM bronze_{source}").fetchall())


def test_without_zones_every_zone_is_in_the_view(three_zones):
    con = bronze.duck()
    bronze.refresh(con, [three_zones])
    assert rows(con, three_zones) == ["adidas", "nike", "public"]


def test_zones_keep_only_those_zones(three_zones):
    con = bronze.duck()
    bronze.refresh(con, [three_zones], zones=["public", "nike"])
    assert rows(con, three_zones) == ["nike", "public"]


def test_source_with_no_file_in_the_zones_gets_no_view(three_zones):
    con = bronze.duck()
    bronze.refresh(con, [three_zones], zones=["puma"])
    assert con.execute("SELECT count(*) FROM duckdb_views() WHERE view_name = ?",
                       [f"bronze_{three_zones}"]).fetchone()[0] == 0


def test_built_state_is_per_zone_set(three_zones):
    """A connection refreshed for nike, then for everything, must rebuild: same source, other files."""
    con = bronze.duck()
    built = bronze.refresh(con, [three_zones], zones=["public", "nike"])
    bronze.refresh(con, [three_zones], built=built)
    assert rows(con, three_zones) == ["adidas", "nike", "public"]


def test_files_waiting_for_a_decision_stay_out(three_zones):
    """pending (schema change to confirm) and quarantined files are not read by any view."""
    with ops.connect() as pg:
        pg.execute("UPDATE ops.file_registry SET status = 'pending' WHERE source = %s AND zone = 'nike'", (three_zones,))
        pg.execute("UPDATE ops.file_registry SET status = 'quarantined' WHERE source = %s AND zone = 'adidas'",
                   (three_zones,))
    con = bronze.duck()
    bronze.refresh(con, [three_zones])
    assert rows(con, three_zones) == ["public"]
