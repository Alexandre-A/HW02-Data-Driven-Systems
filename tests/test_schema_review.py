"""Schema review: the drift history (with what each type change rescued), quarantine by the admin, and
which views a change reaches."""
import random
import uuid
from datetime import datetime, timezone

import duckdb
import pytest

from datagen.generate import make_file
from lakehouse import schema_review
from lakehouse.access import User

ADMIN = User("admin", None, "admin")
NIKE = User("ana", "nike", "analyst")
NOW = datetime(2026, 12, 18, tzinfo=timezone.utc)


def test_affected_views_go_from_the_source_up_to_gold():
    views = schema_review.affected("kpis")
    assert {"bronze_kpis", "silver_kpis", "silver_unresolved", "gold_fact_campaign_month", "gold_overview"} <= set(views)
    assert "silver_news" not in views and "gold_fact_media_month" not in views
    assert views.index("bronze_kpis") < views.index("silver_kpis") < views.index("gold_overview")   # bottom up


def test_a_new_source_affects_only_its_bronze_view():
    assert schema_review.affected("sales") == ["bronze_sales"]


def test_who_a_zone_reaches():
    assert schema_review.reaches("public") == "every tenant"
    assert schema_review.reaches("nike") == "nike only"


def test_only_the_admin_quarantines():
    with pytest.raises(PermissionError):
        schema_review.reject(NIKE, "x.csv")


# ---------- against Postgres ----------

@pytest.fixture
def drifted(tmp_path, pg_admin):
    """Three files of a throwaway nike source whose second and third change a column's type."""
    from lakehouse import drift, ops
    from lakehouse.arrival.watcher import parse_key
    from lakehouse.bronze import prepare

    ops.apply_schema()
    source = f"sr{uuid.uuid4().hex[:8]}"
    con = duckdb.connect()
    prepare(con)
    files = {}
    for name, kind in [("base", None), ("typed", "type"), ("typed2", "type")]:
        key = f"raw/private/tenant_id=nike/{source}/arrival_date=2026-12-18/{name}.csv"
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_bytes(make_file("kpis", "csv", random.Random(1), 3, NOW, "nike", kind))
        pg_admin.execute("INSERT INTO ops.file_registry (path, zone, source, arrival_date, size_bytes, etag, format) "
                         "VALUES (%s, 'nike', %s, '2026-12-18', 1, '', 'csv')", (key, source))
        drift.check(pg_admin, con, str(tmp_path), parse_key(key))
        files[name] = key
    yield source, files, str(tmp_path)
    pg_admin.execute("DELETE FROM ops.file_registry WHERE source = %s", (source,))
    pg_admin.execute("DELETE FROM ops.schemas WHERE source = %s", (source,))


def _status(pg, path):
    return pg.execute("SELECT status FROM ops.file_registry WHERE path = %s", (path,)).fetchone()[0]


@pytest.mark.integration
def test_type_changes_are_in_the_views_and_in_the_history_with_their_counts(drifted, pg_admin):
    source, files, _ = drifted
    assert _status(pg_admin, files["typed"]) == "registered"           # no decision: in at once
    rows = [h for h in schema_review.history(ADMIN, limit=500) if h["source"] == source and h["change"] == "type"]
    assert {(h["file"], h["state"]) for h in rows} == {("typed.csv", "rescued"), ("typed2.csv", "rescued")}
    assert all((h["values_total"], h["values_fit"], h["values_converted"]) == (3, 0, 3) for h in rows)


@pytest.mark.integration
def test_quarantine_records_the_admin(drifted, pg_admin):
    source, files, _ = drifted
    schema_review.reject(ADMIN, files["typed2"])
    assert _status(pg_admin, files["typed2"]) == "quarantined"
    rows = {(h["file"], h["state"], h["resolved_by"]) for h in schema_review.history(ADMIN, limit=500)
            if h["source"] == source and h["change"] == "type"}
    assert ("typed2.csv", "quarantined", "admin") in rows


@pytest.mark.integration
def test_a_tenant_sees_only_its_own_zones_drift_history(drifted):
    source, files, _ = drifted
    assert {h["zone"] for h in schema_review.history(NIKE, limit=5000)} <= {"nike"}
    assert any(h["path"] == files["typed"] for h in schema_review.history(NIKE, limit=5000))
    assert not any(h["source"] == source for h in schema_review.history(User("bea", "adidas", "analyst"), limit=5000))
