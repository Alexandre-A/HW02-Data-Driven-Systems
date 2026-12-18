"""The admin's schema review: pending files, confirm / reject, history, and which views a change reaches."""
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


def test_only_the_admin_decides_type_changes():
    for call in (lambda: schema_review.pending(NIKE),
                 lambda: schema_review.confirm(NIKE, "x.csv"), lambda: schema_review.reject(NIKE, "x.csv")):
        with pytest.raises(PermissionError):
            call()


# ---------- against Postgres ----------

@pytest.fixture
def drifted(tmp_path, pg_admin):
    """Two files of a throwaway nike source whose second and third change a column's type: pending."""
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
def test_pending_lists_each_file_with_its_type_changes_and_reach(drifted):
    source, files, _ = drifted
    mine = [p for p in schema_review.pending(ADMIN) if p["source"] == source]
    assert [p["path"] for p in mine] == [files["typed"], files["typed2"]]
    assert mine[0]["zone"] == "nike" and mine[0]["reaches"] == "nike only"
    assert ("Impressions", "BIGINT", "VARCHAR") in mine[0]["changes"]
    assert mine[0]["affected"] == [f"bronze_{source}"]


@pytest.mark.integration
def test_confirm_and_reject_record_the_admin(drifted, pg_admin):
    source, files, root = drifted
    schema_review.confirm(ADMIN, files["typed"], root=root)
    schema_review.reject(ADMIN, files["typed2"])
    assert _status(pg_admin, files["typed"]) == "registered"
    assert _status(pg_admin, files["typed2"]) == "quarantined"
    rows = {(h["file"], h["state"], h["resolved_by"]) for h in schema_review.history(ADMIN, limit=500)
            if h["source"] == source and h["change"] == "type"}
    assert rows == {("typed.csv", "confirmed", "admin"), ("typed2.csv", "rejected", "admin")}


@pytest.mark.integration
def test_a_tenant_sees_only_its_own_zones_drift_history(drifted):
    source, files, _ = drifted
    assert {h["zone"] for h in schema_review.history(NIKE, limit=5000)} <= {"nike"}
    assert any(h["path"] == files["typed"] for h in schema_review.history(NIKE, limit=5000))
    assert not any(h["source"] == source for h in schema_review.history(User("bea", "adidas", "analyst"), limit=5000))
