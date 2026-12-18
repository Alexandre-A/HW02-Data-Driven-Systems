"""Uploads from the app: always into the user's own zone, never over an existing file."""
import io
import time
from datetime import datetime, timezone

import openpyxl
import pytest

from lakehouse import access, ops, storage, tenants, upload
from lakehouse.access import User
from lakehouse.arrival import watcher

NIKE = User("ana", "nike", "analyst")
ADMIN = User("admin", None, "admin")
NOW = datetime(2026, 12, 18, 10, 15, 30, 123456, tzinfo=timezone.utc)


# ---------- where a file goes (no stack needed) ----------

def test_tenant_upload_goes_to_its_own_private_zone():
    key = upload.key_for(NIKE, "kpis", "report.xlsx", NOW)
    assert key.startswith("raw/private/tenant_id=nike/kpis/arrival_date=2026-12-18/report_")
    assert key.endswith(".xlsx")
    assert watcher.parse_key(key) is not None           # the watcher will register it


def test_admin_upload_goes_to_the_public_zone():
    assert upload.key_for(ADMIN, "news", "feed.jsonl", NOW).startswith("raw/public/news/arrival_date=2026-12-18/")


def test_the_same_name_twice_gives_two_keys_in_upload_order():
    first = upload.key_for(NIKE, "kpis", "report.xlsx", NOW)
    second = upload.key_for(NIKE, "kpis", "report.xlsx", NOW.replace(microsecond=123457))
    assert first != second and first < second         # silver: the later delivery wins


@pytest.mark.parametrize("source, name", [
    ("kpis", "it's.xlsx"), ("kpis", "a;b.csv"), ("kpis", "../x.csv"), ("kpis", "noextension"),
    ("kpis", "virus.exe"), ("Kpis", "r.csv"), ("kpis AS SELECT 1;--", "r.csv"), ("", "r.csv"),
])
def test_unsafe_or_unreadable_uploads_are_refused(source, name):
    with pytest.raises(upload.UploadRefused):
        upload.key_for(NIKE, source, name, NOW)


# ---------- against the stack ----------

def _xlsx(impressions):
    wb = openpyxl.Workbook()
    wb.active.append(["Athlete", "Month", "Impressions", "Engagements", "Campaign"])
    wb.active.append(["RCS", "2026-11", impressions, 1, "Upload test"])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


@pytest.fixture(scope="module")
def nike(pg_admin):
    try:
        if not tenants.is_admin():
            pytest.skip(".env does not hold the admin key")
    except Exception:
        pytest.skip("RustFS is not running")
    ops.apply_schema()
    # the tests' drift checks must not depend on (or change) the lake's own reference schemas for
    # nike's kpis: set them aside, put them back afterwards
    kept = pg_admin.execute("SELECT zone, source, format, version, columns::text, first_file, seen_at "
                            "FROM ops.schemas WHERE zone = 'nike' AND source = 'kpis'").fetchall()
    pg_admin.execute("DELETE FROM ops.schemas WHERE zone = 'nike' AND source = 'kpis'")
    key = tenants.add_tenant("nike") or tenants.rotate_key("nike")
    time.sleep(1)
    session = access.connect(NIKE, credentials=key)
    uploaded = []
    try:
        yield session, key, uploaded
    finally:
        session.close()
        pg_admin.execute("DELETE FROM ops.file_registry WHERE path = ANY(%s)", (uploaded,))
        pg_admin.execute("DELETE FROM ops.schemas WHERE zone = 'nike' AND source = 'kpis'")
        for row in kept:
            pg_admin.execute("INSERT INTO ops.schemas (zone, source, format, version, columns, first_file, seen_at) "
                             "VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s)", row)
        for k in uploaded:
            storage.s3_client().delete_object(Bucket=storage.settings.bucket, Key=k)


@pytest.mark.integration
def test_same_file_uploaded_twice_is_two_deliveries_and_the_latest_wins(nike, pg_admin):
    session, key, uploaded = nike
    first = upload.upload(NIKE, key, "kpis", "report.xlsx", _xlsx(111))
    second = upload.upload(NIKE, key, "kpis", "report.xlsx", _xlsx(222))
    uploaded += [first.path, second.path]
    assert first.path != second.path
    rows = pg_admin.execute("SELECT status FROM ops.file_registry WHERE path = ANY(%s)", (uploaded,)).fetchall()
    assert rows == [("registered",), ("registered",)]                # registered at once, no watcher needed
    got = session.run("SELECT impressions FROM silver_kpis WHERE campaign = 'Upload test'").rows
    assert got == [(222,)]


@pytest.mark.integration
def test_upload_uses_the_users_own_key(nike):
    _, key, _ = nike
    with pytest.raises(upload.UploadRefused):
        upload.upload(NIKE, (key[0], "wrong-secret"), "kpis", "report.xlsx", _xlsx(1))


@pytest.mark.integration
def test_an_unreadable_upload_is_refused_and_quarantined(nike, pg_admin):
    """A truncated spreadsheet would break the tenant's kpis view, and signing in with it: it is
    quarantined at once, the uploader told why, and the tenant's queries keep working."""
    session, key, uploaded = nike
    try:
        with pytest.raises(upload.UploadRefused, match="quarantined"):
            upload.upload(NIKE, key, "kpis", "cut_short.xlsx", b"PK\x03\x04 not really a spreadsheet")
    finally:        # the fixture removes it even if the test fails: left registered, it breaks nike's views
        rows = pg_admin.execute("SELECT path, status FROM ops.file_registry WHERE zone = 'nike' AND source = 'kpis' "
                                "AND path LIKE '%/cut_short_%'").fetchall()
        uploaded += [p for p, _ in rows]
    assert [s for _, s in rows] == ["quarantined"]
    session.run("SELECT count(*) FROM bronze_kpis")                  # still builds and runs


@pytest.mark.integration
def test_upload_runs_the_drift_check_and_a_type_change_still_goes_in(nike, pg_admin):
    session, key, uploaded = nike
    first = upload.upload(NIKE, key, "kpis", "drift.xlsx", _xlsx(5))
    second = upload.upload(NIKE, key, "kpis", "drift.xlsx", _xlsx("five"))     # a number sent as text
    uploaded += [first.path, second.path]
    assert ("type", "Impressions") in [(c[0], c[1]) for c in second.changes]
    status = pg_admin.execute("SELECT status FROM ops.file_registry WHERE path = %s", (second.path,)).fetchone()
    assert status == ("registered",)                                    # in at once: "five" is rescued
