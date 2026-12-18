"""Access layer against the real stack: a tenant's session uses the tenant's own RustFS key and CRM role."""
import random
import time
from datetime import datetime, timezone

import duckdb
import pytest

from datagen.generate import make_file, raw_key
from lakehouse import access, crm, ops, storage, tenants
from lakehouse.access import User
from lakehouse.arrival import watcher

pytestmark = pytest.mark.integration

NIKE = User("nike_analyst", "nike", "analyst")
ADMIN = User("admin", None, "admin")


DROPPED = []     # keys this module put in the lake, removed when it ends


def _drop(source, fmt, tenant=None, rows=3):
    rng, now = random.Random(), datetime.now(timezone.utc)
    key = raw_key(source, now, fmt, rng, tenant)
    storage.put_bytes(key, make_file(source, fmt, rng, rows, now, tenant))
    DROPPED.append(key)
    return key


@pytest.fixture(scope="module")
def stack(pg_admin):
    try:
        admin = tenants.is_admin()
    except Exception:
        admin = False
    if not admin:
        pytest.skip("RustFS is not running, or .env does not hold the admin key")
    ops.apply_schema()
    crm.apply_schema()
    keys = {}
    for t in ("nike", "adidas"):
        keys[t] = tenants.add_tenant(t) or tenants.rotate_key(t)
        crm.ensure_role(t)
    crm.seed()
    files = {"adidas_kpis": _drop("kpis", "xlsx", "adidas"), "nike_kpis": _drop("kpis", "xlsx", "nike"),
             "nike_contracts": _drop("contracts", "pdf", "nike"), "news": _drop("news", "jsonl")}
    watcher.scan_once()
    time.sleep(1)       # a new key can take a moment to be accepted
    yield keys, files
    pg_admin.execute("DELETE FROM ops.file_registry WHERE path = ANY(%s)", (DROPPED,))
    for key in DROPPED:
        storage.s3_client().delete_object(Bucket=storage.settings.bucket, Key=key)


@pytest.fixture(scope="module")
def nike(stack):
    s = access.connect(NIKE, credentials=stack[0]["nike"])
    yield s
    s.close()


def test_tenant_sees_public_and_own_rows_only(nike):
    tenants_seen = {r[0] for r in nike.run("SELECT DISTINCT tenant_id FROM bronze_kpis").rows}
    assert tenants_seen == {"nike"}
    assert nike.run("SELECT count(*) FROM bronze_news").rows[0][0] > 0


def test_tenant_gets_silver_views(nike):
    assert {r[0] for r in nike.run("SELECT DISTINCT tenant_id FROM silver_kpis").rows} == {"nike"}
    assert nike.run("SELECT count(*) FROM silver_contracts WHERE figure_id IS NOT NULL").rows[0][0] > 0


def test_admin_sees_every_tenant(stack):
    s = access.connect(ADMIN)
    try:
        seen = {r[0] for r in s.run("SELECT DISTINCT tenant_id FROM silver_kpis").rows}
    finally:
        s.close()
    assert {"nike", "adidas"} <= seen


def test_tenant_cannot_read_another_tenants_file_by_path(stack, nike):
    path = f"s3://{storage.settings.bucket}/{stack[1]['adidas_kpis']}"
    with pytest.raises(duckdb.Error):
        nike.run(f"SELECT * FROM read_xlsx('{path}')")


def test_tenant_cannot_reach_plain_http(nike):
    with pytest.raises(duckdb.PermissionException):      # refused by the engine, not by the server
        nike.run(f"SELECT * FROM read_text('{storage.settings.s3_endpoint}/')")


def test_tenant_cannot_read_local_files(nike):
    with pytest.raises(duckdb.PermissionException):
        nike.run("SELECT * FROM read_text('.env')")


def test_crm_budget_is_federated_with_row_level_security(nike):
    seen = {r[0] for r in nike.run("SELECT DISTINCT tenant_id FROM silver_campaign_budget").rows}
    assert seen == {"nike"}


def test_queries_are_logged_with_user_tenant_and_bronze_sources(pg_admin, nike):
    marker = f"/* t{random.getrandbits(32)} */"
    res = nike.run(f"SELECT count(*) {marker} FROM silver_kpis")
    row = pg_admin.execute("SELECT username, tenant, sources, rows, ok, duration_ms FROM ops.query_log "
                           "WHERE sql LIKE %s", (f"%{marker}%",)).fetchone()
    assert row[:5] == ("nike_analyst", "nike", ["kpis"], 1, True)
    assert row[5] == pytest.approx(res.total_ms, rel=0.01)


def test_refused_queries_are_logged_as_failed(pg_admin, nike):
    marker = f"t{random.getrandbits(32)}"
    with pytest.raises(access.QueryRefused):
        nike.run(f"CREATE SECRET {marker} (TYPE s3, KEY_ID 'a', SECRET 'b')")
    assert pg_admin.execute("SELECT ok FROM ops.query_log WHERE sql LIKE %s", (f"%{marker}%",)).fetchone() == (False,)


def test_a_file_arriving_after_connect_shows_up_in_the_next_query(nike):
    before = nike.run("SELECT count(DISTINCT _source_file) FROM bronze_kpis").rows[0][0]
    _drop("kpis", "xlsx", "nike")
    watcher.scan_once()
    assert nike.run("SELECT count(DISTINCT _source_file) FROM bronze_kpis").rows[0][0] == before + 1


def test_no_password_is_readable_from_the_session(nike):
    """The CRM login goes through a DuckDB secret, which the catalog shows redacted."""
    text = str(nike.run("SELECT * FROM duckdb_databases()").rows) + str(nike.run("SELECT * FROM duckdb_secrets()").rows)
    assert crm.dsn("nike").split("password=")[1] not in text


def test_tenant_gold_overview_joins_its_own_sources_only(nike):
    res = nike.run("SELECT DISTINCT tenant_id FROM gold_overview")
    assert {r[0] for r in res.rows} == {"nike"}
    budget = nike.run("SELECT count(*) FROM gold_overview WHERE budget_eur IS NOT NULL").rows[0][0]
    assert budget > 0                                       # CRM rows (Postgres) reach gold
    tokens = nike.run("SELECT DISTINCT unnest(_sources) AS s FROM gold_overview").rows
    assert not any("adidas" in t[0] for t in tokens)
