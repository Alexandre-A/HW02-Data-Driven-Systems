"""The catalog: which tables a session has, their columns, the files behind them, and lineage."""
import time

import pytest

from lakehouse import catalog, gold, silver
from lakehouse.access import User


def full_con(lake):
    lake.gen("news", "jsonl")
    lake.gen("kpis", "xlsx", tenant="nike")
    con = lake.bronze()
    silver.register_silver_views(con)
    gold.register_gold_views(con)
    return con


def test_tables_are_grouped_by_layer_with_description_and_columns(bronze_lake):
    con = full_con(bronze_lake)
    tables = {t["name"]: t for t in catalog.tables(con)}
    assert tables["bronze_kpis"]["layer"] == "bronze"
    assert tables["silver_kpis"]["layer"] == "silver"
    assert tables["gold_overview"]["layer"] == "gold"
    assert tables["dim_figure"]["layer"] == "silver"
    assert tables["silver_kpis"]["description"]
    assert ("impressions", "BIGINT") in tables["silver_kpis"]["columns"]
    assert "silver_contracts" not in tables                   # no contract files: no view


def test_every_silver_and_gold_view_has_a_description():
    names = set(silver.DEPENDS) | set(gold.READS) | {"silver_campaign_budget"}
    assert names <= set(catalog.DESCRIPTIONS)


def test_lineage_goes_from_gold_down_to_the_files():
    edges = set(catalog.lineage())
    assert ("gold_overview", "gold_fact_campaign_month") in edges
    assert ("gold_fact_campaign_month", "silver_kpis") in edges
    assert ("silver_kpis", "bronze_kpis") in edges
    assert ("bronze_kpis", "files: kpis") in edges
    assert ("gold_fact_campaign_month", "silver_campaign_budget") in edges
    assert ("silver_campaign_budget", "postgres: crm.campaign_budget") in edges


def test_lineage_can_be_limited_to_the_tables_a_session_has():
    edges = catalog.lineage({"silver_kpis", "bronze_kpis"})
    assert edges == [("bronze_kpis", "files: kpis"), ("silver_kpis", "bronze_kpis")]
    assert 'digraph' in catalog.dot(edges)


@pytest.mark.integration
def test_the_admin_sees_every_registered_file(pg_admin):
    from lakehouse import ops
    ops.apply_schema()
    paths = ["raw/private/tenant_id=nike/kpis/arrival_date=2026-12-18/catalog_test_n.csv",
             "raw/private/tenant_id=adidas/kpis/arrival_date=2026-12-18/catalog_test_a.csv"]
    for p, zone in zip(paths, ["nike", "adidas"]):
        pg_admin.execute("INSERT INTO ops.file_registry (path, zone, source, arrival_date, size_bytes, format) "
                         "VALUES (%s, %s, 'kpis', '2026-12-18', 10, 'csv') ON CONFLICT DO NOTHING", (p, zone))
    try:
        assert set(paths) <= {f["path"] for f in catalog.files(User("admin", None, "admin"))}
    finally:
        pg_admin.execute("DELETE FROM ops.file_registry WHERE path = ANY(%s)", (paths,))


@pytest.fixture(scope="module")
def nike_key(pg_admin):
    from lakehouse import ops, tenants
    try:
        if not tenants.is_admin():
            pytest.skip(".env does not hold the admin key")
    except Exception:
        pytest.skip("RustFS is not running")
    ops.apply_schema()
    key = tenants.add_tenant("nike") or tenants.rotate_key("nike")
    time.sleep(1)
    return key


@pytest.mark.integration
def test_files_come_from_what_the_users_key_can_list(nike_key, pg_admin):
    """Even a registry row wrongly labelled with Nike's zone stays hidden when RustFS won't list it."""
    from lakehouse import storage
    own = "raw/private/tenant_id=nike/kpis/arrival_date=2026-12-18/catalog_list_n.csv"
    foreign = "raw/private/tenant_id=adidas/kpis/arrival_date=2026-12-18/catalog_list_a.csv"
    for p in (own, foreign):
        storage.put_bytes(p, b"a,b\n1,2\n")
        pg_admin.execute("INSERT INTO ops.file_registry (path, zone, source, arrival_date, size_bytes, format) "
                         "VALUES (%s, 'nike', 'kpis', '2026-12-18', 8, 'csv') ON CONFLICT DO NOTHING", (p,))
    try:
        seen = {f["path"]: f for f in catalog.files(User("ana", "nike", "analyst"), nike_key)}
        assert own in seen and seen[own]["status"] == "registered"
        assert foreign not in seen
    finally:
        pg_admin.execute("DELETE FROM ops.file_registry WHERE path = ANY(%s)", ([own, foreign],))
        for p in (own, foreign):
            storage.s3_client().delete_object(Bucket=storage.settings.bucket, Key=p)


def test_a_tenants_files_need_its_own_key():
    with pytest.raises(ValueError):
        catalog.files(User("ana", "nike", "analyst"))


@pytest.mark.integration
def test_files_refuse_a_wrong_key(nike_key):
    from botocore.exceptions import ClientError
    with pytest.raises(ClientError):
        catalog.files(User("ana", "nike", "analyst"), (nike_key[0], "wrong-secret"))
