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


def test_lineage_comes_from_what_each_view_really_reads(bronze_lake):
    """Edges are read from the views' SQL in the session, not from a list kept by hand."""
    edges = set(catalog.lineage(full_con(bronze_lake)))
    assert ("gold_overview", "gold_fact_campaign_month") in edges
    assert ("gold_fact_campaign_month", "silver_kpis") in edges
    assert ("silver_kpis", "bronze_kpis") in edges
    assert ("silver_kpis", "dim_figure_alias") in edges                # a real read no list had
    assert ("bronze_kpis", "files: kpis") in edges
    assert not any(a.startswith("silver_contracts") for a, _ in edges)   # no contract files: no view


def test_a_new_source_shows_up_on_its_own(bronze_lake):
    bronze_lake.add("sales", [{"store": "Lisboa", "amount": 1200}], "csv")
    edges = set(catalog.lineage(full_con(bronze_lake)))
    assert ("bronze_sales", "files: sales") in edges
    assert not any(b == "bronze_sales" for _, b in edges)               # nothing reads it yet: no silver


def test_the_files_node_says_what_the_view_reads(bronze_lake):
    bronze_lake.gen("news", "csv")
    labels = catalog.file_labels(full_con(bronze_lake))
    assert labels["files: news"].splitlines()[1:] == ["2 raw (csv 1, jsonl 1)"]
    assert labels["files: kpis"].splitlines()[1:] == ["1 raw (xlsx 1)"]


def test_an_attached_database_is_a_leaf(bronze_lake):
    """The CRM is attached Postgres in a session; here an attached DuckDB stands in for it."""
    con = full_con(bronze_lake)
    con.execute("ATTACH ':memory:' AS crm")
    con.execute("CREATE SCHEMA crm.crm")
    con.execute("CREATE TABLE crm.crm.campaign_budget (tenant_id VARCHAR)")
    con.execute("CREATE VIEW silver_campaign_budget AS SELECT * FROM crm.crm.campaign_budget")
    assert ("silver_campaign_budget", "duckdb: crm.campaign_budget") in set(catalog.lineage(con))


def test_dot_draws_the_edges_with_their_labels(bronze_lake):
    con = full_con(bronze_lake)
    text = catalog.dot(catalog.lineage(con), catalog.file_labels(con))
    assert "digraph" in text and '"bronze_kpis" -> "files: kpis"' in text and "1 raw (xlsx 1)" in text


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
