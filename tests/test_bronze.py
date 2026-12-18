import random
from datetime import datetime, timezone

import duckdb
import pytest

from datagen.generate import make_file
from lakehouse.bronze import prepare, register_bronze_views

DAY = "arrival_date=2026-12-16"
NOW = datetime(2026, 12, 16, tzinfo=timezone.utc)


def lake(tmp_path, specs):
    """specs: (source, format, tenant). Writes one file each and returns registry-style rows."""
    rng, files = random.Random(7), []
    for i, (source, fmt, tenant) in enumerate(specs):
        zone = f"private/tenant_id={tenant}" if tenant else "public"
        key = f"raw/{zone}/{source}/{DAY}/f{i}.{fmt}"
        path = tmp_path / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(make_file(source, fmt, rng, 2, NOW, tenant))
        files.append((source, "public" if tenant is None else tenant, fmt, key, "registered"))
    con = duckdb.connect()
    prepare(con)
    register_bronze_views(con, str(tmp_path), files)
    return con


def test_one_source_mixes_formats(tmp_path):
    con = lake(tmp_path, [("news", "jsonl", None), ("news", "parquet", None), ("news", "csv", None)])
    n_files, day, vis = con.execute(
        "SELECT count(DISTINCT _source_file), any_value(arrival_date), any_value(visibility) FROM bronze_news"
    ).fetchone()
    assert n_files == 3 and str(day) == "2026-12-16" and vis == "public"


def test_every_format_in_one_select_and_a_pdf_csv_join(tmp_path):
    con = lake(tmp_path, [("news", "jsonl", None), ("news", "parquet", None), ("pageviews", "csv", None),
                          ("kpis", "xlsx", "nike"), ("contracts", "pdf", "nike")])
    everything = con.sql("""
        SELECT * FROM bronze_news
        UNION ALL BY NAME SELECT * FROM bronze_pageviews
        UNION ALL BY NAME SELECT * FROM bronze_kpis
        UNION ALL BY NAME SELECT * FROM bronze_contracts
    """)
    formats = {row[0].rsplit(".", 1)[1] for row in everything.select("_source_file").fetchall()}
    assert formats == {"jsonl", "parquet", "csv", "xlsx", "pdf"}
    assert con.execute("SELECT DISTINCT tenant_id, visibility FROM bronze_kpis").fetchall() == [("nike", "private")]

    # PDF (contract text) joined with CSV (pageviews) on the athlete's name
    joined = con.sql("""
        SELECT regexp_extract(c.text, 'Athlete: ([^\\n]+)', 1) AS athlete, p.views
        FROM bronze_contracts c
        JOIN bronze_pageviews p ON replace(p.article, '_', ' ') = regexp_extract(c.text, 'Athlete: ([^\\n]+)', 1)
    """).fetchall()
    assert joined and all(views > 0 for _, views in joined)


def test_unknown_formats_are_skipped(tmp_path):
    con = duckdb.connect()
    register_bronze_views(con, str(tmp_path),
                          [("misc", "public", "docx", "raw/public/misc/arrival_date=2026-12-16/x.docx", "registered")])
    assert con.execute("SELECT count(*) FROM duckdb_views() WHERE view_name = 'bronze_misc'").fetchone()[0] == 0


@pytest.mark.parametrize("fmt", ["csv", "xlsx"])
def test_a_quote_in_a_path_stays_inside_its_string(tmp_path, fmt):
    """Second line of defence, if a strange name ever gets registered: paths are escaped in the SQL."""
    key = f"raw/private/tenant_id=nike/kpis/arrival_date=2026-12-01/it's.{fmt}"
    (tmp_path / key).parent.mkdir(parents=True)
    (tmp_path / key).write_bytes(make_file("kpis", fmt, random.Random(1), 2, datetime.now(timezone.utc), "nike"))
    con = duckdb.connect()
    prepare(con)
    register_bronze_views(con, str(tmp_path), [("kpis", "nike", fmt, key, "registered")])
    assert con.execute("SELECT count(*), any_value(_source_file) FROM bronze_kpis").fetchone() == (2, f"{tmp_path}/{key}")
