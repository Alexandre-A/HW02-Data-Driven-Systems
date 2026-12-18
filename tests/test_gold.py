"""Gold: a star schema (views) over silver, and one semantic view joining every source."""
from datetime import date

import pytest

from lakehouse import access, gold, silver

KPI = {"Athlete": "RCS", "Month": "2026-11", "Impressions": 4_000_000, "Engagements": 80_000,
       "Campaign": "Nike Run 2026"}


def contract(athlete="Rui Costa Silva", start="2025-01-01", end="2027-12-31", fee="EUR 1,200,000",
             signed="2024-12-01", sponsor="Nike (fictional)"):
    return {"sponsor": sponsor, "athlete": athlete, "signed": signed, "start_date": start, "end_date": end,
            "annual_fee": fee, "exclusivity": "Yes", "impressions_target": "5,000,000 per month"}


def news_row(id_, published, persons, outlet="Pitchside", tone=2.0):
    return {"id": id_, "title": f"Story {id_}", "url": f"https://example.com/{id_}", "outlet": outlet,
            "published": published, "persons": persons, "tone": tone}


def budget_view(con, rows):
    """Stands in for the CRM table the access layer attaches (crm.crm.campaign_budget)."""
    values = ", ".join(f"({i}, '{t}', '{f}', 'C', DATE '{m}', '{ch}', {b}, {s})"
                       for i, t, f, m, ch, b, s in rows)
    con.execute("CREATE OR REPLACE VIEW silver_campaign_budget AS SELECT * FROM (VALUES " + values +
                ") t(id, tenant_id, figure_id, campaign, month, channel, budget_eur, spent_eur)")


def gold_con(lake, budget=None):
    con = lake.bronze()
    silver.register_silver_views(con)
    if budget:
        budget_view(con, budget)
    gold.register_gold_views(con)
    return con


# ---------- dimensions ----------

def test_date_dimension_is_generated_with_calendar_attributes(bronze_lake):
    con = gold_con(bronze_lake)
    row = con.execute("SELECT year, quarter, month_start, weekday, is_weekend, is_holiday "
                      "FROM gold_dim_date WHERE date = DATE '2026-12-08'").fetchone()
    assert row == (2026, 4, date(2026, 12, 1), "Tuesday", False, True)      # Imaculada Conceição
    assert con.execute("SELECT is_holiday, is_weekend FROM gold_dim_date "
                       "WHERE date = DATE '2026-12-12'").fetchone() == (False, True)


def test_contract_history_is_scd2(bronze_lake):
    bronze_lake.add("contracts", [contract(), contract(start="2026-07-01", end="2028-12-31",
                                                       fee="EUR 2,000,000", signed="2026-06-15")],
                    "pdf", tenant="nike")
    con = gold_con(bronze_lake)
    rows = con.execute("SELECT version, valid_from, valid_to, is_current, annual_fee_eur FROM gold_dim_contract "
                       "WHERE figure_id = 'fig-01' ORDER BY version").fetchall()
    assert rows == [(1, date(2025, 1, 1), date(2026, 6, 30), False, 1_200_000),
                    (2, date(2026, 7, 1), date(2028, 12, 31), True, 2_000_000)]


# ---------- facts ----------

def test_media_month_counts_public_mentions_and_pageviews(bronze_lake):
    bronze_lake.add("news", [news_row("a1", "2026-11-03T10:00:00Z", ["RCS"], tone=2.0),
                             news_row("a2", "2026-11-20T10:00:00Z", ["Rui Costa Silva", "Ferraz"], tone=4.0)])
    bronze_lake.add("pageviews", [{"article": "Rui_Costa_Silva", "date": "20261101", "views": 100},
                                  {"article": "Rui_Costa_Silva", "date": "20261102", "views": 50}], "csv")
    con = gold_con(bronze_lake)
    row = con.execute("SELECT mentions, avg_tone, pageviews FROM gold_fact_media_month "
                      "WHERE figure_id = 'fig-01' AND month = DATE '2026-11-01'").fetchone()
    assert row == (2, 3.0, 150)


def test_media_month_builds_from_pageviews_alone(bronze_lake):
    # no news yet: the pageviews part is the only one, so it must name the columns (found by bench E8)
    bronze_lake.add("pageviews", [{"article": "Rui_Costa_Silva", "date": "20261101", "views": 100}], "csv")
    con = gold_con(bronze_lake)
    row = con.execute("SELECT mentions, avg_tone, pageviews FROM gold_fact_media_month "
                      "WHERE figure_id = 'fig-01'").fetchone()
    assert row == (0, None, 100)


# ---------- the semantic view: one row per tenant, athlete and month, every source ----------

@pytest.fixture
def everything(bronze_lake):
    files = {
        "kpis": bronze_lake.add("kpis", [KPI], "xlsx", tenant="nike"),
        "contracts": bronze_lake.add("contracts", [contract()], "pdf", tenant="nike"),
        "news": bronze_lake.add("news", [news_row("a1", "2026-11-03T10:00:00Z", ["RCS"])]),
        "pageviews": bronze_lake.add("pageviews", [{"article": "Rui_Costa_Silva", "date": "20261101",
                                                    "views": 100}], "csv"),
        "adidas_kpis": bronze_lake.add("kpis", [KPI | {"Impressions": 1_000_000, "Campaign": "Adi"}], "xlsx",
                                       tenant="adidas"),
    }
    budget = [(7, "nike", "fig-01", "2026-11-01", "social", 100_000, 80_000),
              (8, "nike", "fig-01", "2026-11-01", "tv", 50_000, 20_000)]
    return gold_con(bronze_lake, budget), files


def test_overview_joins_excel_pdf_json_csv_and_postgres(everything):
    con, _ = everything
    row = con.execute("SELECT name, impressions, engagements, budget_eur, spent_eur, monthly_fee_eur, "
                      "mentions, pageviews, cost_per_1k_impressions FROM gold_overview "
                      "WHERE tenant_id = 'nike' AND figure_id = 'fig-01' AND month = DATE '2026-11-01'").fetchone()
    # cost = (spent 100,000 + fee 1,200,000 / 12) / 4,000,000 impressions * 1000
    assert row == ("Rui Costa Silva", 4_000_000, 80_000, 150_000, 100_000, 100_000, 1, 100, 50.0)


def test_overview_lists_the_files_and_rows_behind_each_number(everything):
    con, files = everything
    sources = con.execute("SELECT _sources FROM gold_overview WHERE tenant_id = 'nike'").fetchone()[0]
    assert {files[s] for s in ("kpis", "contracts", "news", "pageviews")} <= _keys(sources)
    assert {"postgres:crm.campaign_budget#7", "postgres:crm.campaign_budget#8"} <= set(sources)
    assert not any("adidas" in s for s in sources)


def test_overview_keeps_tenants_apart(everything):
    con, files = everything
    row = con.execute("SELECT impressions, budget_eur, monthly_fee_eur, mentions, _sources FROM gold_overview "
                      "WHERE tenant_id = 'adidas'").fetchone()
    assert row[:4] == (1_000_000, None, None, 1)           # public mentions yes; nike's budget and fee no
    assert not any("tenant_id=nike" in s for s in row[4])


def _keys(sources):
    """Source entries as lake keys (raw/...), whatever root the files were read from."""
    return {"raw/" + s.split("/raw/", 1)[1] if "/raw/" in s else s for s in sources}


# ---------- which views exist, and what the query log records ----------

def test_only_news_gives_public_gold_only(bronze_lake):
    bronze_lake.add("news", [news_row("a1", "2026-11-03T10:00:00Z", ["RCS"])])
    con = gold_con(bronze_lake)
    views = {r[0] for r in con.execute("SELECT view_name FROM duckdb_views() WHERE view_name LIKE 'gold_%'").fetchall()}
    assert {"gold_dim_date", "gold_dim_outlet", "gold_fact_mentions", "gold_fact_media_month"} <= views
    assert "gold_overview" not in views and "gold_dim_contract" not in views


def test_gold_queries_are_logged_against_their_bronze_sources():
    assert access.logged_sources("SELECT * FROM gold_overview") == ["contracts", "kpis", "news", "pageviews"]
    assert access.logged_sources("SELECT * FROM gold_dim_date") == []
