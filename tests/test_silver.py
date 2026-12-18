"""Silver views over bronze: types, cleaning, deduplication and athlete resolution."""
from datetime import date

from lakehouse import silver


def silver_con(lake):
    con = lake.bronze()
    silver.register_silver_views(con)
    return con


def news_row(id_, title, outlet, published, persons, tone=1.0):
    return {"id": id_, "title": title, "url": f"https://example.com/{id_}", "outlet": outlet,
            "published": published, "persons": persons, "tone": tone}


# ---------- athletes ----------

def test_every_spelling_of_an_athlete_resolves_to_one_figure(bronze_lake):
    con = silver_con(bronze_lake)
    ids = {con.execute(f"SELECT figure_id FROM dim_figure_alias WHERE alias_norm = norm_name('{name}')").fetchone()[0]
           for name in ["Inês Valadares", "Ines Valadares", "  INES valadares ", "I. Valadares"]}
    assert ids == {"fig-04"}


def test_spelling_without_accents_resolves_although_not_listed(bronze_lake):
    con = silver_con(bronze_lake)
    rows = con.execute("SELECT figure_id FROM dim_figure_alias WHERE alias_norm = norm_name('S.  Braganca')").fetchall()
    assert rows == [("fig-06",)]


def test_pageview_articles_with_underscores_resolve(bronze_lake):
    bronze_lake.add("pageviews", [{"article": "Rui_Costa_Silva", "date": "20261215", "views": 10}], "csv")
    con = silver_con(bronze_lake)
    assert con.execute("SELECT figure_id FROM silver_pageviews").fetchall() == [("fig-01",)]


# ---------- which views exist ----------

def test_only_sources_present_get_a_silver_view(bronze_lake):
    bronze_lake.gen("news")
    con = bronze_lake.bronze()
    created = silver.register_silver_views(con)
    assert "silver_news" in created and "silver_kpis" not in created
    views = {r[0] for r in con.execute("SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall()}
    assert "silver_news" in views and "silver_kpis" not in views and "silver_contracts" not in views


def test_silver_views_map_to_their_bronze_sources():
    assert silver.bronze_sources(["silver_news_mentions", "silver_kpis", "dim_figure"]) == {"news", "kpis"}


# ---------- news ----------

def test_news_mentions_one_row_per_person_with_figure(bronze_lake):
    bronze_lake.add("news", [news_row("a1", "Ferraz and R. Silva draw", "Pitchside", "2026-12-15T10:00:00Z",
                                      ["Ferraz", "R. Silva"])])
    con = silver_con(bronze_lake)
    rows = con.execute("SELECT figure_id FROM silver_news_mentions ORDER BY figure_id").fetchall()
    assert rows == [("fig-01",), ("fig-03",)]


def test_news_published_is_a_timestamp_and_has_a_utc_date(bronze_lake):
    bronze_lake.add("news", [news_row("a1", "t", "Pitchside", "2026-12-15T23:30:00Z", ["RCS"])], "csv")
    con = silver_con(bronze_lake)
    typ, day = con.execute("SELECT typeof(published_at), published_date FROM silver_news").fetchone()
    assert typ == "TIMESTAMP WITH TIME ZONE" and day == date(2026, 12, 15)


def test_news_redelivered_article_counted_once(bronze_lake):
    rows = [news_row("a1", "t", "Pitchside", "2026-12-15T10:00:00Z", ["RCS"])]
    bronze_lake.add("news", rows, day="2026-12-15")
    bronze_lake.add("news", rows, "csv", day="2026-12-16")
    con = silver_con(bronze_lake)
    assert con.execute("SELECT count(*) FROM silver_news").fetchone()[0] == 1


def test_syndicated_copies_share_a_story(bronze_lake):
    bronze_lake.add("news", [
        news_row("a1", "Ferraz breaks club record", "Pitchside", "2026-12-15T10:00:00Z", ["Ferraz"]),
        news_row("a2", "Ferraz breaks club record", "Goal Line", "2026-12-15T12:00:00Z", ["Ferraz"]),
        news_row("a3", "Ferraz breaks club record", "Goal Line", "2026-12-10T12:00:00Z", ["Ferraz"]),
    ])
    con = silver_con(bronze_lake)
    rows = con.execute("SELECT article_id, story_outlets FROM silver_news ORDER BY article_id").fetchall()
    assert rows == [("a1", 2), ("a2", 2), ("a3", 1)]
    stories = con.execute("SELECT count(DISTINCT story_id) FROM silver_news").fetchone()[0]
    assert stories == 2


# ---------- pageviews ----------

def test_pageviews_typed(bronze_lake):
    bronze_lake.add("pageviews", [{"article": "Tiago_Ferraz", "date": "20261214", "views": 321}], "csv")
    con = silver_con(bronze_lake)
    assert con.execute("SELECT view_date, views, typeof(views) FROM silver_pageviews").fetchone() == \
        (date(2026, 12, 14), 321, "BIGINT")


def test_pageviews_latest_delivery_wins(bronze_lake):
    bronze_lake.add("pageviews", [{"article": "Tiago_Ferraz", "date": "20261214", "views": 1}], "csv", day="2026-12-14")
    bronze_lake.add("pageviews", [{"article": "Tiago_Ferraz", "date": "20261214", "views": 2}], "csv", day="2026-12-15")
    con = silver_con(bronze_lake)
    assert con.execute("SELECT views FROM silver_pageviews").fetchall() == [(2,)]


# ---------- kpis ----------

KPI = {"Athlete": "RCS", "Month": "2026-11", "Impressions": 5_000_000, "Engagements": 70_000,
       "Campaign": "Nike Run 2026"}


def test_kpis_canonical_names_and_types(bronze_lake):
    bronze_lake.add("kpis", [KPI], "xlsx", tenant="nike")
    con = silver_con(bronze_lake)
    row = con.execute("SELECT figure_id, month, impressions, typeof(impressions), engagements, campaign, tenant_id "
                  "FROM silver_kpis").fetchone()
    assert row == ("fig-01", date(2026, 11, 1), 5_000_000, "BIGINT", 70_000, "Nike Run 2026", "nike")


def test_kpis_renamed_column_still_lands_in_canonical_column(bronze_lake):
    renamed = {("athlete_name" if k == "Athlete" else k): v for k, v in KPI.items()} | {"Campaign": "Other"}
    bronze_lake.add("kpis", [KPI], "xlsx", tenant="nike")
    bronze_lake.add("kpis", [renamed], "xlsx", tenant="nike")
    con = silver_con(bronze_lake)
    assert con.execute("SELECT count(*) FROM silver_kpis WHERE figure_id = 'fig-01'").fetchone()[0] == 2


def test_kpis_latest_report_wins(bronze_lake):
    bronze_lake.add("kpis", [KPI], "xlsx", tenant="nike", day="2026-12-01")
    bronze_lake.add("kpis", [KPI | {"Impressions": 9}], "xlsx", tenant="nike", day="2026-12-02")
    con = silver_con(bronze_lake)
    assert con.execute("SELECT impressions FROM silver_kpis").fetchall() == [(9,)]


def test_an_accepted_rename_applies_only_to_its_zone(bronze_lake):
    """`Impressions` renamed `Imps` by both brands; only nike's rename was accepted (ops.column_mappings)."""
    renamed = {("Imps" if k == "Impressions" else k): v for k, v in KPI.items()}
    bronze_lake.add("kpis", [renamed], "xlsx", tenant="nike")
    bronze_lake.add("kpis", [renamed | {"Athlete": "Tiago Ferraz"}], "xlsx", tenant="adidas")
    con = bronze_lake.bronze()
    silver.register_silver_views(con, mappings=[("nike", "kpis", "Imps", "Impressions")])
    rows = dict(con.execute("SELECT tenant_id, impressions FROM silver_kpis").fetchall())
    assert rows == {"nike": 5_000_000, "adidas": None}


def test_without_mappings_a_renamed_column_is_empty(bronze_lake):
    bronze_lake.add("kpis", [{("Imps" if k == "Impressions" else k): v for k, v in KPI.items()}], "xlsx",
                    tenant="nike")
    con = silver_con(bronze_lake)
    assert con.execute("SELECT impressions FROM silver_kpis").fetchall() == [(None,)]


# ---------- contracts ----------

def test_contracts_one_row_per_contract_with_typed_fields(bronze_lake):
    bronze_lake.gen("contracts", "pdf", tenant="nike", n=3)
    con = silver_con(bronze_lake)
    rows = con.execute("SELECT figure_id, signed, start_date, typeof(annual_fee_eur), annual_fee_eur > 0, "
                   "typeof(exclusivity), impressions_target, tenant_id FROM silver_contracts "
                   "ORDER BY figure_id").fetchall()
    assert [r[0] for r in rows] == ["fig-01", "fig-02", "fig-03"]
    for _, signed, start, fee_type, fee_pos, excl_type, target, tenant in rows:
        assert signed == date(2026, 12, 16) and start == date(2026, 1, 1)
        assert fee_type.startswith("DECIMAL") and fee_pos and excl_type == "BOOLEAN"
        assert target >= 1_000_000 and tenant == "nike"


def test_contract_fee_parsed_from_text(bronze_lake):
    bronze_lake.add("contracts", [{"sponsor": "Nike", "athlete": "Tiago Ferraz", "signed": "2026-03-02",
                                   "start_date": "2026-04-01", "end_date": "2028-12-31",
                                   "annual_fee": "EUR 1,250,000", "exclusivity": "No",
                                   "impressions_target": "8,000,000 per month"}], "pdf", tenant="nike")
    con = silver_con(bronze_lake)
    assert con.execute("SELECT annual_fee_eur, exclusivity, impressions_target, end_date FROM silver_contracts").fetchone() \
        == (1_250_000, False, 8_000_000, date(2028, 12, 31))


def test_redelivered_contract_counted_once(bronze_lake):
    key = bronze_lake.gen("contracts", "pdf", tenant="nike", n=1)
    bronze_lake.redeliver(key, "2026-12-17")
    con = silver_con(bronze_lake)
    assert con.execute("SELECT count(*) FROM silver_contracts").fetchone()[0] == 1


# ---------- data quality ----------

def test_unknown_names_are_listed_as_unresolved(bronze_lake):
    bronze_lake.add("pageviews", [{"article": "John_Doe", "date": "20261214", "views": 5},
                                  {"article": "Tiago_Ferraz", "date": "20261214", "views": 5}], "csv")
    con = silver_con(bronze_lake)
    assert con.execute("SELECT source, raw_name FROM silver_unresolved").fetchall() == [("pageviews", "John_Doe")]


def test_provenance_columns_survive(bronze_lake):
    key = bronze_lake.gen("kpis", "xlsx", tenant="adidas", n=1)
    con = silver_con(bronze_lake)
    src, vis, tenant, day = con.execute("SELECT _source_file, visibility, tenant_id, arrival_date FROM silver_kpis").fetchone()
    assert src.endswith(key) and vis == "private" and tenant == "adidas" and day == date(2026, 12, 16)


# ---------- values rescued in bronze ----------

def test_silver_recovers_numbers_bronze_rescued(bronze_lake):
    """A file sends Impressions as "4,530,829": bronze keeps BIGINT and rescues the text; silver reads it
    back as 4530829 with values.to_type, and leaves what is not a number (N/A) empty."""
    base = {"Athlete": "R. Silva", "Month": "2026-11", "Engagements": 10, "Campaign": "Nike Run 2026"}
    bronze_lake.add("kpis", [{**base, "Impressions": 1000}], "csv", tenant="nike")
    drifted = bronze_lake.add("kpis", [{**base, "Month": "2026-12", "Impressions": "4,530,829"},
                                       {**base, "Month": "2026-10", "Impressions": "N/A"}], "csv", tenant="nike")
    con = bronze_lake.bronze(rescue={drifted: {"Impressions": "BIGINT"}})
    silver.register_silver_views(con)
    got = dict(con.execute("SELECT strftime(month, '%Y-%m'), impressions FROM silver_kpis").fetchall())
    assert got == {"2026-11": 1000, "2026-12": 4530829, "2026-10": None}


def test_silver_recovers_rescued_values_of_a_renamed_column_in_its_zone_only(bronze_lake):
    """Adidas renamed Impressions to Imps (accepted), and a later file sends Imps as text: bronze rescues
    it under "Imps", and silver must read it back there too, for Adidas's rows only."""
    base = {"Athlete": "Inês Valadares", "Engagements": 10, "Campaign": "Adidas Rise 2026"}
    bronze_lake.add("kpis", [{**base, "Month": "2026-11", "Imps": 1000}], "csv", tenant="adidas")
    drifted = bronze_lake.add("kpis", [{**base, "Month": "2026-12", "Imps": "4,530,829"}], "csv", tenant="adidas")
    other = bronze_lake.add("kpis", [{**base, "Athlete": "R. Silva", "Campaign": "Nike Run 2026", "Month": "2026-12",
                                      "Imps": "7,000"}], "csv", tenant="nike")
    con = bronze_lake.bronze(rescue={drifted: {"Imps": "BIGINT"}, other: {"Imps": "BIGINT"}})
    silver.register_silver_views(con, mappings=[("adidas", "kpis", "Imps", "Impressions")])
    got = dict(con.execute("SELECT tenant_id || ' ' || strftime(month, '%Y-%m'), impressions FROM silver_kpis").fetchall())
    assert got == {"adidas 2026-11": 1000, "adidas 2026-12": 4530829, "nike 2026-12": None}   # nike never renamed
