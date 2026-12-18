"""Gold: a star schema over silver, as views, plus one semantic view for the dashboard.

- dimensions: gold_dim_date (generated, not loaded), dim_figure (silver's, shared), gold_dim_outlet,
  gold_dim_contract (sponsorship history per tenant and athlete, SCD type 2)
- facts: gold_fact_mentions (one row per athlete mentioned in an article), gold_fact_media_month
  (public: mentions, tone and pageviews per athlete and month), gold_fact_campaign_month (private:
  KPIs from Excel and budgets from the CRM per tenant, athlete and month)
- semantic: gold_overview joins them all, one row per tenant, athlete and month

Every fact row keeps `_sources`: the files (and CRM rows) it was computed from, so any number on the
dashboard can be traced back to what produced it. Like silver, gold never filters tenants: it only
sees the silver views of the connection it is built on.
"""
import duckdb

# gold view -> silver views it reads (access.py logs queries against their bronze sources)
READS = {
    "gold_dim_date": [],
    "gold_dim_outlet": ["silver_news"],
    "gold_dim_contract": ["silver_contracts"],
    "gold_fact_mentions": ["silver_news_mentions"],
    "gold_fact_media_month": ["silver_news_mentions", "silver_pageviews"],
    "gold_fact_campaign_month": ["silver_kpis"],
    "gold_overview": ["gold_fact_campaign_month", "gold_fact_media_month", "gold_dim_contract"],
}

DATES = ("2020-01-01", "2030-12-31")
# Portuguese national holidays on a fixed date (Easter-based ones are not included)
HOLIDAYS = ["01-01", "04-25", "05-01", "06-10", "08-15", "10-05", "11-01", "12-01", "12-08", "12-25"]

CRM_TOKEN = "'postgres:crm.campaign_budget#' || id"


def _views(con) -> set[str]:
    return {r[0] for r in con.execute("SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall()}


def _date(con) -> None:
    holidays = ", ".join(f"'{d}'" for d in HOLIDAYS)
    con.execute(f"""
        CREATE OR REPLACE VIEW gold_dim_date AS
        SELECT d AS date, year(d) AS year, quarter(d) AS quarter, month(d) AS month,
               CAST(date_trunc('month', d) AS DATE) AS month_start, dayname(d) AS weekday,
               isodow(d) >= 6 AS is_weekend, strftime(d, '%m-%d') IN ({holidays}) AS is_holiday
        FROM (SELECT CAST(unnest(generate_series(DATE '{DATES[0]}', DATE '{DATES[1]}', INTERVAL 1 DAY)) AS DATE) AS d)""")


def _news(con) -> list[str]:
    con.execute("""
        CREATE OR REPLACE VIEW gold_dim_outlet AS
        SELECT outlet, count(*) AS articles, min(published_date) AS first_seen, max(published_date) AS last_seen
        FROM silver_news WHERE outlet IS NOT NULL GROUP BY outlet""")
    con.execute("""
        CREATE OR REPLACE VIEW gold_fact_mentions AS
        SELECT figure_id, published_date AS date, outlet, story_id, article_id, tone, _source_file
        FROM silver_news_mentions WHERE figure_id IS NOT NULL""")
    return ["gold_dim_outlet", "gold_fact_mentions"]


def _media_month(con, have: set[str]) -> list[str]:
    parts = []
    if "silver_news_mentions" in have:
        parts.append("""SELECT figure_id, CAST(date_trunc('month', published_date) AS DATE) AS month,
                               article_id, tone, NULL::BIGINT AS views, _source_file
                        FROM silver_news_mentions WHERE figure_id IS NOT NULL""")
    if "silver_pageviews" in have:
        # named columns: with no news yet this is the only part, and its names are the view's
        parts.append("""SELECT figure_id, CAST(date_trunc('month', view_date) AS DATE) AS month,
                               NULL::VARCHAR AS article_id, NULL::DOUBLE AS tone, views, _source_file
                        FROM silver_pageviews WHERE figure_id IS NOT NULL""")
    if not parts:
        return []
    con.execute(f"""
        CREATE OR REPLACE VIEW gold_fact_media_month AS
        SELECT figure_id, month, count(DISTINCT article_id) AS mentions, avg(tone) AS avg_tone,
               sum(views) AS pageviews, list(DISTINCT _source_file ORDER BY _source_file) AS _sources
        FROM ({' UNION ALL '.join(parts)}) GROUP BY figure_id, month""")
    return ["gold_fact_media_month"]


def _contract(con) -> list[str]:
    # A new contract for the same tenant and athlete closes the previous one the day before it starts.
    con.execute("""
        CREATE OR REPLACE VIEW gold_dim_contract AS
        WITH c AS (
            SELECT contract_id, tenant_id, figure_id, coalesce(figure_id, athlete) AS athlete_key, sponsor,
                   signed, start_date, end_date, annual_fee_eur, exclusivity, impressions_target, _source_file,
                   lead(start_date) OVER w AS next_start,
                   row_number() OVER w AS version
            FROM silver_contracts
            WINDOW w AS (PARTITION BY tenant_id, coalesce(figure_id, athlete) ORDER BY start_date, signed)
        )
        SELECT contract_id, tenant_id, figure_id, sponsor, version, start_date AS valid_from,
               CASE WHEN next_start IS NULL THEN end_date
                    ELSE least(end_date, CAST(next_start - INTERVAL 1 DAY AS DATE)) END AS valid_to,
               next_start IS NULL AS is_current, signed, annual_fee_eur, exclusivity, impressions_target,
               _source_file
        FROM c""")
    return ["gold_dim_contract"]


def _campaign_month(con, have: set[str]) -> list[str]:
    parts = []
    if "silver_kpis" in have:
        parts.append("""SELECT tenant_id, figure_id, month, impressions, engagements,
                               NULL::DECIMAL(14,2) AS budget_eur, NULL::DECIMAL(14,2) AS spent_eur,
                               _source_file AS source
                        FROM silver_kpis WHERE figure_id IS NOT NULL""")
    if "silver_campaign_budget" in have:
        # named columns: with no KPI files yet this is the only part, and its names are the view's
        parts.append(f"""SELECT tenant_id, figure_id, CAST(month AS DATE) AS month, NULL::BIGINT AS impressions,
                                NULL::BIGINT AS engagements, budget_eur, spent_eur, {CRM_TOKEN} AS source
                         FROM silver_campaign_budget""")
    if not parts:
        return []
    con.execute(f"""
        CREATE OR REPLACE VIEW gold_fact_campaign_month AS
        SELECT tenant_id, figure_id, month, sum(impressions) AS impressions, sum(engagements) AS engagements,
               sum(budget_eur) AS budget_eur, sum(spent_eur) AS spent_eur,
               list(DISTINCT source ORDER BY source) AS _sources
        FROM ({' UNION ALL '.join(parts)}) GROUP BY tenant_id, figure_id, month""")
    return ["gold_fact_campaign_month"]


def _overview(con, have: set[str]) -> list[str]:
    media = "gold_fact_media_month" if "gold_fact_media_month" in have else \
        "(SELECT NULL::VARCHAR AS figure_id, NULL::DATE AS month, NULL::BIGINT AS mentions, " \
        "NULL::DOUBLE AS avg_tone, NULL::HUGEINT AS pageviews, NULL::VARCHAR[] AS _sources WHERE false)"
    contracts = "gold_dim_contract" if "gold_dim_contract" in have else \
        "(SELECT NULL::VARCHAR AS tenant_id, NULL::VARCHAR AS figure_id, NULL::DATE AS valid_from, " \
        "NULL::DATE AS valid_to, NULL::DECIMAL(14,2) AS annual_fee_eur, NULL::VARCHAR AS _source_file WHERE false)"
    # cost per thousand impressions: what was spent on campaigns plus the contract fee of that month
    con.execute(f"""
        CREATE OR REPLACE VIEW gold_overview AS
        SELECT c.tenant_id, c.figure_id, f.name, c.month, year(c.month) AS year, quarter(c.month) AS quarter,
               c.impressions, c.engagements,
               round(c.engagements / nullif(c.impressions, 0), 4) AS engagement_rate,
               c.budget_eur, c.spent_eur,
               CAST(round(k.annual_fee_eur / 12, 2) AS DECIMAL(14, 2)) AS monthly_fee_eur,
               m.mentions, m.avg_tone, m.pageviews,
               round((coalesce(c.spent_eur, 0) + coalesce(k.annual_fee_eur / 12, 0))
                     / nullif(c.impressions, 0) * 1000, 2)::DOUBLE AS cost_per_1k_impressions,
               list_sort(list_distinct(flatten([c._sources, coalesce(m._sources, []),
                                                CASE WHEN k._source_file IS NULL THEN []
                                                     ELSE [k._source_file] END]))) AS _sources
        FROM gold_fact_campaign_month c
        LEFT JOIN dim_figure f ON f.figure_id = c.figure_id
        LEFT JOIN {media} m ON m.figure_id = c.figure_id AND m.month = c.month
        LEFT JOIN {contracts} k ON k.tenant_id = c.tenant_id AND k.figure_id = c.figure_id
              AND k.valid_from <= last_day(c.month) AND k.valid_to >= c.month
        -- a contract replaced mid-month: the newer one counts for that month
        QUALIFY row_number() OVER (PARTITION BY c.tenant_id, c.figure_id, c.month ORDER BY k.valid_from DESC) = 1""")
    return ["gold_overview"]


def register_gold_views(con: duckdb.DuckDBPyConnection) -> list[str]:
    """Create the gold views over the silver views present in `con`. Returns the names created.
    Safe to call again after silver changes."""
    have = _views(con)
    _date(con)
    created = ["gold_dim_date"]
    if "silver_news" in have:
        created += _news(con)
    created += _media_month(con, have)
    if "silver_contracts" in have:
        created += _contract(con)
    created += _campaign_month(con, have)
    if "gold_fact_campaign_month" in created:
        created += _overview(con, have | set(created))
    return created


def silver_reads(name: str) -> set[str]:
    """Every silver view behind a gold view (gold_overview -> silver_kpis, silver_news_mentions, ...)."""
    out = set()
    for dep in READS.get(name, []):
        out |= silver_reads(dep) if dep in READS else {dep}
    return out
