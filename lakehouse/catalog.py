"""The logical catalog a user browses: tables by layer, their columns, the files behind them, lineage.

Tables and columns come from the user's own DuckDB session (only views built from the zones it may
see exist there). Files come from what the user's own RustFS key can list, with their status from
ops.file_registry. So storage, not this code, decides what a tenant sees.
"""
import duckdb

from lakehouse import gold, ops, silver, upload
from lakehouse.config import settings
from lakehouse.access import User

DESCRIPTIONS = {
    # bronze: one view per source, raw columns as delivered
    "bronze_news": "News articles as delivered (JSON/CSV), one row per article per file.",
    "bronze_pageviews": "Daily Wikipedia-style pageviews as delivered (CSV).",
    "bronze_kpis": "Campaign KPI reports as delivered (Excel), columns as each report names them.",
    "bronze_contracts": "Sponsorship contract PDFs: one row per file with its extracted text.",
    # silver: typed, cleaned, athletes resolved
    "silver_news": "One row per article: typed dates, tone, persons; story_id groups the same story across outlets.",
    "silver_news_mentions": "One row per athlete mentioned in an article, resolved to figure_id.",
    "silver_pageviews": "Pageviews per athlete and day; the latest delivery wins.",
    "silver_kpis": "Campaign KPIs per tenant, athlete, month and campaign; the latest report wins.",
    "silver_contracts": "One row per contract parsed from the PDFs: dates, annual fee, exclusivity, targets.",
    "silver_unresolved": "Athlete names no alias matched (data quality).",
    "silver_campaign_budget": "Campaign budgets from the CRM (Postgres, live), only your tenant's rows.",
    "dim_figure": "The athletes: one row per figure_id with the canonical name.",
    "dim_figure_alias": "Every known spelling of each athlete, normalised.",
    # gold: star schema
    "gold_dim_date": "Calendar 2020-2030: year, quarter, month, weekday, weekend, Portuguese holiday.",
    "gold_dim_outlet": "News outlets: articles, first and last seen.",
    "gold_dim_contract": "Sponsorship history (SCD2): one row per contract version, valid_from / valid_to.",
    "gold_fact_mentions": "Fact: one row per athlete mentioned in an article.",
    "gold_fact_media_month": "Fact (public): mentions, average tone and pageviews per athlete and month.",
    "gold_fact_campaign_month": "Fact (private): impressions, engagements, budget and spend per tenant, athlete, month.",
    "gold_overview": "Everything per tenant, athlete and month, with cost per 1,000 impressions and _sources.",
}

LAYERS = ("bronze", "silver", "gold")


def _layer(name: str) -> str:
    return "bronze" if name.startswith("bronze_") else "gold" if name.startswith("gold_") else "silver"


def tables(con: duckdb.DuckDBPyConnection) -> list[dict]:
    """Every table and view of the session: layer, name, description, [(column, type)]."""
    rows = con.execute("""
        SELECT table_name, column_name, data_type FROM duckdb_columns()
        WHERE database_name = current_database() AND schema_name = 'main' AND NOT internal
          AND (table_name LIKE 'bronze\\_%' ESCAPE '\\' OR table_name LIKE 'silver\\_%' ESCAPE '\\'
               OR table_name LIKE 'gold\\_%' ESCAPE '\\' OR table_name LIKE 'dim\\_%' ESCAPE '\\')
        ORDER BY table_name, column_index""").fetchall()
    out: dict[str, dict] = {}
    for table, column, dtype in rows:
        t = out.setdefault(table, {"layer": _layer(table), "name": table,
                                   "description": DESCRIPTIONS.get(table, ""), "columns": []})
        t["columns"].append((column, dtype))
    return sorted(out.values(), key=lambda t: (LAYERS.index(t["layer"]), t["name"]))


def _listed(user: User, credentials: tuple[str, str]) -> list[str]:
    """Every raw key the user's own key can list: the public zone and its tenant's zone."""
    s3 = upload._client(credentials)
    keys = []
    for prefix in ("raw/public/", f"raw/private/tenant_id={user.tenant}/"):
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=settings.bucket, Prefix=prefix):
            keys += [o["Key"] for o in page.get("Contents", [])]
    return keys


def files(user: User, credentials: tuple[str, str] | None = None) -> list[dict]:
    """The files the user can see, with their registry status. A tenant's list is what its own key can
    list in RustFS (a key it may not list raises); the admin sees the whole registry."""
    if user.tenant is not None and credentials is None:
        raise ValueError("a tenant's files are listed with its own key")
    paths = None if user.tenant is None else _listed(user, credentials)
    with ops.connect() as pg:
        cur = pg.execute("""
            SELECT path, zone, source, format, size_bytes, arrival_date, status, registered_at
            FROM ops.file_registry WHERE (%s::text[] IS NULL OR path = ANY(%s))
            ORDER BY registered_at DESC""", (paths, paths))
        cols = [d.name for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    known = {r["path"] for r in rows}
    rows += [{"path": p, "source": p.split("/")[-3], "status": "not registered yet"} for p in paths or [] if p not in known]
    return rows


def lineage(present: set[str] | None = None) -> list[tuple[str, str]]:
    """(table, what it reads) edges from gold down to files and the CRM. With `present`, only edges
    whose table is in it (the tables a session has)."""
    edges = set()
    for view, reads in gold.READS.items():
        edges |= {(view, r) for r in reads}
    edges.add(("gold_fact_campaign_month", "silver_campaign_budget"))
    edges.add(("silver_campaign_budget", "postgres: crm.campaign_budget"))
    for view, sources in silver.DEPENDS.items():
        edges |= {(view, f"bronze_{s}") for s in sources}
        edges |= {(f"bronze_{s}", f"files: {s}") for s in sources}
    if present is not None:
        edges = {(a, b) for a, b in edges if a in present}
    return sorted(edges)


def dot(edges: list[tuple[str, str]]) -> str:
    """Graphviz text for the lineage edges (st.graphviz_chart draws it)."""
    colour = {"bronze": "#cd7f32", "silver": "#a8a9ad", "gold": "#d4af37"}
    nodes = {n for e in edges for n in e}
    lines = ["digraph { rankdir=LR; node [shape=box, style=filled, fontname=Helvetica];"]
    for n in sorted(nodes):
        fill = "#dddddd" if ":" in n else colour[_layer(n)]
        lines.append(f'  "{n}" [fillcolor="{fill}"];')
    lines += [f'  "{a}" -> "{b}";' for a, b in edges]
    return "\n".join(lines + ["}"])
