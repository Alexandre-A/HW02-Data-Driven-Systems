"""The logical catalog a user browses: tables by layer, their columns, the files behind them, lineage.

Tables and columns come from the user's own DuckDB session (only views built from the zones it may
see exist there). Files come from what the user's own RustFS key can list, with their status from
ops.file_registry. So storage, not this code, decides what a tenant sees.
"""
import json
import re
from collections import Counter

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


LAYER_PREFIXES = ("bronze_", "silver_", "gold_", "dim_")


def _query_of(sql: str) -> str:
    """The SELECT of a `CREATE VIEW name AS SELECT ...` statement."""
    return re.split(r"(?is)^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP\w*\s+)?VIEW\s+.+?\s+AS\s+", sql, maxsplit=1)[-1]


def _walk(node, visit) -> None:
    if isinstance(node, dict):
        visit(node)
        for v in node.values():
            _walk(v, visit)
    elif isinstance(node, list):
        for v in node:
            _walk(v, visit)


def _tree(con, sql: str) -> dict:
    """DuckDB's parse tree of a view's query (json_serialize_sql: parsed, not bound, so nothing runs)."""
    return json.loads(con.execute("SELECT json_serialize_sql(?)", [_query_of(sql)]).fetchone()[0])


def _views(con) -> dict[str, str]:
    """{view: SQL} of the session's views of the four layers."""
    return {n: q for n, q in con.execute("SELECT view_name, sql FROM duckdb_views() WHERE NOT internal").fetchall()
            if n.startswith(LAYER_PREFIXES)}


def lineage(con: duckdb.DuckDBPyConnection) -> list[tuple[str, str]]:
    """(table, what it reads) edges, read from the SQL of the views in `con`: exactly what each view reads,
    so a new view or source shows up on its own and nothing kept by hand can go stale. A bronze view reads
    files ("files: <source>", see file_labels); a table of an attached database (the CRM, in Postgres) is
    shown as "<type>: <schema>.<table>"."""
    views = _views(con)
    local = {r[0] for r in con.execute(
        "SELECT table_name FROM duckdb_tables() WHERE database_name = current_database() "
        "UNION SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall()}
    attached = dict(con.execute("SELECT database_name, type FROM duckdb_databases()").fetchall())
    current = con.execute("SELECT current_database()").fetchone()[0]
    edges = set()
    for view, sql in views.items():
        if view.startswith("bronze_"):
            edges.add((view, f"files: {view.removeprefix('bronze_')}"))
            continue
        refs = set()
        _walk(_tree(con, sql), lambda n: n.get("type") == "BASE_TABLE" and refs.add(
            (n.get("catalog_name") or "", n.get("schema_name") or "", n["table_name"])))
        for catalog_name, schema, table in refs:
            if catalog_name and catalog_name != current and catalog_name in attached:
                edges.add((view, f"{attached[catalog_name]}: {schema or 'main'}.{table}"))
            elif table in local and table != view:         # a view or table, not a CTE of the query
                edges.add((view, table))
    return sorted(edges)


def _strings(node) -> list[str]:
    """Every string constant under a parse-tree node."""
    out = []
    _walk(node, lambda n: n.get("class") == "CONSTANT" and (n.get("literal") or {}).get("kind") == "STRING"
          and out.append(n["literal"]["text"]))
    return out


def file_labels(con: duckdb.DuckDBPyConnection) -> dict[str, str]:
    """{"files: <source>": label} saying what each bronze view reads, from its SQL: the raw files it reads,
    by format, and the rows it takes from the Delta table (files compacted, Delta data files)."""
    labels = {}
    for view, sql in _views(con).items():
        if not view.startswith("bronze_"):
            continue
        read, compacted = set(), set()

        def visit(n):
            if n.get("class") == "FUNCTION" and str(n.get("function_name", "")).startswith("read_"):
                read.update(_strings(n.get("arguments", [])))
            elif n.get("class") == "OPERATOR" and n.get("type") == "COMPARE_IN":
                compacted.update(_strings(n.get("children", [])[1:]))

        _walk(_tree(con, sql), visit)
        delta = {p for p in read if "/optimized/" in p}
        raw = read - delta
        formats = Counter(p.rsplit(".", 1)[-1].lower() for p in raw)
        lines = [f"files: {view.removeprefix('bronze_')}"]
        if raw:
            lines.append(f"{len(raw)} raw ({', '.join(f'{f} {n}' for f, n in sorted(formats.items()))})")
        if compacted:
            lines.append(f"{len(compacted)} compacted -> {len(delta)} Delta file{'s' if len(delta) != 1 else ''}")
        labels[lines[0]] = "\n".join(lines)
    return labels


def dot(edges: list[tuple[str, str]], labels: dict[str, str] | None = None) -> str:
    """Graphviz text for the lineage edges (st.graphviz_chart draws it); `labels` from file_labels."""
    colour = {"bronze": "#cd7f32", "silver": "#a8a9ad", "gold": "#d4af37"}
    nodes = {n for e in edges for n in e}
    lines = ["digraph { rankdir=LR; node [shape=box, style=filled, fontname=Helvetica];"]
    for n in sorted(nodes):
        fill = "#dddddd" if ":" in n else colour[_layer(n)]
        label = (labels or {}).get(n, n).replace('"', "'").replace("\n", "\\n")
        lines.append(f'  "{n}" [fillcolor="{fill}", label="{label}"];')
    lines += [f'  "{a}" -> "{b}";' for a, b in edges]
    return "\n".join(lines + ["}"])
