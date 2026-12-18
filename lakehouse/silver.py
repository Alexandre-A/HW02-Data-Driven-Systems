"""Silver: views over the bronze views that make the data trustworthy.

- types: dates, timestamps and numbers out of text ("EUR 1,250,000", "20261214", "2026-11")
- cleaning: one row per article / contract even when a file is delivered twice; the latest
  delivery of a pageview or KPI report wins
- entity resolution: every spelling of an athlete ("R. Silva", "RCS", "Ines"/"Inês") -> one figure_id
- canonical column names, also when a source renames a column (SYNONYMS)

Silver never filters tenants: it only sees the bronze views the connection was given (access.py),
so it cannot see more than they do. Every view keeps the provenance columns
(_source_file, arrival_date, tenant_id, visibility).
"""
import contextvars

import duckdb

from lakehouse import reference, values

PROVENANCE = "arrival_date, tenant_id, visibility, _source_file"

# silver view -> bronze sources it reads (access.py logs queries against these, for the middleware)
DEPENDS = {
    "silver_news": ["news"],
    "silver_news_mentions": ["news"],
    "silver_pageviews": ["pageviews"],
    "silver_kpis": ["kpis"],
    "silver_contracts": ["contracts"],
    "silver_unresolved": ["news", "pageviews", "kpis", "contracts"],
    "dim_figure": [],
    "dim_figure_alias": [],
}

# canonical column -> names a source has used for it. Renames confirmed at arrival (P1's drift
# check) make these unnecessary; until then silver takes whichever is present.
SYNONYMS = {
    "kpis": {
        "athlete": ["athlete", "athlete_name", "player", "figure"],
        "month": ["month", "period"],
        "impressions": ["impressions", "impr"],
        "engagements": ["engagements", "engagement", "interactions"],
        "campaign": ["campaign", "campaign_name"],
    },
}

# The columns each builder reads: silver column -> names it accepts (as in the builders' _pick calls).
# A file that drops one of these, with nothing to replace it, leaves that silver column empty: the
# owner is asked which new column it is (lakehouse/matching.py, unmatched). Contracts are PDF text.
NEEDS = {
    "kpis": SYNONYMS["kpis"],
    "news": {"article_id": ["id"], "title": ["title"], "outlet": ["outlet", "source_name"],
             "published_at": ["published", "published_at"], "tone": ["tone"], "persons": ["persons"]},
    "pageviews": {"article": ["article", "page", "title"], "view_date": ["date", "timestamp"],
                  "views": ["views", "pageviews"]},
}


def needed(source: str, column: str) -> str | None:
    """The silver column `column` feeds for `source`, or None if silver does not read it."""
    for canonical, names in NEEDS.get(source, {}).items():
        if column.lower() in names:
            return canonical
    return None


# "Field: value" lines of a contract PDF -> silver column
CONTRACT_FIELDS = {
    "sponsor": "Sponsor", "athlete": "Athlete", "signed": "Signed", "start_date": "Start date",
    "end_date": "End date", "annual_fee": "Annual fee", "exclusivity": "Exclusivity",
    "impressions_target": "Impressions target",
}


def bronze_sources(names) -> set[str]:
    """The bronze sources behind a list of view/table names (bronze_*, silver_*, dims)."""
    out = set()
    for name in names:
        name = name.lower()
        if name.startswith("bronze_"):
            out.add(name.removeprefix("bronze_"))
        out.update(DEPENDS.get(name, []))
    return out


# ---------- helpers ----------

def _columns(con, view: str) -> dict[str, str]:
    """lower-case column name -> (actual name, type) of a view."""
    return {r[0].lower(): (r[0], r[1]) for r in con.execute(f"DESCRIBE {view}").fetchall()}


# Renames an admin accepted (ops.column_mappings), for the source being built: lower-case old name ->
# [(new column, zone)]. Set by register_silver_views around each builder.
_RENAMES: contextvars.ContextVar[dict] = contextvars.ContextVar("renames", default={})


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _pick(cols: dict, names: list[str], cast: str | None = None) -> str:
    """COALESCE of the columns among `names` that exist (NULL if none), optionally converted to `cast`. A
    column an admin accepted as a rename of one of `names` counts too, but only for rows of its zone.

    Converting uses values.to_type, the one rule shared with the drift check: numbers sent as text with
    thousands separators ("4,530,829") become numbers. And when bronze rescued a value that didn't fit the
    column's type (`_rescued_data`, see bronze.rescued_sql), it is read back from there with the same rule."""
    def rescued(column: str) -> str:
        return f"(_rescued_data->>'{column.replace(chr(39), chr(39) * 2)}')"

    present = [_quote(cols[n][0]) for n in names if n in cols]
    renamed = []                                    # (zone condition, actual column) of accepted renames
    renames = _RENAMES.get()
    for new, zone in [r for n in names for r in renames.get(n, [])]:
        if new.lower() in cols:
            z = zone.replace("'", "''")
            renamed.append((f"coalesce(tenant_id, 'public') = '{z}'", cols[new.lower()][0]))
    present += [f"(CASE WHEN {when} THEN {_quote(column)} END)" for when, column in renamed]
    if cast and present and "_rescued_data" in cols:
        # values bronze rescued, under the name the file used: a canonical name, or a renamed one (its zone only)
        present += [rescued(cols[n][0]) for n in names if n in cols]
        present += [f"(CASE WHEN {when} THEN {rescued(column)} END)" for when, column in renamed]
    if not present:
        return "NULL"
    if cast:
        present = [values.to_type(p, cast) for p in present]
    return present[0] if len(present) == 1 else f"COALESCE({', '.join(present)})"


def _bronze_views(con) -> set[str]:
    rows = con.execute("SELECT view_name FROM duckdb_views() WHERE NOT internal AND view_name LIKE 'bronze_%'")
    return {r[0].removeprefix("bronze_") for r in rows.fetchall()}


# ---------- reference tables ----------

def _register_reference(con) -> None:
    con.execute("CREATE OR REPLACE MACRO norm_name(x) AS "
                "lower(strip_accents(regexp_replace(trim(replace(CAST(x AS VARCHAR), '_', ' ')), '\\s+', ' ', 'g')))")
    con.execute("CREATE OR REPLACE TABLE dim_figure (figure_id VARCHAR PRIMARY KEY, name VARCHAR)")
    con.executemany("INSERT INTO dim_figure VALUES (?, ?)", [(f["id"], f["name"]) for f in reference.FIGURES])
    con.execute("CREATE OR REPLACE TEMP TABLE _alias (alias VARCHAR, figure_id VARCHAR, name VARCHAR)")
    con.executemany("INSERT INTO _alias VALUES (?, ?, ?)", reference.alias_rows())
    con.execute("CREATE OR REPLACE TABLE dim_figure_alias AS "
                "SELECT DISTINCT norm_name(alias) AS alias_norm, figure_id, name FROM _alias")
    con.execute("DROP TABLE _alias")


# ---------- one view per source ----------

def _news(con) -> list[str]:
    cols = _columns(con, "bronze_news")
    persons = _pick(cols, ["persons"])
    if persons != "NULL" and not cols["persons"][1].endswith("[]"):     # CSV only: JSON text
        persons = f"from_json({persons}, '[\"VARCHAR\"]')"
    con.execute(f"""
        CREATE OR REPLACE VIEW silver_news AS
        WITH a AS (
            SELECT {_pick(cols, ['id'], 'VARCHAR')} AS article_id,
                   trim({_pick(cols, ['title'], 'VARCHAR')}) AS title,
                   {_pick(cols, ['url'], 'VARCHAR')} AS url,
                   trim({_pick(cols, ['outlet', 'source_name'], 'VARCHAR')}) AS outlet,
                   {_pick(cols, ['published', 'published_at'], 'TIMESTAMPTZ')} AS published_at,
                   {_pick(cols, ['tone'], 'DOUBLE')} AS tone,
                   {persons} AS persons,
                   {PROVENANCE}
            FROM bronze_news
            QUALIFY row_number() OVER (PARTITION BY article_id ORDER BY arrival_date, _source_file) = 1
        ), d AS (
            SELECT *, CAST(timezone('UTC', published_at) AS DATE) AS published_date FROM a
        )
        SELECT article_id, title, url, outlet, published_at, published_date, tone, persons,
               md5(lower(title) || '|' || published_date) AS story_id,
               count(DISTINCT outlet) OVER (PARTITION BY lower(title), published_date) AS story_outlets,
               {PROVENANCE}
        FROM d""")
    con.execute(f"""
        CREATE OR REPLACE VIEW silver_news_mentions AS
        SELECT n.article_id, n.story_id, n.published_at, n.published_date, n.outlet, n.tone,
               n.person AS raw_name, f.figure_id, {', '.join('n.' + c for c in PROVENANCE.split(', '))}
        FROM (SELECT *, unnest(persons) AS person FROM silver_news) n
        LEFT JOIN dim_figure_alias f ON f.alias_norm = norm_name(n.person)""")
    return ["silver_news", "silver_news_mentions"]


def _pageviews(con) -> list[str]:
    cols = _columns(con, "bronze_pageviews")
    con.execute(f"""
        CREATE OR REPLACE VIEW silver_pageviews AS
        WITH p AS (
            SELECT {_pick(cols, ['article', 'page', 'title'], 'VARCHAR')} AS article,
                   CAST(COALESCE(try_strptime({_pick(cols, ['date', 'timestamp'], 'VARCHAR')}, '%Y%m%d'),
                                 {_pick(cols, ['date', 'timestamp'], 'TIMESTAMP')}) AS DATE) AS view_date,
                   {_pick(cols, ['views', 'pageviews'], 'BIGINT')} AS views,
                   {PROVENANCE}
            FROM bronze_pageviews
        )
        SELECT f.figure_id, p.article, p.view_date, p.views, {', '.join('p.' + c for c in PROVENANCE.split(', '))}
        FROM p LEFT JOIN dim_figure_alias f ON f.alias_norm = norm_name(p.article)
        QUALIFY row_number() OVER (PARTITION BY coalesce(f.figure_id, norm_name(p.article)), p.view_date
                                   ORDER BY p.arrival_date DESC, p._source_file DESC) = 1""")
    return ["silver_pageviews"]


def _kpis(con) -> list[str]:
    cols, syn = _columns(con, "bronze_kpis"), SYNONYMS["kpis"]
    month = _pick(cols, syn["month"], "VARCHAR")
    con.execute(f"""
        CREATE OR REPLACE VIEW silver_kpis AS
        WITH k AS (
            SELECT trim({_pick(cols, syn['athlete'], 'VARCHAR')}) AS athlete,
                   CAST(date_trunc('month', COALESCE(try_strptime({month}, '%Y-%m'),
                                                     TRY_CAST({month} AS TIMESTAMP))) AS DATE) AS month,
                   {_pick(cols, syn['impressions'], 'BIGINT')} AS impressions,
                   {_pick(cols, syn['engagements'], 'BIGINT')} AS engagements,
                   trim({_pick(cols, syn['campaign'], 'VARCHAR')}) AS campaign,
                   {PROVENANCE}
            FROM bronze_kpis
        )
        SELECT f.figure_id, k.athlete, k.month, k.impressions, k.engagements, k.campaign,
               {', '.join('k.' + c for c in PROVENANCE.split(', '))}
        FROM k LEFT JOIN dim_figure_alias f ON f.alias_norm = norm_name(k.athlete)
        QUALIFY row_number() OVER (PARTITION BY k.tenant_id, coalesce(f.figure_id, norm_name(k.athlete)),
                                                k.month, k.campaign
                                   ORDER BY k.arrival_date DESC, k._source_file DESC) = 1""")
    return ["silver_kpis"]


def _contracts(con) -> list[str]:
    fields = ",\n".join(
        f"nullif(trim(regexp_extract(doc, '(?m)^{label}:[ \\t]*(.*)$', 1)), '') AS {col}"
        for col, label in CONTRACT_FIELDS.items())
    con.execute(f"""
        CREATE OR REPLACE VIEW silver_contracts AS
        WITH docs AS (     -- one PDF holds one contract per page: split before each "Sponsor:" line
            SELECT unnest(string_split(replace(text, chr(10) || 'Sponsor:', chr(30) || 'Sponsor:'), chr(30))) AS doc,
                   {PROVENANCE}
            FROM bronze_contracts
        ), f AS (
            SELECT {fields}, doc AS contract_text, {PROVENANCE} FROM docs WHERE doc LIKE '%Athlete:%'
        ), t AS (
            SELECT sponsor, athlete,
                   TRY_CAST(signed AS DATE) AS signed,
                   TRY_CAST(start_date AS DATE) AS start_date,
                   TRY_CAST(end_date AS DATE) AS end_date,
                   regexp_extract(annual_fee, '([A-Z]{{3}})', 1) AS fee_currency,
                   TRY_CAST(regexp_replace(annual_fee, '[^0-9.]', '', 'g') AS DECIMAL(14, 2)) AS annual_fee_eur,
                   CASE WHEN exclusivity IS NULL THEN NULL
                        ELSE lower(exclusivity) IN ('yes', 'y', 'true', 'sim') END AS exclusivity,
                   TRY_CAST(regexp_replace(regexp_extract(impressions_target, '^([0-9][0-9,.]*)', 1), '[,.]', '', 'g')
                            AS BIGINT) AS impressions_target,
                   contract_text, {PROVENANCE}
            FROM f
        )
        SELECT md5(concat_ws('|', t.tenant_id, coalesce(fa.figure_id, t.athlete), t.signed, t.annual_fee_eur,
                             t.start_date, t.end_date, t.exclusivity, t.impressions_target)) AS contract_id,
               fa.figure_id, t.*
        FROM t LEFT JOIN dim_figure_alias fa ON fa.alias_norm = norm_name(t.athlete)
        QUALIFY row_number() OVER (PARTITION BY contract_id ORDER BY t.arrival_date, t._source_file) = 1""")
    return ["silver_contracts"]


BUILDERS = {"news": _news, "pageviews": _pageviews, "kpis": _kpis, "contracts": _contracts}

# silver view -> column holding the raw athlete name, for silver_unresolved
RAW_NAME = {"silver_news_mentions": "raw_name", "silver_pageviews": "article", "silver_kpis": "athlete",
            "silver_contracts": "athlete"}


def register_silver_views(con: duckdb.DuckDBPyConnection, mappings: list[tuple] | None = None) -> list[str]:
    """Create the reference tables and one silver view per bronze source present in `con`.
    `mappings`: accepted renames (zone, source, new name, old name), from ops.column_mappings; give
    only the zones the connection may see. Returns the names created. Safe to call again."""
    _register_reference(con)
    created = ["dim_figure", "dim_figure_alias"]
    for source in sorted(_bronze_views(con)):
        if source in BUILDERS:
            renames: dict[str, list] = {}
            for zone, src, new, old in mappings or []:
                if src == source and old:
                    renames.setdefault(old.lower(), []).append((new, zone))
            token = _RENAMES.set(renames)
            try:
                created += BUILDERS[source](con)
            finally:
                _RENAMES.reset(token)
    parts = [f"SELECT DISTINCT '{DEPENDS[v][0]}' AS source, {col} AS raw_name, tenant_id, _source_file "
             f"FROM {v} WHERE figure_id IS NULL AND {col} IS NOT NULL"
             for v, col in RAW_NAME.items() if v in created]
    if parts:
        con.execute("CREATE OR REPLACE VIEW silver_unresolved AS " + " UNION ALL ".join(parts))
        created.append("silver_unresolved")
    return created
