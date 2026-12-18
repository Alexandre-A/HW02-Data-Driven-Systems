"""The platform's web app: sign in with a storage key; query the lake with SQL, browse the catalog,
upload files.

Run: uv run streamlit run app/streamlit_app.py
Every query goes through the access layer (lakehouse/access.py): the session only sees public data
and the user's own tenant, only one read-only SELECT runs, and each query is logged.
"""
import altair as alt
import duckdb
import pandas as pd
import streamlit as st

from lakehouse import activity, catalog, dashboard, login, matching, schema_review, upload
from lakehouse.access import QueryRefused

st.set_page_config(page_title="Lakehouse", layout="wide")

EXAMPLES = {
    "Overview (gold)": "SELECT tenant_id, name, month, impressions, spent_eur, monthly_fee_eur, mentions,\n"
                       "       cost_per_1k_impressions\nFROM gold_overview\nORDER BY month DESC, name",
    "Campaign KPIs (silver, Excel)": "SELECT * FROM silver_kpis LIMIT 50",
    "Contracts (silver, PDF)": "SELECT contract_id, figure_id, sponsor, start_date, end_date, annual_fee_eur\n"
                               "FROM silver_contracts",
    "Budgets (CRM, Postgres)": "SELECT * FROM silver_campaign_budget LIMIT 50",
    "News mentions (silver, JSON/CSV)": "SELECT * FROM silver_news_mentions LIMIT 50",
    "What can I query?": "SELECT view_name FROM duckdb_views() WHERE NOT internal ORDER BY view_name",
}


@st.cache_resource
def _setup() -> bool:
    login.setup()           # once per app process: ops tables, CRM, a CRM role per tenant
    return True


def sign_in() -> None:
    st.title("Lakehouse")
    with st.form("login"):
        username = st.text_input("Username", placeholder="e.g. ana")
        access_key = st.text_input("Access key", placeholder="tenant-nike")
        secret_key = st.text_input("Secret key", type="password")
        if st.form_submit_button("Sign in"):
            try:
                session = login.login(username.strip(), access_key.strip(), secret_key)
                st.session_state.session = session
                # the admin writes with the platform key; a tenant with its own (needed for uploads)
                st.session_state.credentials = None if session.user.tenant is None else \
                    (access_key.strip(), secret_key)
                st.rerun()
            except login.LoginFailed as e:
                st.error(str(e))
    st.caption("Tenants sign in with the key `uv run lake tenants add` gave them; the admin with the RustFS root key.")


def sign_out() -> None:
    st.session_state.pop("credentials", None)
    st.session_state.pop("session").close()
    st.rerun()


def query_page(session) -> None:
    st.header("Query")
    example = st.selectbox("Start from an example", list(EXAMPLES))
    sql = st.text_area("SQL (one SELECT)", EXAMPLES[example], height=160, key=f"sql-{example}")
    if st.button("Run", type="primary"):
        try:
            result = session.run(sql)
        except QueryRefused as e:
            st.error(f"Refused: {e}")
            return
        except duckdb.CatalogException as e:
            st.error(f"{type(e).__name__}: {e}")
            st.info("A view exists only once its source has files you can see: there are no files for it yet "
                    "(e.g. `uv run lake datagen contracts --format pdf`). \"What can I query?\" lists the views you have.")
            return
        except duckdb.Error as e:
            st.error(f"{type(e).__name__}: {e}")
            return
        st.caption(f"{len(result.rows)} rows · {result.total_ms:.0f} ms")
        st.dataframe(pd.DataFrame(result.rows, columns=result.columns), use_container_width=True)


def catalog_page(session) -> None:
    st.header("Catalog")
    session.refresh()
    tables = catalog.tables(session.con)
    t_tables, t_files, t_lineage = st.tabs(["Tables", "Files", "Lineage"])
    with t_tables:
        st.caption("What you can query: public data and your own tenant's. Bronze = as delivered, "
                   "silver = cleaned and typed, gold = ready for analysis.")
        for layer in catalog.LAYERS:
            st.subheader(layer.title())
            for t in (t for t in tables if t["layer"] == layer):
                with st.expander(t["name"]):
                    st.markdown(f"**{t['name']}**: {t['description'] or '-'}")
                    st.dataframe(pd.DataFrame(t["columns"], columns=["column", "type"]),
                                 hide_index=True, use_container_width=True)
                    if st.button("Preview 5 rows", key=f"preview-{t['name']}"):
                        r = session.run(f"SELECT * FROM {t['name']} LIMIT 5")
                        st.dataframe(pd.DataFrame(r.rows, columns=r.columns), use_container_width=True)
    with t_files:
        files = catalog.files(session.user, st.session_state.get("credentials"))
        st.caption(f"{len(files)} files your key can list. Only 'registered' and 'compacted' "
                   "ones reach the views.")
        if files:
            st.dataframe(pd.DataFrame(files), hide_index=True, use_container_width=True)
    with t_lineage:
        st.caption("Each table and what it is computed from, down to the files and the CRM.")
        st.graphviz_chart(catalog.dot(catalog.lineage({t["name"] for t in tables})))


def upload_page(session) -> None:
    st.header("Upload")
    user = session.user
    zone = "raw/public/" if user.tenant is None else f"raw/private/tenant_id={user.tenant}/"
    st.caption(f"Files go to {zone}<source>/arrival_date=<today>/, with your own key. A file is never "
               "overwritten: sending the same name again is a new delivery, and the latest one counts.")
    known = sorted({f.get("source") for f in catalog.files(user, st.session_state.get("credentials"))} - {None} | {"kpis", "contracts", "news", "pageviews"})
    choice = st.selectbox("Source", known + ["(new source)"])
    source = st.text_input("New source name", placeholder="e.g. sales") if choice == "(new source)" else choice
    f = st.file_uploader("File", type=sorted(upload.READERS))
    if st.button("Upload", type="primary", disabled=f is None):
        try:
            stored = upload.upload(user, st.session_state.get("credentials"), source, f.name, f.getvalue())
        except upload.UploadRefused as e:
            st.error(str(e))
            return
        st.success(f"Stored and registered: {stored.path}")
        if stored.changes:
            listed = "\n".join(f"- {c} `{col}`" + (f": {o} → {n}" if o and n else "") for c, col, o, n in stored.changes)
            if stored.pending:
                st.warning("Its column types differ from what this source sent before, so it is **pending**: "
                           "out of every view until the admin confirms or rejects it.\n\n" + listed)
            else:
                st.info("Its columns differ from what this source sent before (accepted; missing columns "
                        "read as empty):\n\n" + listed)
        st.caption(f"Query it: SELECT * FROM bronze_{stored.source} WHERE _source_file LIKE '%{stored.path}'")


SERIES = ["#257de0", "#f47230", "#00b894"]       # categorical slots 1-3: colourblind-safe as a set


def bars(wide: pd.DataFrame, names: list[str], title: str) -> alt.Chart:
    """Grouped bars per month, one colour per athlete (fixed by name, not rank). Static: no zoom or pan,
    the y axis starts at 0; hover shows the value."""
    long = wide.reset_index(names="month").melt("month", var_name="athlete", value_name=title).dropna()
    return alt.Chart(long).mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4).encode(
        x=alt.X("month:N", title=None, axis=alt.Axis(labelAngle=0)),
        xOffset=alt.XOffset("athlete:N", sort=names),
        y=alt.Y(f"{title}:Q", title=None, scale=alt.Scale(domainMin=0, zero=True)),
        color=alt.Color("athlete:N", sort=names, scale=alt.Scale(domain=names, range=SERIES[:len(names)]),
                        legend=alt.Legend(orient="bottom", title=None)),
        tooltip=["athlete:N", "month:N", alt.Tooltip(f"{title}:Q", format=",")],
    ).properties(height=300)


def dashboard_page(session) -> None:
    st.header("Dashboard")
    try:
        df = dashboard.load(session)
    except duckdb.CatalogException:
        st.info("No gold_overview yet: it needs campaign KPI files (`uv run lake datagen kpis --format xlsx "
                "--tenant nike`). Contracts, news and pageviews fill in the fee, mentions and pageviews.")
        return
    if df.empty:
        st.info("gold_overview has no rows yet.")
        return
    with st.expander("SQL behind this dashboard"):
        st.caption("One query, run like any on the Query page (your zones only, logged). The filters "
                   "and totals below work on its result; paste it on the Query page to explore further.")
        st.code(dashboard.QUERY, language="sql")
    filters = st.columns(2)
    if session.user.tenant is None:
        tenant = filters[0].selectbox("Tenant", ["all"] + sorted(df["tenant_id"].unique()))
        if tenant != "all":
            df = df[df["tenant_id"] == tenant]
    names = filters[1].multiselect("Athletes (up to 3)", sorted(df["name"].unique()),
                                   default=dashboard.top(df, 3), max_selections=3)
    df = df[df["name"].isin(names)]
    h = dashboard.headline(df)
    tiles = st.columns(4)
    tiles[0].metric("Impressions", f"{h['impressions']:,}")
    tiles[1].metric("Cost per 1,000 impressions",
                    "n/a" if h["cost_per_1k"] is None else f"€{h['cost_per_1k']:,.2f}")
    tiles[2].metric("Engagement rate", "n/a" if h["engagement_rate"] is None else f"{h['engagement_rate']:.1%}")
    tiles[3].metric("Spent + fees", f"€{h['spent_eur'] + h['fees_eur']:,.0f}")
    st.caption("Cost = campaign spend + 1/12 of the annual contract fee of the month, per 1,000 impressions. "
               "A missing fee (no contract file) counts as 0.")
    if df.empty:
        return
    charts = st.columns(2)
    charts[0].subheader("Impressions per month")
    charts[0].altair_chart(bars(dashboard.monthly(df, "impressions"), names, "impressions"),
                           use_container_width=True)
    charts[1].subheader("News mentions per month")
    charts[1].altair_chart(bars(dashboard.monthly(df, "mentions"), names, "mentions"),
                           use_container_width=True)
    st.caption("An empty month means no data for it (e.g. a CRM budget but no KPI report), not zero.")

    st.subheader("Where this comes from")
    df = df.sort_values(["month", "name"], ascending=[False, True])
    labels = [f"{r.name} · {r.month:%Y-%m} · {r.tenant_id}" for r in df.itertuples()]
    pick = st.selectbox("Row", range(len(df)), format_func=lambda i: labels[i])
    row = df.iloc[pick]
    st.dataframe(row.drop("_sources").to_frame("value"), use_container_width=True)
    src = dashboard.explain(row)
    st.markdown("**Files**  \n" + ("  \n".join(f"`{f}`" for f in src["files"]) or "none"))
    st.markdown("**CRM rows** (Postgres)  \n" + ("  \n".join(f"`{c}`" for c in src["crm"]) or "none"))


def activity_page(session) -> None:
    st.header("Activity")
    st.caption("Every query run through the app (ops.query_log): who, what, how long, and what was refused. "
               "The middleware reads the same log to decide when to compact a source.")
    hours = st.selectbox("Summary over the last", [1, 24, 168], index=1, format_func=lambda h: f"{h} h")
    summary = activity.summary(session.user, hours)
    if summary:
        st.dataframe(pd.DataFrame(summary), hide_index=True, use_container_width=True)
    only_refused = st.toggle("Only refused or failed queries")
    rows = activity.recent(session.user, limit=200, only_refused=only_refused)
    st.dataframe(pd.DataFrame(rows, columns=["ts", "username", "tenant", "ok", "rows", "ms", "sources", "sql"]),
                 hide_index=True, use_container_width=True)


def schema_page(session) -> None:
    st.header("Schema changes")
    st.caption("Drift is checked when a file arrives, per zone: each tenant (and public) keeps its own "
               "reference schema. Added or removed columns are accepted on their own; a column that "
               "changes type holds the file out of every view until you decide.")
    user = session.user
    if user.tenant is not None:
        st.caption(f"You see and decide the changes of your own zone ({user.tenant}). Type changes are "
                   "decided by the admin.")
    st.subheader("Pending")
    if user.tenant is not None:
        mine = sorted({h["file"] for h in schema_review.history(user) if h["state"] == "pending"})
        if mine:
            st.warning("Waiting for the admin (out of every view until then):\n\n"
                       + "\n".join(f"- {f}" for f in mine))
        else:
            st.success("Nothing of yours waits for a decision.")
    waiting = schema_review.pending(user) if user.tenant is None else []
    if user.tenant is None and not waiting:
        st.success("Nothing waits for a decision.")
    for p in waiting:
        name = p["path"].rsplit("/", 1)[-1]
        with st.container(border=True):
            st.markdown(f"**{name}** · {p['source']} / {p['format']} · zone **{p['zone']}** "
                        f"(reaches {p['reaches']}) · arrived {p['registered_at']:%Y-%m-%d %H:%M}")
            st.markdown("  \n".join(f"`{c}`: {old} → **{new}**" for c, old, new in p["changes"]))
            st.caption("Views it would change: " + " → ".join(p["affected"]))
            left, right, _ = st.columns([1, 1, 10], gap="small")
            if left.button("Confirm", key=f"confirm-{p['path']}", type="primary"):
                schema_review.confirm(user, p["path"])
                st.toast(f"{name}: confirmed, its schema is now the reference for {p['zone']}")
                st.rerun()
            if right.button("Reject", key=f"reject-{p['path']}"):
                schema_review.reject(user, p["path"])
                st.toast(f"{name}: rejected, kept in raw/ but never read")
                st.rerun()
    st.subheader("Suggested renames")
    st.caption("A file that drops one column and adds another of the same type with a similar name "
               "probably renamed it. Drift accepts both on their own, so until it is decided, that column "
               "is empty in silver for the file. The zone's owner decides (the admin for public data); "
               "accepting applies to that zone only.")
    suggested = matching.suggestions(user)
    if not suggested:
        st.caption("No rename to decide.")
    for m in suggested:
        key = f"{m['zone']}-{m['source']}-{m['from_name']}-{m['path']}"
        with st.container(border=True):
            st.markdown(f"**`{m['from_name']}`** is **`{m['to_name']}`** renamed? · {m['source']} / {m['format']} "
                        f"· zone **{m['zone']}** ({schema_review.reaches(m['zone'])}) · "
                        f"confidence {m['confidence']:.0%} · first in {m['file']}")
            st.caption("Views it would fill: " + " → ".join(schema_review.affected(m["source"])))
            left, right, _ = st.columns([1, 1, 8], gap="small")
            if left.button("Accept", key=f"accept-{key}", type="primary"):
                matching.decide(user, m["zone"], m["source"], m["from_name"], m["to_name"], True, m["confidence"])
                st.toast(f"{m['zone']}: {m['from_name']} now reads as {m['to_name']}")
                st.rerun()
            if right.button("Not a rename", key=f"no-{key}"):
                matching.decide(user, m["zone"], m["source"], m["from_name"], m["to_name"], False, m["confidence"])
                st.rerun()
    st.subheader("Missing columns")
    st.caption("A file dropped a column silver reads, and no new column looks like it (e.g. `Impressions` "
               "now sent as `Views`). Until it is decided, that silver column is empty for the file.")
    missing = matching.unmatched(user)
    if not missing:
        st.caption("No missing column to decide.")
    for m in missing:
        key = f"{m['path']}-{m['missing']}"
        with st.container(border=True):
            st.markdown(f"**`{m['missing']}`** (silver `{m['becomes']}`) is gone in **{m['file']}** · "
                        f"{m['source']} / {m['format']} · zone **{m['zone']}** ({schema_review.reaches(m['zone'])})")
            none = "None: it is really gone"
            options = [f"{c} ({t})" for c, t in m["candidates"]] + [none]
            choice = st.selectbox("Which new column is it?", options, key=f"pick-{key}")
            if st.button("Save", key=f"save-{key}", type="primary"):
                if choice == none:
                    matching.dismiss(user, m["zone"], m["source"], m["missing"])
                else:
                    column = m["candidates"][options.index(choice)][0]
                    matching.decide(user, m["zone"], m["source"], column, m["missing"], True)
                    st.toast(f"{m['zone']}: {column} now reads as {m['missing']}")
                st.rerun()

    decided = matching.history(user)
    if decided:
        with st.expander(f"Decided renames ({len(decided)})"):
            st.dataframe(pd.DataFrame(decided), hide_index=True, use_container_width=True)

    st.subheader("History")
    rows = schema_review.history(user)
    if rows:
        st.dataframe(pd.DataFrame(rows).drop(columns=["path"]), hide_index=True, use_container_width=True)
    else:
        st.caption("No schema change seen yet.")


PAGES = {"Query": query_page, "Dashboard": dashboard_page, "Catalog": catalog_page, "Upload": upload_page,
         "Activity": activity_page, "Schema changes": schema_page}
ADMIN_PAGES = {"Activity"}


def main() -> None:
    _setup()
    session = st.session_state.get("session")
    if session is None:
        sign_in()
        return
    user = session.user
    with st.sidebar:
        st.markdown(f"**{user.username}**  \n{user.role}" + (f" · {user.tenant}" if user.tenant else " · all tenants"))
        pages = [p for p in PAGES if p not in ADMIN_PAGES or user.tenant is None]
        page = st.radio("Page", pages)
        if st.button("Sign out"):
            sign_out()
    PAGES[page](session)


main()
