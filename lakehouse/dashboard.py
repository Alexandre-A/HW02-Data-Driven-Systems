"""The dashboard's numbers, computed from gold_overview rows the user's own session returned.

The query runs through the access layer like any other (logged, limited to the user's zones); this
module only aggregates the result, so the dashboard can never show more than the user could query.
"""
import pandas as pd

from lakehouse.access import Session

QUERY = """SELECT tenant_id, name, month, impressions, engagements, budget_eur, spent_eur,
       monthly_fee_eur, mentions, avg_tone, pageviews, cost_per_1k_impressions, _sources
FROM gold_overview ORDER BY month, name"""


def load(session: Session) -> pd.DataFrame:
    r = session.run(QUERY)
    return pd.DataFrame(r.rows, columns=r.columns)


def _sum(df: pd.DataFrame, col: str) -> float:
    return float(df[col].fillna(0).sum()) if col in df else 0.0


def headline(df: pd.DataFrame) -> dict:
    """Totals over the rows. Cost per 1,000 impressions is total cost / total impressions, not the
    average of each month's ratio (that would weigh a tiny month like a big one), and only over months
    that have impressions: a month with spend but no KPI report would otherwise inflate it."""
    impressions = _sum(df, "impressions")
    spent, fees = _sum(df, "spent_eur"), _sum(df, "monthly_fee_eur")
    measured = df[df["impressions"].notna()] if "impressions" in df else df.iloc[0:0]
    cost = _sum(measured, "spent_eur") + _sum(measured, "monthly_fee_eur")
    return {
        "impressions": int(impressions),
        "spent_eur": spent,
        "fees_eur": fees,
        "cost_per_1k": cost / impressions * 1000 if impressions else None,
        "engagement_rate": _sum(df, "engagements") / impressions if impressions else None,
    }


def monthly(df: pd.DataFrame, measure: str) -> pd.DataFrame:
    """One row per month ('2026-11'), one column per athlete. A month without a value stays empty,
    not 0: a CRM budget with no KPI report is missing data, not zero impressions."""
    out = df.assign(month=pd.to_datetime(df["month"]).dt.strftime("%Y-%m"),
                    value=pd.to_numeric(df[measure], errors="coerce")).pivot_table(
        index="month", columns="name", values="value", aggfunc=lambda s: s.sum(min_count=1), dropna=False)
    out.columns.name = None
    return out


def top(df: pd.DataFrame, n: int) -> list[str]:
    """The n athletes with the most impressions."""
    return list(df.groupby("name")["impressions"].sum().sort_values(ascending=False).index[:n])


def explain(row: pd.Series) -> dict:
    """Where a row's numbers come from: the raw files and the CRM rows behind it (lineage)."""
    sources = list(row["_sources"] if row["_sources"] is not None else [])
    return {
        "files": [s for s in sources if not s.startswith("postgres:")],
        "crm": [s.removeprefix("postgres:") for s in sources if s.startswith("postgres:")],
    }
