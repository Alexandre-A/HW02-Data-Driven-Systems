"""The dashboard's numbers, from gold_overview rows: totals, monthly series, and where a number comes from."""
import datetime as dt

import pandas as pd
import pytest

from lakehouse import dashboard


def rows():
    return pd.DataFrame([
        {"tenant_id": "nike", "name": "RCS", "month": dt.date(2026, 10, 1), "impressions": 1000,
         "engagements": 50, "spent_eur": 100.0, "budget_eur": 200.0, "monthly_fee_eur": 900.0, "mentions": 3,
         "_sources": ["raw/private/tenant_id=nike/kpis/a.xlsx", "postgres:crm.campaign_budget#1"]},
        {"tenant_id": "nike", "name": "RCS", "month": dt.date(2026, 11, 1), "impressions": 3000,
         "engagements": 30, "spent_eur": 300.0, "budget_eur": 200.0, "monthly_fee_eur": None, "mentions": None,
         "_sources": ["raw/private/tenant_id=nike/kpis/b.xlsx"]},
        {"tenant_id": "nike", "name": "Messi", "month": dt.date(2026, 11, 1), "impressions": 6000,
         "engagements": 120, "spent_eur": 600.0, "budget_eur": None, "monthly_fee_eur": None, "mentions": 1,
         "_sources": ["raw/private/tenant_id=nike/kpis/b.xlsx", "raw/public/news/n.jsonl"]},
    ])


def test_headline_cost_per_1k_is_weighted_not_an_average_of_ratios():
    h = dashboard.headline(rows())
    assert h["impressions"] == 10_000
    assert h["spent_eur"] == 1000.0
    assert h["fees_eur"] == 900.0                     # missing fees count as nothing, not as NaN
    assert h["cost_per_1k"] == pytest.approx((1000 + 900) / 10_000 * 1000)
    assert h["engagement_rate"] == pytest.approx(200 / 10_000)


def test_headline_of_no_rows_has_no_cost():
    h = dashboard.headline(rows().iloc[0:0])
    assert h["impressions"] == 0 and h["cost_per_1k"] is None


def test_monthly_is_one_column_per_athlete_and_a_row_per_month():
    m = dashboard.monthly(rows(), "impressions")
    assert list(m.columns) == ["Messi", "RCS"]
    assert m.loc["2026-11", "RCS"] == 3000
    assert pd.isna(m.loc["2026-10", "Messi"])     # no row: a gap, not a zero


def test_top_athletes_by_impressions():
    assert dashboard.top(rows(), 1) == ["Messi"]
    assert dashboard.top(rows(), 5) == ["Messi", "RCS"]


def test_explain_splits_sources_into_files_and_crm_rows():
    first = rows().iloc[0]
    assert dashboard.explain(first) == {
        "files": ["raw/private/tenant_id=nike/kpis/a.xlsx"],
        "crm": ["crm.campaign_budget#1"],
    }


def test_monthly_keeps_a_null_value_empty_not_zero():
    df = rows()
    df.loc[0, "impressions"] = None                   # a month with a CRM budget but no KPI report
    m = dashboard.monthly(df, "impressions")
    assert pd.isna(m.loc["2026-10", "RCS"])


def test_monthly_months_are_labelled_year_month():
    assert list(dashboard.monthly(rows(), "impressions").index) == ["2026-10", "2026-11"]


def test_cost_per_1k_ignores_months_without_impressions():
    df = rows()
    df.loc[0, "impressions"] = None                   # spend and fee of a month with no KPI report
    h = dashboard.headline(df)
    assert h["cost_per_1k"] == pytest.approx((300 + 600) / 9000 * 1000)
    assert h["spent_eur"] == 1000.0                   # the spend tile still counts every month
