"""The Streamlit app, run headless (streamlit.testing): sign in, run a query, sign out."""
import os

import pytest
from streamlit.testing.v1 import AppTest

from lakehouse import tenants

pytestmark = pytest.mark.integration

APP = "../app/streamlit_app.py"


@pytest.fixture
def app(pg_admin):
    try:
        if not tenants.is_admin():
            pytest.skip(".env does not hold the admin key")
    except Exception:
        pytest.skip("RustFS is not running")
    at = AppTest.from_file(APP, default_timeout=120).run()
    yield at
    if "session" in at.session_state:
        at.session_state.session.close()


def _sign_in(at, username, access_key, secret_key):
    at.text_input[0].input(username)
    at.text_input[1].input(access_key)
    at.text_input[2].input(secret_key)
    at.button[0].click().run()


def test_wrong_key_shows_one_error(app):
    _sign_in(app, "ana", "tenant-nike", "wrong")
    assert [e.value for e in app.error] == ["Unknown user or key."]


def test_admin_signs_in_and_queries_gold(app):
    _sign_in(app, "admin", os.environ["RUSTFS_ROOT_USER"], os.environ["RUSTFS_ROOT_PASSWORD"])
    assert not app.exception
    assert "all tenants" in app.sidebar.markdown[0].value
    run = next(b for b in app.button if b.label == "Run")
    run.click().run()
    assert not app.error
    assert list(app.dataframe[0].value.columns)[:3] == ["tenant_id", "name", "month"]


def test_refused_sql_is_shown_not_raised(app):
    _sign_in(app, "admin", os.environ["RUSTFS_ROOT_USER"], os.environ["RUSTFS_ROOT_PASSWORD"])
    app.text_area[0].input("DROP VIEW gold_overview")
    next(b for b in app.button if b.label == "Run").click().run()
    assert app.error and app.error[0].value.startswith("Refused")


def test_missing_view_explains_why(app):
    _sign_in(app, "admin", os.environ["RUSTFS_ROOT_USER"], os.environ["RUSTFS_ROOT_PASSWORD"])
    app.text_area[0].input("SELECT * FROM silver_nothing")
    next(b for b in app.button if b.label == "Run").click().run()
    assert "silver_nothing" in app.error[0].value
    assert "no files" in app.info[0].value


def _admin(app):
    _sign_in(app, "admin", os.environ["RUSTFS_ROOT_USER"], os.environ["RUSTFS_ROOT_PASSWORD"])


def test_catalog_page_lists_tables_files_and_lineage(app):
    _admin(app)
    app.sidebar.radio[0].set_value("Catalog").run()
    assert not app.exception
    text = " ".join(m.value for m in app.markdown)
    assert "gold_overview" in text and "silver_kpis" in text
    assert any("Files" in t.label for t in app.tabs)


def test_upload_page_offers_the_users_zone(app):
    _admin(app)
    app.sidebar.radio[0].set_value("Upload").run()
    assert not app.exception
    assert "raw/public/" in " ".join(c.value for c in app.caption)


def test_dashboard_shows_totals_and_where_a_number_comes_from(app):
    _sign_in(app, "admin", os.environ["RUSTFS_ROOT_USER"], os.environ["RUSTFS_ROOT_PASSWORD"])
    app.sidebar.radio[0].set_value("Dashboard").run()
    assert not app.exception and not app.error
    assert [m.label for m in app.metric][:3] == ["Impressions", "Cost per 1,000 impressions", "Engagement rate"]
    assert any("Where this comes from" in s.value for s in app.subheader)


def test_dashboard_shows_the_sql_behind_it(app):
    _sign_in(app, "admin", os.environ["RUSTFS_ROOT_USER"], os.environ["RUSTFS_ROOT_PASSWORD"])
    app.sidebar.radio[0].set_value("Dashboard").run()
    assert any("FROM gold_overview" in c.value for c in app.code)


def test_admin_has_an_activity_page_with_the_latest_queries(app):
    _sign_in(app, "admin", os.environ["RUSTFS_ROOT_USER"], os.environ["RUSTFS_ROOT_PASSWORD"])
    assert "Activity" in app.sidebar.radio[0].options
    app.sidebar.radio[0].set_value("Activity").run()
    assert not app.exception and not app.error
    assert "sql" in app.dataframe[-1].value.columns


def test_admin_has_a_schema_changes_page(app):
    _sign_in(app, "admin", os.environ["RUSTFS_ROOT_USER"], os.environ["RUSTFS_ROOT_PASSWORD"])
    assert any(o.startswith("Schema changes") for o in app.sidebar.radio[0].options)   # with "(n)" when decisions wait
    app.sidebar.radio[0].set_value("Schema changes").run()
    assert not app.exception and not app.error
    assert not any("Pending" in s.value for s in app.subheader)        # no decision on type changes any more
    assert any("History" in s.value for s in app.subheader)
    assert any("Suggested renames" in s.value for s in app.subheader)
    assert any("Missing columns" in s.value for s in app.subheader)


def test_admin_opens_every_page(app):
    # the dashboard once crashed sorting tenants when public KPI rows (tenant NULL) were in gold_overview
    _sign_in(app, "admin", os.environ["RUSTFS_ROOT_USER"], os.environ["RUSTFS_ROOT_PASSWORD"])
    for page in app.sidebar.radio[0].options:
        app.sidebar.radio[0].set_value(page).run()
        assert not app.exception, f"{page}: {app.exception[0].value if app.exception else ''}"
