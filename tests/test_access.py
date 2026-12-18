"""Access layer, parts that need no services: who sees which zones and sources, which SQL is allowed,
what the engine refuses once a session is locked, and which bronze sources a query is logged against."""
import duckdb
import pytest

from lakehouse import access
from lakehouse.access import User

NIKE = User("nike_analyst", "nike", "analyst")
ADMIN = User("admin", None, "admin")


# ---------- scope ----------

def test_tenant_reads_public_and_its_own_zone():
    assert access.zones_for(NIKE) == ["public", "nike"]


def test_admin_reads_every_zone():
    assert access.zones_for(ADMIN) is None


def test_a_user_must_be_admin_or_have_a_tenant():
    with pytest.raises(ValueError):
        User("x", None, "analyst")
    with pytest.raises(ValueError):
        User("x", "nike", "superuser")
    with pytest.raises(ValueError):      # postponed: see the module docstring of access.py
        User("x", "nike", "junior")


# ---------- statements ----------

@pytest.mark.parametrize("sql", [
    "SELECT 1",
    "  with t AS (SELECT 1 AS a) SELECT a FROM t ;",
    "FROM silver_news LIMIT 3",
])
def test_read_only_queries_are_allowed(sql):
    access.check_sql(sql)


@pytest.mark.parametrize("sql", [
    "SET threads = 1",
    "ATTACH 'postgres:dbname=lake' AS x",
    "CREATE SECRET s (TYPE s3, KEY_ID 'a', SECRET 'b')",
    "COPY (SELECT 1) TO 's3://lake/raw/x.csv'",
    "INSTALL spatial",
    "LOAD spatial",
    "CREATE VIEW silver_news AS SELECT 1",
    "DROP VIEW silver_news",
    "INSERT INTO dim_figure VALUES ('x', 'y')",
    "PRAGMA version",
    "CALL postgres_execute('crm', 'SELECT 1')",
    "SELECT 1; SET threads = 1",
    "",
])
def test_anything_else_is_refused(sql):
    with pytest.raises(access.QueryRefused):
        access.check_sql(sql)


# ---------- engine lockdown ----------

@pytest.fixture
def locked():
    con = duckdb.connect()
    access.lockdown(con)
    return con


def test_locked_session_cannot_read_local_files(locked, tmp_path):
    (tmp_path / ".env").write_text("RUSTFS_ROOT_PASSWORD=secret\n")
    with pytest.raises(duckdb.PermissionException):
        locked.execute(f"SELECT * FROM read_text('{tmp_path / '.env'}')").fetchall()


def test_locked_session_cannot_change_settings(locked):
    with pytest.raises(duckdb.InvalidInputException):
        locked.execute("SET disabled_filesystems = ''")


def test_locked_session_cannot_load_extensions(locked):
    with pytest.raises(duckdb.Error):
        locked.execute("LOAD spatial")


# ---------- logging ----------

def test_queries_are_logged_against_the_bronze_sources_behind_their_views():
    sql = "SELECT * FROM silver_news_mentions m JOIN silver_kpis k USING (figure_id) WHERE m.tone > 0"
    assert access.logged_sources(sql) == ["kpis", "news"]


def test_bronze_views_count_as_their_source():
    assert access.logged_sources("SELECT count(*) FROM bronze_pageviews") == ["pageviews"]


def test_unparseable_sql_still_logs_what_it_names():
    assert access.logged_sources("SELECT * FROM bronze_news WHERE (") == ["news"]
