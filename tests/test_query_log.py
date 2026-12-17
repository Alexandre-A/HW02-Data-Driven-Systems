"""ops.query_log records who ran a query (integration: needs Postgres)."""
import psycopg
import pytest

from lakehouse import ops
from lakehouse.middleware import monitor


@pytest.fixture
def logged():
    """Ids of the rows a test logs, deleted afterwards."""
    try:
        ops.apply_schema()
    except psycopg.OperationalError:
        pytest.skip("Postgres not reachable")
    ids = []
    yield ids
    with ops.connect() as pg:
        pg.execute("DELETE FROM ops.query_log WHERE id = ANY(%s)", (ids,))


def row(log_id):
    with ops.connect() as pg:
        return pg.execute("SELECT username, tenant, rows, sources, ok FROM ops.query_log WHERE id = %s",
                          (log_id,)).fetchone()


def test_who_ran_it_is_logged(logged):
    logged.append(monitor.log_query("SELECT * FROM bronze_kpis", 12.5, True,
                                    username="nike_analyst", tenant="nike", rows=20))
    assert row(logged[-1]) == ("nike_analyst", "nike", 20, ["kpis"], True)


def test_old_call_still_works(logged):
    """lake query (P1) logs without a user: the new columns stay empty."""
    logged.append(monitor.log_query("SELECT * FROM bronze_news", 3.0, False))
    assert row(logged[-1]) == (None, None, None, ["news"], False)


def test_sources_can_be_given(logged):
    """A query on silver names no bronze view: the caller says which bronze sources are behind it."""
    logged.append(monitor.log_query("SELECT * FROM silver_kpis", 8.0, True, sources=["kpis"]))
    assert row(logged[-1])[3] == ["kpis"]


def test_schema_can_be_applied_again(logged):
    ops.apply_schema()
    ops.apply_schema()
