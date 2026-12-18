"""Leases on Delta versions (integration: needs Postgres)."""
import psycopg
import pytest

from lakehouse import leases, ops


@pytest.fixture
def pg():
    try:
        ops.apply_schema()
    except psycopg.OperationalError:
        pytest.skip("Postgres not reachable")
    from lakehouse.config import settings

    with psycopg.connect(settings.pg_dsn, autocommit=True) as conn:
        yield conn
        conn.execute("DELETE FROM ops.delta_leases WHERE source LIKE 'lt\\_%'")


def test_a_lease_pins_its_version_until_released(pg):
    leases.lease(pg, "reader-a", {("lt_news", "public"): 3})
    leases.lease(pg, "reader-b", {("lt_news", "public"): 5})
    with pg.transaction():
        assert leases.leased_versions(pg, "lt_news", "public") == [3, 5]
    leases.release(pg, "reader-a")
    with pg.transaction():
        assert leases.leased_versions(pg, "lt_news", "public") == [5]


def test_a_new_version_replaces_the_readers_old_one(pg):
    leases.lease(pg, "reader-a", {("lt_kpis", "nike"): 1})
    leases.lease(pg, "reader-a", {("lt_kpis", "nike"): 2})
    with pg.transaction():
        assert leases.leased_versions(pg, "lt_kpis", "nike") == [2]


def test_expired_leases_do_not_count(pg):
    leases.lease(pg, "reader-a", {("lt_old", "public"): 1})
    pg.execute("UPDATE ops.delta_leases SET expires_at = now() - interval '1 second' WHERE source = 'lt_old'")
    with pg.transaction():
        assert leases.leased_versions(pg, "lt_old", "public") == []
