"""The CRM (Postgres, schema crm): each tenant's database role sees only its own rows (row-level security)."""
import psycopg
import pytest

from lakehouse import crm

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def crm_ready(pg_admin):
    crm.apply_schema()
    for tenant in ("nike", "adidas"):
        crm.ensure_role(tenant)
    crm.seed()
    return pg_admin


def as_tenant(tenant):
    return psycopg.connect(crm.dsn(tenant), autocommit=True)


def test_tenant_sees_only_its_own_budget_rows(crm_ready):
    with as_tenant("nike") as con:
        tenants = con.execute("SELECT DISTINCT tenant_id FROM crm.campaign_budget").fetchall()
    assert tenants == [("nike",)]


def test_platform_sees_every_tenant(crm_ready):
    tenants = crm_ready.execute("SELECT DISTINCT tenant_id FROM crm.campaign_budget ORDER BY 1").fetchall()
    assert ("adidas",) in tenants and ("nike",) in tenants


def test_seed_covers_only_the_tenants_sponsored_athletes(crm_ready):
    with as_tenant("adidas") as con:
        figures = {r[0] for r in con.execute("SELECT DISTINCT figure_id FROM crm.campaign_budget").fetchall()}
    assert figures == {"fig-04", "fig-05", "fig-06"}


def test_tenant_cannot_write(crm_ready):
    with as_tenant("nike") as con, pytest.raises(psycopg.errors.InsufficientPrivilege):
        con.execute("UPDATE crm.campaign_budget SET budget_eur = 0")


def test_tenant_cannot_read_platform_metadata(crm_ready):
    with as_tenant("nike") as con, pytest.raises(psycopg.errors.InsufficientPrivilege):
        con.execute("SELECT * FROM ops.file_registry")


def test_rows_of_a_tenant_without_role_are_hidden_not_an_error(crm_ready):
    crm_ready.execute("INSERT INTO crm.campaign_budget (tenant_id, figure_id, campaign, month, channel, budget_eur) "
                      "VALUES ('ghost', 'fig-01', 'x', '2026-12-01', 'tv', 1) ON CONFLICT DO NOTHING")
    try:
        with as_tenant("nike") as con:
            assert con.execute("SELECT count(*) FROM crm.campaign_budget WHERE tenant_id = 'ghost'").fetchone() == (0,)
    finally:
        crm_ready.execute("DELETE FROM crm.campaign_budget WHERE tenant_id = 'ghost'")


def test_seed_is_idempotent(crm_ready):
    before = crm_ready.execute("SELECT count(*) FROM crm.campaign_budget").fetchone()
    crm.seed()
    assert crm_ready.execute("SELECT count(*) FROM crm.campaign_budget").fetchone() == before


def test_dropped_role_can_no_longer_log_in(crm_ready):
    crm.ensure_role("tmpbrand")
    crm.drop_role("tmpbrand")
    with pytest.raises(psycopg.OperationalError):
        as_tenant("tmpbrand")
