"""The CRM database (Postgres, schema crm) and each tenant's read-only role on it.

Each tenant gets a login role crm_<tenant> that can only SELECT crm.campaign_budget, where
row-level security (postgres/crm.sql) shows it only its own rows. The access layer attaches the
CRM to a tenant's DuckDB connection *as that role*, so isolation holds even for SQL that the
tenant writes itself.

Role passwords are not stored: they are derived from CRM_ROLE_SECRET (an HMAC of the tenant name),
so the platform can rebuild a tenant's DSN without keeping a password table.
"""
import hashlib
import hmac
import os
import random
from datetime import date
from pathlib import Path

from psycopg import sql

from lakehouse import ops, reference

SCHEMA_FILE = Path(__file__).resolve().parent.parent / "postgres" / "crm.sql"
CHANNELS = ["social", "tv", "outdoor", "events"]
MONTHS = [date(2026, m, 1) for m in (10, 11, 12)]


def role(tenant: str) -> str:
    return f"crm_{tenant}"


def _password(tenant: str) -> str:
    secret = os.getenv("CRM_ROLE_SECRET") or os.getenv("POSTGRES_PASSWORD", "lake-dev")
    return hmac.new(secret.encode(), f"crm:{tenant}".encode(), hashlib.sha256).hexdigest()


def dsn(tenant: str) -> str:
    """libpq connection string for the tenant's CRM role."""
    return (f"host={os.getenv('POSTGRES_HOST', 'localhost')} port={os.getenv('POSTGRES_PORT', '5432')} "
            f"dbname={os.getenv('POSTGRES_DB', 'lake')} user={role(tenant)} password={_password(tenant)}")


def apply_schema() -> None:
    with ops.connect() as con:
        con.execute(SCHEMA_FILE.read_text())


def ensure_role(tenant: str) -> None:
    """Create (or reset) the tenant's CRM role: login, SELECT on crm.campaign_budget only."""
    r = sql.Identifier(role(tenant))
    with ops.connect() as con:
        exists = con.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role(tenant),)).fetchone()
        verb = sql.SQL("ALTER") if exists else sql.SQL("CREATE")
        con.execute(sql.SQL("{} ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD {}")
                    .format(verb, r, sql.Literal(_password(tenant))))
        con.execute(sql.SQL("GRANT USAGE ON SCHEMA crm TO {}").format(r))
        con.execute(sql.SQL("GRANT SELECT ON crm.campaign_budget TO {}").format(r))


def drop_role(tenant: str) -> None:
    """Remove the tenant's CRM role (offboarding). Its open sessions are ended first."""
    r = sql.Identifier(role(tenant))
    with ops.connect() as con:
        if not con.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role(tenant),)).fetchone():
            return
        con.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = %s", (role(tenant),))
        con.execute(sql.SQL("REVOKE ALL ON crm.campaign_budget FROM {}").format(r))
        con.execute(sql.SQL("REVOKE ALL ON SCHEMA crm FROM {}").format(r))
        con.execute(sql.SQL("DROP ROLE {}").format(r))


def seed_rows(seed: int = 42) -> list[tuple]:
    """Deterministic budgets: every sponsored athlete, every channel, the last three months."""
    rng, rows = random.Random(seed), []
    for tenant, figures in sorted(reference.SPONSORS.items()):
        for fid in figures:
            for month in MONTHS:
                for channel in CHANNELS:
                    budget = rng.randint(2, 40) * 5_000
                    rows.append((tenant, fid, f"{tenant.title()} {month:%Y} {channel}", month, channel,
                                 budget, round(budget * rng.uniform(0.4, 1.05), 2)))
    return rows


def seed() -> int:
    """Insert the demo budgets (idempotent). Returns how many rows were new."""
    with ops.connect() as con:
        cur = con.cursor()
        cur.executemany(
            "INSERT INTO crm.campaign_budget (tenant_id, figure_id, campaign, month, channel, budget_eur, spent_eur) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (tenant_id, figure_id, month, channel) DO NOTHING",
            seed_rows())
        return cur.rowcount
