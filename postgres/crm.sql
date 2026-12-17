-- CRM: an operational database the lakehouse federates (DuckDB's postgres extension), not a copy.
-- Isolation is enforced by Postgres itself: each tenant has a login role crm_<tenant> (lakehouse/crm.py)
-- and row-level security shows that role only its tenant's rows, whatever SQL it sends.
-- The platform (owner of the table) bypasses RLS and sees every tenant.

CREATE SCHEMA IF NOT EXISTS crm;

CREATE TABLE IF NOT EXISTS crm.campaign_budget (
    id          BIGSERIAL PRIMARY KEY,
    tenant_id   TEXT NOT NULL,
    figure_id   TEXT NOT NULL,           -- dim_figure.figure_id
    campaign    TEXT NOT NULL,
    month       DATE NOT NULL,           -- first day of the month
    channel     TEXT NOT NULL,           -- social | tv | outdoor | events
    budget_eur  NUMERIC(14, 2) NOT NULL,
    spent_eur   NUMERIC(14, 2),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, figure_id, month, channel)
);

ALTER TABLE crm.campaign_budget ENABLE ROW LEVEL SECURITY;

-- A row is visible to the roles that are members of crm_<its tenant>. Rows of a tenant with no
-- role (e.g. after offboarding) are visible to no tenant, and do not raise an error.
DROP POLICY IF EXISTS tenant_rows ON crm.campaign_budget;
CREATE POLICY tenant_rows ON crm.campaign_budget FOR SELECT
    USING (EXISTS (SELECT 1 FROM pg_roles r
                   WHERE r.rolname = 'crm_' || tenant_id
                     AND pg_has_role(current_user, r.oid, 'MEMBER')));
