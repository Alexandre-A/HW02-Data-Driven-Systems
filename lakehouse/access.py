"""Access layer: one locked DuckDB session per user, that can only see what the user may see.

Isolation holds at three levels, so a mistake in one is caught by the next:
- storage: a tenant's session reads RustFS with the tenant's own key, whose policy covers public
  data and the tenant's zone only (tenants.py). Anything else answers 403, whatever the SQL says.
- catalogue: its bronze views are built over public + its zone only (bronze.refresh(zones=...)),
  silver on top of them, and the CRM through the tenant's Postgres role (row-level security).
- engine: once built, the session is locked: no local files, no plain HTTP, no settings, no new
  extensions; and user SQL must be a single SELECT.

Every query is logged in ops.query_log with the user, the tenant and the bronze sources behind it,
which is what the middleware reads to decide what to compact.

Roles: the admin (every zone) and a tenant's analyst (public + its zone, CRM included).
Possible future role: a junior that sees no contracts and no CRM. Hiding the views is not enough,
because a session reads with the tenant's storage key, which can read the contract PDFs by path;
it would need its own RustFS user per tenant (tenant-<t>-junior) whose policy leaves contracts/ out.
"""
import re
import time
from dataclasses import dataclass, field
from urllib.parse import urlparse

import duckdb
from psycopg.conninfo import conninfo_to_dict

from lakehouse import bronze, crm, gold, ops, silver
from lakehouse.config import settings
from lakehouse.middleware import monitor
from lakehouse.tenants import NAME

ROLES = ("admin", "analyst")
EXTENSIONS = ("httpfs", "json", "icu", "excel", "postgres")    # loaded before the session is locked


@dataclass(frozen=True)
class User:
    username: str
    tenant: str | None       # None: the platform admin
    role: str

    def __post_init__(self):
        if self.role not in ROLES:
            raise ValueError(f"unknown role {self.role!r}")
        if (self.role == "admin") != (self.tenant is None):
            raise ValueError("the admin has no tenant; every other user has one")
        if self.tenant is not None and not NAME.match(self.tenant):
            raise ValueError(f"bad tenant name {self.tenant!r}")


class QueryRefused(Exception):
    """The SQL is not a single read-only query."""


# ---------- what a user may see ----------

def zones_for(user: User) -> list[str] | None:
    """Zones whose files the user's views are built over (None: all)."""
    return None if user.tenant is None else ["public", user.tenant]


# ---------- what SQL is allowed ----------

def check_sql(sql: str) -> None:
    """Allow exactly one SELECT (WITH ..., FROM-first, DESCRIBE/SHOW/SUMMARIZE included)."""
    try:
        statements = duckdb.connect().extract_statements(sql)
    except duckdb.Error as e:
        raise QueryRefused(f"cannot parse: {e}") from None
    if len(statements) != 1:
        raise QueryRefused("send exactly one statement")
    if statements[0].type != duckdb.StatementType.SELECT:
        raise QueryRefused(f"only SELECT queries are allowed, not {statements[0].type.name}")


def lockdown(con: duckdb.DuckDBPyConnection) -> None:
    """Lock a session that is fully set up: from here on it can only read through what it was given."""
    con.execute("SET disabled_filesystems = 'LocalFileSystem,HTTPFileSystem'")   # s3:// still works
    con.execute("SET autoinstall_known_extensions = false")
    con.execute("SET autoload_known_extensions = false")
    con.execute("SET allow_community_extensions = false")
    con.execute("SET lock_configuration = true")


def logged_sources(sql: str) -> list[str]:
    """Bronze sources behind the views a query reads (silver_kpis -> kpis), for the middleware."""
    try:
        names = duckdb.connect().get_table_names(sql)
    except duckdb.Error:     # unparseable, or not bindable without the tables: fall back to the names it mentions
        names = re.findall(r"\b((?:bronze|silver|dim|gold)_\w+)", sql, re.IGNORECASE)
    names = [n for name in names for n in (gold.silver_reads(name.lower()) if name.lower() in gold.READS else [name])]
    return sorted(silver.bronze_sources(names))


# ---------- sessions ----------

@dataclass
class Result:
    columns: list[str]
    rows: list[tuple]
    total_ms: float


@dataclass
class Session:
    user: User
    con: duckdb.DuckDBPyConnection
    built: dict = field(default_factory=dict)
    renames: list | None = None          # the accepted renames silver was last built with

    def _refresh(self, sources: list[str] | None) -> None:
        """Rebuild the bronze views whose files changed, and silver and gold on top if any did or if
        the accepted renames of the user's zones changed (ops.column_mappings)."""
        from lakehouse import matching          # imports access: not at module level

        if sources is None:
            with ops.connect() as pg:
                sources = [r[0] for r in pg.execute("SELECT DISTINCT source FROM ops.file_registry")]
        before = dict(self.built)
        if sources:
            self.built = bronze.refresh(self.con, sources, self.built, zones=zones_for(self.user))
        renames = matching.mappings(zones_for(self.user))
        if self.built != before or not before or renames != self.renames:
            silver.register_silver_views(self.con, mappings=renames)
            gold.register_gold_views(self.con)
            self.renames = renames

    def refresh(self) -> None:
        """Pick up files registered since the session opened (every source), e.g. for the catalog."""
        self._refresh(None)

    def run(self, sql: str) -> Result:
        """Run one query as this user. Refused or failed queries are logged too, then raised."""
        start = time.perf_counter()
        sources = logged_sources(sql)
        try:
            check_sql(sql)
            self._refresh(sources)
            cur = self.con.execute(sql)
            columns = [d[0] for d in cur.description]
            rows = cur.fetchall()
        except Exception:
            self._log(sql, (time.perf_counter() - start) * 1000, sources, None)
            raise
        result = Result(columns, rows, (time.perf_counter() - start) * 1000)
        self._log(sql, result.total_ms, sources, len(rows))
        return result

    def _log(self, sql: str, ms: float, sources: list[str], rows: int | None) -> None:
        monitor.log_query(sql, ms, rows is not None, username=self.user.username, tenant=self.user.tenant,
                          rows=rows, sources=sources)

    def close(self) -> None:
        """Sign out: drop the Delta leases (vacuum no longer keeps their versions for this session), then
        close DuckDB, which frees its memory and drops the storage key and the CRM connections with it.
        Safe to call twice."""
        from lakehouse import leases

        if getattr(self, "_closed", False):
            return
        self._closed = True
        try:
            with ops.connect() as pg:
                leases.release(pg, leases.holder(self.con))
        except Exception:           # Postgres down: the leases expire on their own (LEASE_TTL_S)
            pass
        self.con.close()


def _use_key(con: duckdb.DuckDBPyConnection, access_key: str, secret_key: str) -> None:
    """Replace the session's S3 secret (the .env key that bronze.duck() set) with a tenant's key."""
    endpoint = urlparse(settings.s3_endpoint)
    con.execute(
        "CREATE OR REPLACE SECRET lake (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE 'path', USE_SSL ?, "
        "REGION 'us-east-1')",
        [access_key, secret_key, endpoint.netloc, endpoint.scheme == "https"],
    )


def connect(user: User, credentials: tuple[str, str] | None = None, timings: dict | None = None) -> Session:
    """A locked session for `user`. A tenant's user needs the tenant's storage key (access, secret);
    the admin reads with the key in .env. `timings`, if given, gets the ms of each step (the benchmark
    measures what isolation costs with it)."""
    if user.tenant is not None and credentials is None:
        raise ValueError("a tenant's session needs the tenant's storage key")
    clock = [time.perf_counter()]

    def step(name: str) -> None:
        now = time.perf_counter()
        if timings is not None:
            timings[name] = (now - clock[0]) * 1000
        clock[0] = now

    con = bronze.duck()
    for ext in EXTENSIONS:
        con.execute(f"INSTALL {ext}; LOAD {ext};")
    step("duckdb")
    if credentials is not None:
        _use_key(con, *credentials)
    step("storage_key")
    # the CRM login goes in a secret: duckdb_secrets() shows it redacted, while an ATTACH string
    # would show the password in duckdb_databases()
    login = conninfo_to_dict(settings.pg_dsn if user.tenant is None else crm.dsn(user.tenant))
    con.execute("CREATE SECRET crm_login (TYPE postgres, HOST ?, PORT ?, DATABASE ?, USER ?, PASSWORD ?)",
                [login.get("host", "localhost"), int(login.get("port", 5432)), login["dbname"], login["user"],
                 login["password"]])
    con.execute("ATTACH '' AS crm (TYPE postgres, SECRET crm_login, READ_ONLY)")
    con.execute("CREATE OR REPLACE VIEW silver_campaign_budget AS SELECT * FROM crm.crm.campaign_budget")
    step("crm")
    session = Session(user, con)
    session._refresh(None)
    step("views")
    lockdown(con)
    step("lock")
    return session
