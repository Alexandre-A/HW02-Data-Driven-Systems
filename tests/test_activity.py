"""The admin's activity log: the latest queries from ops.query_log, refused ones included."""
import uuid

import pytest

from lakehouse import activity
from lakehouse.access import User

ADMIN = User("admin", None, "admin")


def test_only_the_admin_reads_the_activity_log():
    with pytest.raises(PermissionError):
        activity.recent(User("ana", "nike", "analyst"))


@pytest.mark.integration
def test_recent_shows_the_newest_queries_first_refused_ones_included(pg_admin):
    from lakehouse import ops
    from lakehouse.middleware import monitor
    ops.apply_schema()
    tag = uuid.uuid4().hex
    monitor.log_query(f"SELECT 1 -- {tag} ok", 5.0, True, username="ana", tenant="nike", rows=1, sources=["kpis"])
    monitor.log_query(f"DROP VIEW x -- {tag}", 1.0, False, username="ana", tenant="nike", rows=None, sources=[])
    try:
        rows = activity.recent(ADMIN, limit=500)
        mine = [r for r in rows if tag in r["sql"]]
        assert [r["ok"] for r in mine] == [False, True]                 # newest first
        assert mine[0]["username"] == "ana" and mine[0]["tenant"] == "nike"
        refused = activity.recent(ADMIN, limit=500, only_refused=True)
        assert all(not r["ok"] for r in refused) and any(tag in r["sql"] for r in refused)
    finally:
        pg_admin.execute("DELETE FROM ops.query_log WHERE sql LIKE %s", (f"%{tag}%",))


@pytest.mark.integration
def test_summary_counts_queries_and_refusals_per_tenant(pg_admin):
    rows = activity.summary(ADMIN)
    assert rows and {"tenant", "queries", "refused", "p95_ms"} <= set(rows[0])
