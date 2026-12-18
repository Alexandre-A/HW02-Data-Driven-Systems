"""Leases and locks around the Delta tables, in Postgres advisory locks and ops.delta_leases.

A reader (a bronze view) reads the Delta files of one version, and may keep reading them for a while
(an open `lake shell`, a Person 2 session). vacuum must not delete them under it. So:

- a reader leases the version it reads: one row in ops.delta_leases per (reader, table), renewed on
  every refresh and expiring after LEASE_TTL_S if the reader goes away;
- vacuum keeps the files of every leased version (delta-rs `keep_versions`), and deletes the rest.

The race between "read the version" and "write the lease" is closed with a lock per table: readers
take it shared while they do both, vacuum takes it exclusive while it reads the leases and deletes.
Writers (compact, optimize, vacuum) also take a writer lock per table, so there is only ever one
writer of a Delta table (delta-rs on S3 can't arbitrate concurrent commits itself).
"""
import uuid

from lakehouse.config import settings

PROCESS = uuid.uuid4().hex[:12]     # leases of a process that died expire on their own
WRITER, LEASE = 1, 2                # the two advisory lock spaces


def holder(con) -> str:
    """Who holds a lease: one DuckDB connection of this process."""
    return f"{PROCESS}-{id(con):x}"


def _key(source: str, zone: str) -> str:
    return f"{zone}/{source}"


def lock_writer(pg, source: str, zone: str) -> None:
    """Be the only writer of this Delta table until the current transaction ends."""
    pg.execute("SELECT pg_advisory_xact_lock(%s, hashtext(%s))", (WRITER, _key(source, zone)))


def lease(pg, who: str, versions: dict[tuple[str, str], int]) -> None:
    """Lease the given {(source, zone): version} for `who`, and renew its other leases.
    Call inside the transaction that read the versions, before reading any file."""
    for source, zone in sorted(versions):
        pg.execute("SELECT pg_advisory_xact_lock_shared(%s, hashtext(%s))", (LEASE, _key(source, zone)))
    for (source, zone), version in versions.items():
        pg.execute(
            "INSERT INTO ops.delta_leases (holder, source, zone, version, expires_at) "
            "VALUES (%s, %s, %s, %s, now() + make_interval(secs => %s)) "
            "ON CONFLICT (holder, source, zone) DO UPDATE SET version = excluded.version, "
            "expires_at = excluded.expires_at",
            (who, source, zone, version, settings.lease_ttl_s))
    pg.execute("UPDATE ops.delta_leases SET expires_at = now() + make_interval(secs => %s) WHERE holder = %s",
               (settings.lease_ttl_s, who))


def leased_versions(pg, source: str, zone: str) -> list[int]:
    """Versions of a table some reader still uses. Takes the table's lease lock exclusive, so no reader
    can lease (and start reading) an older version until the transaction ends."""
    pg.execute("SELECT pg_advisory_xact_lock(%s, hashtext(%s))", (LEASE, _key(source, zone)))
    pg.execute("DELETE FROM ops.delta_leases WHERE expires_at < now()")
    return [r[0] for r in pg.execute(
        "SELECT DISTINCT version FROM ops.delta_leases WHERE source = %s AND zone = %s ORDER BY 1",
        (source, zone)).fetchall()]


def release(pg, who: str) -> None:
    """Drop a reader's leases (when it closes; otherwise they expire)."""
    pg.execute("DELETE FROM ops.delta_leases WHERE holder = %s", (who,))
