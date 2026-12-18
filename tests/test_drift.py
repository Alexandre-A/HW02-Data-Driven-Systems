import random
from datetime import datetime, timezone

import duckdb
import pytest

from datagen.generate import FORMATS, SOURCES, drift, make_file
from lakehouse.bronze import prepare, register_bronze_views
from lakehouse.drift import diff, file_schema

NOW = datetime(2026, 12, 16, tzinfo=timezone.utc)


def schema_of(tmp_path, source, fmt, kind=None):
    path = tmp_path / f"{source}_{kind}.{fmt}"
    path.write_bytes(make_file(source, fmt, random.Random(1), 5, NOW, "nike", kind))
    con = duckdb.connect()
    prepare(con)
    return file_schema(con, fmt, str(path))


def test_diff():
    old = [("a", "BIGINT"), ("b", "VARCHAR")]
    assert diff(old, old) == []
    assert diff(old, old + [("c", "DOUBLE")]) == [("added", "c", None, "DOUBLE")]
    assert diff(old, old[:1]) == [("removed", "b", "VARCHAR", None)]
    assert diff(old, [("a", "VARCHAR"), ("b", "VARCHAR")]) == [("type", "a", "BIGINT", "VARCHAR")]


@pytest.mark.parametrize("fmt", ["jsonl", "csv", "parquet", "xlsx"])
def test_each_drift_is_detected(tmp_path, fmt):
    base = schema_of(tmp_path, "kpis", fmt)
    assert schema_of(tmp_path, "kpis", fmt) == base                                  # same source: no drift
    assert [c[:2] for c in diff(base, schema_of(tmp_path, "kpis", fmt, "add"))] == [("added", "channel")]
    assert [c[:2] for c in diff(base, schema_of(tmp_path, "kpis", fmt, "drop"))] == [("removed", "Campaign")]
    assert [c[:2] for c in diff(base, schema_of(tmp_path, "kpis", fmt, "type"))] == [("type", "Impressions")]


def test_drift_does_not_break_reading(tmp_path):
    """Old and drifted files of a source are still read together: by column name."""
    files = []
    for kind in [None, "add", "type"]:
        key = f"raw/public/news/arrival_date=2026-12-16/{kind}.jsonl"
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_bytes(make_file("news", "jsonl", random.Random(2), 3, NOW, None, kind))
        files.append(("news", "public", "jsonl", key, "registered"))
    con = duckdb.connect()
    prepare(con)
    register_bronze_views(con, str(tmp_path), files)
    with_channel, rows = con.execute("SELECT count(channel), count(*) FROM bronze_news").fetchall()[0]
    assert with_channel > 0 and rows > with_channel                                # NULL in the files without it


def test_every_source_can_drift():
    rows = {s: f(random.Random(3), 2, NOW, "nike") for s, f in SOURCES.items()}
    for source, r in rows.items():
        assert "channel" in drift(r, "add")[0]
        assert len(drift(r, "drop")[0]) == len(r[0]) - 1
        if source != "contracts":                         # contracts has no numeric column
            changed = drift(r, "type")[0]
            assert [k for k in r[0] if type(r[0][k]) is not type(changed[k])] != []   # a number became text


def test_only_a_type_change_needs_confirmation():
    from lakehouse.drift import needs_confirmation

    assert not needs_confirmation([("added", "c", None, "DOUBLE"), ("removed", "b", "VARCHAR", None)])
    assert needs_confirmation([("added", "c", None, "DOUBLE"), ("type", "a", "BIGINT", "VARCHAR")])


# ---------- integration: needs Postgres ----------

@pytest.fixture
def registry(tmp_path):
    """Files of a throwaway source, in a local folder, registered in the real ops.file_registry."""
    import uuid

    import psycopg

    from lakehouse import ops
    from lakehouse.arrival.watcher import parse_key

    try:
        ops.apply_schema()
    except psycopg.OperationalError:
        pytest.skip("Postgres not reachable")
    source = f"dt{uuid.uuid4().hex[:8]}"

    def add(name, kind=None, tenant="nike"):
        zone = "public" if tenant is None else f"private/tenant_id={tenant}"
        key = f"raw/{zone}/{source}/arrival_date=2026-12-18/{name}.csv"
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_bytes(make_file("kpis", "csv", random.Random(1), 3, NOW, tenant or "nike", kind))
        with ops.connect() as pg:
            pg.execute("INSERT INTO ops.file_registry (path, zone, source, arrival_date, size_bytes, etag, format) "
                       "VALUES (%s, %s, %s, '2026-12-18', 1, '', 'csv')", (key, tenant or "public", source))
        return parse_key(key)

    yield add
    with ops.connect() as pg:
        pg.execute("DELETE FROM ops.file_registry WHERE source = %s", (source,))
        pg.execute("DELETE FROM ops.schemas WHERE source = %s", (source,))


def status(path):
    from lakehouse import ops

    with ops.connect() as pg:
        return pg.execute("SELECT status FROM ops.file_registry WHERE path = %s", (path,)).fetchone()[0]


def test_type_change_waits_for_confirm_and_reject(registry, tmp_path):
    import psycopg

    from lakehouse import drift
    from lakehouse.config import settings

    con = duckdb.connect()
    prepare(con)
    root = str(tmp_path)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as pg:      # each step commits, as in the watcher
        base, added, typed, typed2 = (registry("base"), registry("added", "add"),
                                      registry("typed", "type"), registry("typed2", "type"))
        assert drift.check(pg, con, root, base) == []
        assert [c[0] for c in drift.check(pg, con, root, added)] == ["added"]
        assert status(added.path) == "registered"                        # added: accepted on its own

        assert "type" in [c[0] for c in drift.check(pg, con, root, typed)]
        assert status(typed.path) == "pending"                            # type: waits
        assert "type" in [c[0] for c in drift.check(pg, con, root, typed2)]   # compared with the accepted schema

        drift.reject(pg, "typed2.csv", "test")
        assert status(typed2.path) == "quarantined"
        drift.confirm(pg, con, root, "typed.csv", "test")                 # keep_reference: Impressions stays BIGINT
        assert status(typed.path) == "registered"
        normal = registry("normal")
        assert drift.check(pg, con, root, normal) == []                   # numbers again: no alarm
        assert status(normal.path) == "registered"


def test_each_zone_keeps_its_own_reference_schema(registry, tmp_path):
    """A tenant's change never moves another zone's reference: drift is per (zone, source, format)."""
    import psycopg

    from lakehouse import drift
    from lakehouse.config import settings

    con = duckdb.connect()
    prepare(con)
    root = str(tmp_path)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as pg:
        assert drift.check(pg, con, root, registry("nike_base")) == []
        assert drift.check(pg, con, root, registry("adidas_first", "add", tenant="adidas")) == []  # its own first file
        assert drift.check(pg, con, root, registry("nike_same")) == []          # adidas's column is not nike's
        assert drift.check(pg, con, root, registry("public_first", "type", tenant=None)) == []
        typed = registry("adidas_typed", "type", tenant="adidas")
        assert "type" in [c[0] for c in drift.check(pg, con, root, typed)]
        assert status(typed.path) == "pending"
        drift.confirm(pg, con, root, "adidas_typed.csv", "test")
        assert drift.check(pg, con, root, registry("nike_plain")) == []         # adidas's confirm left nike alone


def test_confirm_with_a_new_reference_takes_the_files_types(registry, tmp_path):
    import psycopg

    from lakehouse import drift
    from lakehouse.config import settings

    con = duckdb.connect()
    prepare(con)
    root = str(tmp_path)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as pg:
        drift.check(pg, con, root, registry("base"))
        drift.check(pg, con, root, registry("typed", "type"))
        drift.confirm(pg, con, root, "typed.csv", "test", keep_reference=False)   # the source really changed
        assert drift.check(pg, con, root, registry("text", "type")) == []        # text is the reference now


def test_pending_shows_how_many_values_convert(registry, tmp_path):
    """The preview counts with values.to_type, the rule silver converts with."""
    import psycopg

    from lakehouse import drift
    from lakehouse.config import settings

    con = duckdb.connect()
    prepare(con)
    root = str(tmp_path)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as pg:
        drift.check(pg, con, root, registry("base"))
        typed = registry("typed", "type")                                  # "12,345,678": all convert
        drift.check(pg, con, root, typed)
        junk = registry("junk", "type")                                    # 1 "N/A" and 2 plain numbers
        import csv
        import io

        path = tmp_path / junk.path
        rows = list(csv.DictReader(io.StringIO((tmp_path / registry("plain").path).read_text())))
        for row, value in zip(rows, ["N/A", "12", "13"]):
            row["Impressions"] = value
        buf = io.StringIO()
        writer = csv.DictWriter(buf, rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
        path.write_text(buf.getvalue())
        drift.check(pg, con, root, junk)
        preview = {p: (col, old, total, ok) for p, col, old, total, ok in drift.pending(pg)}
    assert preview[typed.path] == ("Impressions", "BIGINT", 3, 3)
    assert preview[junk.path][2:] == (3, 2)
