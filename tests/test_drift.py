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


@pytest.mark.parametrize("fmt", ["jsonl", "csv", "parquet", "avro", "orc", "xlsx"])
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


def test_a_type_change_lets_the_file_in_and_counts_its_values(registry, tmp_path):
    """No decision needed: the file is read at once; the change is recorded with how many of its values
    fit the reference type as they are, and how many silver's conversion recovers."""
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
        assert status(typed.path) == "registered"                        # type: in at once, no decision
        assert drift.type_changes(pg, typed.path) == [("Impressions", "BIGINT", 3, 0, 3)]   # 0 fit, silver gets 3
        assert "type" in [c[0] for c in drift.check(pg, con, root, typed2)]   # the reference type stays
        normal = registry("normal")
        assert drift.check(pg, con, root, normal) == []                   # numbers again: no change

        drift.reject(pg, "typed2.csv", "test")                           # quarantine by hand
        assert status(typed2.path) == "quarantined"


def _register_broken_xlsx(tmp_path, source, name="broken"):
    """A truncated Excel file (an upload cut short), registered like any arrival."""
    from lakehouse import ops
    from lakehouse.arrival.watcher import parse_key

    key = f"raw/private/tenant_id=nike/{source}/arrival_date=2026-12-18/{name}.xlsx"
    (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
    (tmp_path / key).write_bytes(b"PK\x03\x04 not really a spreadsheet")
    with ops.connect() as pg:
        pg.execute("INSERT INTO ops.file_registry (path, zone, source, arrival_date, size_bytes, etag, format) "
                   "VALUES (%s, 'nike', %s, '2026-12-18', 1, '', 'xlsx')", (key, source))
    return parse_key(key)


def test_an_unreadable_file_is_quarantined_so_its_source_still_builds(registry, tmp_path):
    """A file that can't be read would make every view of its source fail (and with them, signing in).
    The check quarantines it instead: kept in raw/, never read; the source's other files still are."""
    import psycopg

    from lakehouse import drift
    from lakehouse.config import settings

    con = duckdb.connect()
    prepare(con)
    root = str(tmp_path)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as pg:
        good = registry("good")
        assert drift.check_or_quarantine(pg, con, root, good) == []
        broken = _register_broken_xlsx(tmp_path, good.source)
        with pytest.raises(drift.Unreadable) as e:
            drift.check_or_quarantine(pg, con, root, broken)
        assert broken.path in str(e.value)
        assert status(broken.path) == "quarantined"
        assert pg.execute("SELECT by FROM ops.quarantine WHERE path = %s", (broken.path,)).fetchone() == ("platform",)
        readable = pg.execute("SELECT source, zone, format, path, status FROM ops.file_registry "
                              "WHERE source = %s AND status IN ('registered', 'compacted')", (good.source,)).fetchall()
    view = duckdb.connect()
    prepare(view)
    register_bronze_views(view, root, readable)                     # builds: the broken file is left out
    assert view.execute(f"SELECT count(*) FROM bronze_{good.source}").fetchone()[0] == 3


def test_a_storage_error_does_not_quarantine_a_good_file(registry, tmp_path):
    """Not reaching the storage says nothing about the file (DuckDB raises the same IOException for a
    corrupt file and for a storage that is down): the file stays registered and the error is raised."""
    import psycopg

    from lakehouse import drift
    from lakehouse.config import settings

    con = duckdb.connect()
    prepare(con)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as pg:
        f = registry("fine")
        with pytest.raises(duckdb.Error):
            drift.check_or_quarantine(pg, con, str(tmp_path / "storage_that_is_down"), f)
    assert status(f.path) == "registered"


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
        assert status(typed.path) == "registered"
        assert drift.check(pg, con, root, registry("nike_plain")) == []         # adidas's change left nike alone


def test_counts_tell_what_fits_what_silver_recovers_and_what_is_lost(registry, tmp_path):
    """A column sent as text with "N/A", "12" and "13": 2 fit BIGINT as they are, 1 is only rescued."""
    import csv
    import io

    import psycopg

    from lakehouse import drift
    from lakehouse.config import settings

    con = duckdb.connect()
    prepare(con)
    root = str(tmp_path)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as pg:
        drift.check(pg, con, root, registry("base"))
        junk = registry("junk", "type")
        rows = list(csv.DictReader(io.StringIO((tmp_path / registry("plain").path).read_text())))
        for row, value in zip(rows, ["N/A", "12", "13"]):
            row["Impressions"] = value
        buf = io.StringIO()
        writer = csv.DictWriter(buf, rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
        (tmp_path / junk.path).write_text(buf.getvalue())
        drift.check(pg, con, root, junk)
        assert drift.type_changes(pg, junk.path) == [("Impressions", "BIGINT", 3, 2, 2)]


# ---------- rescued data in bronze (no Postgres) ----------

def kpis_files(tmp_path, kinds):
    files = []
    for kind in kinds:
        key = f"raw/private/tenant_id=nike/kpis/arrival_date=2026-12-18/{kind}.csv"
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_bytes(make_file("kpis", "csv", random.Random(5), 3, NOW, "nike", kind))
        files.append(("kpis", "nike", "csv", key, "registered"))
    return files


def test_bronze_keeps_the_type_and_rescues_values_that_do_not_fit(tmp_path):
    """"12,345,678" in a BIGINT column: NULL there, and kept as it came in _rescued_data."""
    files = kpis_files(tmp_path, [None, "type"])
    con = duckdb.connect()
    prepare(con)
    register_bronze_views(con, str(tmp_path), files, rescue={files[1][3]: {"Impressions": "BIGINT"}})
    types = dict(con.execute("SELECT column_name, column_type FROM (DESCRIBE bronze_kpis)").fetchall())
    assert types["Impressions"] == "BIGINT"
    drifted = con.execute("SELECT Impressions, _rescued_data->>'Impressions' FROM bronze_kpis "
                          "WHERE _source_file LIKE '%type.csv'").fetchall()
    assert len(drifted) == 3 and all(n is None and "," in text for n, text in drifted)     # nothing lost
    normal = con.execute("SELECT count(Impressions), count(_rescued_data) FROM bronze_kpis "
                         "WHERE _source_file LIKE '%None.csv'").fetchall()[0]
    assert normal == (3, 0)


def test_values_that_fit_exactly_are_not_rescued(tmp_path):
    """In a text column, "12" fits BIGINT as it is; "12.0" and "abc" would need interpreting (or can't
    be numbers at all), so they are rescued as they came. An empty value stays empty."""
    from lakehouse.bronze import rescued_sql

    path = tmp_path / "x.csv"
    path.write_text("Impressions,n\n12,1\n12.0,2\nabc,3\n,4\n")
    con = duckdb.connect()
    prepare(con)
    rows = con.execute(f"SELECT Impressions, _rescued_data->>'Impressions' "
                       f"FROM ({rescued_sql('csv', str(path), {'Impressions': 'BIGINT'})}) ORDER BY n").fetchall()
    assert rows == [(12, None), (None, "12.0"), (None, "abc"), (None, None)]


def test_rescue_quotes_column_names():
    from lakehouse.bronze import rescued_sql

    sql = rescued_sql("csv", "x.csv", {'a"b': "BIGINT", "c": "STRUCT(x INT)"})   # odd name; non-simple type skipped
    assert '"a""b"' in sql and "STRUCT" not in sql


def test_a_file_with_rescued_values_compacts_into_delta(tmp_path):
    """Its rows fit the Delta table's types, so compaction never stops at a type change."""
    from deltalake import DeltaTable

    from lakehouse.bronze import optimized_uri
    from lakehouse.middleware.compact import write_delta

    files = kpis_files(tmp_path, [None, "type"])
    con = duckdb.connect()
    prepare(con)
    write_delta(con, str(tmp_path), "kpis", "nike", [("csv", files[0][3])])
    write_delta(con, str(tmp_path), "kpis", "nike", [("csv", files[1][3])], rescue={files[1][3]: {"Impressions": "BIGINT"}})
    table = DeltaTable(optimized_uri(str(tmp_path), "nike", "kpis")).to_pyarrow_table()
    assert str(table.schema.field("Impressions").type) == "int64"
    assert table.column("_rescued_data").null_count == 3                  # only the drifted file's rows


@pytest.mark.parametrize("fmt, data", [("xml", b"<rows><row><a>1</a></row"), ("orc", b"not an orc file")])
def test_a_corrupt_xml_or_orc_raises_like_any_unreadable_file(tmp_path, fmt, data):
    """Our own parsers (XML, ORC) fail like DuckDB's readers do, so check_or_quarantine quarantines them."""
    path = tmp_path / f"bad.{fmt}"
    path.write_bytes(data)
    con = duckdb.connect()
    prepare(con)
    with pytest.raises(duckdb.IOException, match="cannot read"):
        file_schema(con, fmt, str(path))


def test_a_file_that_fails_once_is_read_again_not_quarantined(monkeypatch, tmp_path):
    """A storage timeout on the first read (the HEAD still answers) must not quarantine a good file."""
    from types import SimpleNamespace

    from lakehouse import drift

    calls, quarantined = [], []

    def flaky(pg, con, root, f):
        calls.append(1)
        if len(calls) == 1:
            raise duckdb.IOException("timed out")
        return []

    monkeypatch.setattr(drift, "check", flaky)
    monkeypatch.setattr(drift, "_reachable", lambda root, path: True)
    monkeypatch.setattr(drift, "quarantine", lambda pg, path, by: quarantined.append(path))
    assert drift.check_or_quarantine(None, None, str(tmp_path), SimpleNamespace(path="raw/x.csv")) == []
    assert len(calls) == 2 and quarantined == []
