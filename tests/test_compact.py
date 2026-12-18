import random
from datetime import datetime, timezone

import duckdb
from deltalake import DeltaTable

from datagen.generate import make_file
from lakehouse.bronze import optimized_uri, prepare, register_bronze_views
from lakehouse.middleware.compact import write_delta

NOW = datetime(2026, 12, 16, tzinfo=timezone.utc)


def test_compacted_partition_reads_the_same_rows_from_delta(tmp_path):
    root, rng = str(tmp_path), random.Random(3)
    files = []
    for i, fmt in enumerate(["jsonl", "jsonl", "avro", "orc", "xml", "csv", "parquet"]):
        key = f"raw/public/news/arrival_date=2026-12-16/f{i}.{fmt}"
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_bytes(make_file("news", fmt, rng, 3, NOW))
        files.append(("news", "public", fmt, key, "registered"))

    con = duckdb.connect()
    prepare(con)
    register_bronze_views(con, root, files)
    before = con.execute("SELECT count(*), count(DISTINCT _source_file) FROM bronze_news").fetchall()[0]

    # compact the first 6 files, every format but parquet, which stays raw
    version = write_delta(con, root, "news", "public", [(f, k) for _, _, f, k, _ in files[:6]])
    after_files = [(s, z, f, k, "compacted" if i < 6 else st) for i, (s, z, f, k, st) in enumerate(files)]

    con2 = duckdb.connect()
    prepare(con2)
    register_bronze_views(con2, root, after_files)
    after = con2.execute("SELECT count(*), count(DISTINCT _source_file) FROM bronze_news").fetchall()[0]

    assert version == 0
    assert after == before                                   # same rows, same source files
    delta = DeltaTable(optimized_uri(root, "public", "news"))
    assert len(delta.file_uris()) < 6                        # 6 small files became fewer, bigger ones


def test_delta_rows_not_yet_marked_compacted_are_not_read_twice(tmp_path):
    """Between the Delta commit and the registry update, files are in both places: read once."""
    root, rng = str(tmp_path), random.Random(4)
    key = "raw/public/news/arrival_date=2026-12-16/a.jsonl"
    (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
    (tmp_path / key).write_bytes(make_file("news", "jsonl", rng, 3, NOW))
    con = duckdb.connect()
    prepare(con)
    write_delta(con, root, "news", "public", [("jsonl", key)])   # committed, registry not updated yet

    register_bronze_views(con, root, [("news", "public", "jsonl", key, "registered")])
    raw_rows = con.execute("SELECT count(*) FROM bronze_news").fetchall()[0][0]
    assert raw_rows == len((tmp_path / key).read_text().splitlines())


class FakePg:
    """Just enough of a psycopg connection for optimize and vacuum (locks are no-ops; `leased` versions)."""
    def __init__(self, leased=()):
        self.versions, self.leased = {}, list(leased)

    def transaction(self):
        import contextlib
        return contextlib.nullcontext()

    def execute(self, sql, params=()):
        if "ops.delta_tables" in sql:
            source, zone, version = params
            self.versions[(source, zone)] = version
        rows = [(v,) for v in self.leased] if "SELECT DISTINCT version" in sql else []
        return type("Cur", (), {"fetchall": lambda _: rows})()


def test_optimize_rewrites_a_partition_into_one_file_with_the_same_rows(tmp_path):
    from lakehouse.middleware.compact import optimize, vacuum

    root, rng = str(tmp_path), random.Random(5)
    con = duckdb.connect()
    prepare(con)
    files = []
    for i in range(4):                                      # 4 compactions -> 4 Delta files in one partition
        key = f"raw/public/news/arrival_date=2026-12-16/f{i}.jsonl"
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_bytes(make_file("news", "jsonl", rng, 3, NOW))
        write_delta(con, root, "news", "public", [("jsonl", key)])
        files.append(("news", "public", "jsonl", key, "compacted"))
    uri = optimized_uri(root, "public", "news")
    assert len(DeltaTable(uri).file_uris()) == 4
    register_bronze_views(con, root, files)
    before = con.execute("SELECT count(*), count(DISTINCT _source_file) FROM bronze_news").fetchall()[0]

    pg = FakePg()
    removed, added, version = optimize(pg, root, "news", "public", NOW.date())
    assert (removed, added) == (4, 1)
    assert pg.versions[("news", "public")] == version
    assert len(DeltaTable(uri).file_uris()) == 1

    assert vacuum(FakePg(), root, "news", "public", 0) == 4   # the 4 old files are no longer used
    con2 = duckdb.connect()
    prepare(con2)
    register_bronze_views(con2, root, files)
    assert con2.execute("SELECT count(*), count(DISTINCT _source_file) FROM bronze_news").fetchall()[0] == before


def test_vacuum_keeps_the_files_of_a_leased_version(tmp_path):
    """A reader still on the version before optimize: vacuum leaves its files, so its query still works."""
    from lakehouse.middleware.compact import optimize, vacuum

    root, rng = str(tmp_path), random.Random(6)
    con = duckdb.connect()
    prepare(con)
    for i in range(3):
        key = f"raw/public/news/arrival_date=2026-12-16/f{i}.jsonl"
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_bytes(make_file("news", "jsonl", rng, 3, NOW))
        write_delta(con, root, "news", "public", [("jsonl", key)])
    uri = optimized_uri(root, "public", "news")
    before = DeltaTable(uri).version()
    old_files = DeltaTable(uri, version=before).file_uris()
    optimize(FakePg(), root, "news", "public", NOW.date())

    assert vacuum(FakePg(leased=[before]), root, "news", "public", 0) == 0   # leased: kept
    assert con.execute(f"SELECT count(*) FROM read_parquet({old_files})").fetchall()[0][0] > 0
    assert vacuum(FakePg(), root, "news", "public", 0) == 3                  # lease gone: deleted
    assert vacuum(FakePg(leased=[before]), root, "news", "public", 0, use_leases=False) == 0   # nothing left


def test_a_view_reads_the_delta_version_it_was_given(tmp_path):
    """bronze reads the version recorded with the registry (and leased), not whatever is newest."""
    from lakehouse.middleware.compact import optimize

    root, rng = str(tmp_path), random.Random(8)
    con = duckdb.connect()
    prepare(con)
    files = []
    for i in range(2):
        key = f"raw/public/news/arrival_date=2026-12-16/f{i}.jsonl"
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_bytes(make_file("news", "jsonl", rng, 3, NOW))
        files.append(("news", "public", "jsonl", key, "compacted"))
        version = write_delta(con, root, "news", "public", [("jsonl", key)])
    optimize(FakePg(), root, "news", "public", NOW.date())
    register_bronze_views(con, root, files, delta_versions={("news", "public"): version})
    sql = con.execute("SELECT sql FROM duckdb_views() WHERE view_name = 'bronze_news'").fetchall()[0][0]
    assert sql.count(".parquet") == 2                      # the 2 files of that version, not the optimized one
