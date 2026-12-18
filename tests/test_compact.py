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
    for i, fmt in enumerate(["jsonl"] * 5 + ["csv", "parquet"]):
        key = f"raw/public/news/arrival_date=2026-12-16/f{i}.{fmt}"
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_bytes(make_file("news", fmt, rng, 3, NOW))
        files.append(("news", "public", fmt, key, "registered"))

    con = duckdb.connect()
    prepare(con)
    register_bronze_views(con, root, files)
    before = con.execute("SELECT count(*), count(DISTINCT _source_file) FROM bronze_news").fetchall()[0]

    # compact the first 6 files; the parquet one stays raw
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
    """Just enough of a psycopg connection for record_version."""
    def __init__(self):
        self.versions = {}

    def transaction(self):
        import contextlib
        return contextlib.nullcontext()

    def execute(self, sql, params):
        source, zone, version = params
        self.versions[(source, zone)] = version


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

    assert vacuum(root, "news", "public", 0) == 4           # the 4 old files are no longer used
    con2 = duckdb.connect()
    prepare(con2)
    register_bronze_views(con2, root, files)
    assert con2.execute("SELECT count(*), count(DISTINCT _source_file) FROM bronze_news").fetchall()[0] == before
