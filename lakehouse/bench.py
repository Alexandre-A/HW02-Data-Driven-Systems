"""Benchmarks (`lake bench run`, `lake bench report`): numbers for the report, through the real code paths.

  E1 small_files   the same 30k rows in 100 .. 10k files: query cost follows the number of files
  E2 formats       each format from S3 (range requests vs whole-file reads) and from local disk
  E3 raw_vs_delta  3k files raw -> compacted into Delta in batches -> optimized; when compaction pays off
  E4 consistency   4 readers + 1 uploader + compact/optimize/vacuum (retention 0) in a loop, with and without leases
  E5 arrival       upload -> registered -> visible in an open session, through the RustFS webhook and the watcher
  E6 policy        a queried (hot) and an unqueried (cold) partition; the middleware off, then on
  E7 drift         a scripted series of schema changes: what is detected, what is rescued, compaction, quarantine
  E8 layers        the same rows through bronze, silver and gold, raw and optimized: what each layer adds
  E10 isolation    two tenants through the access layer: what isolation costs, and probes that try to break it
  E11 matching     rename suggestions on a labelled set of schema changes: precision and recall, threshold sweep
  E12 concurrency  1..16 users with open sessions querying gold at once: latency and throughput, threads per session
  E13 row_scale    E1 turned around: 100 files, 30k .. 3M rows, raw and optimized: volume vs number of files

Method. Every query is timed like `lake query`: view (re)build + query, on a fresh DuckDB connection
(no client cache carried over), REPEAT times; we report medians and the interquartile range. Every
result is checked (row counts against what was generated): a wrong result fails the scenario instead
of becoming a data point. Data is synthetic and seeded, so runs are repeatable.

Isolation. Benchmark data lives in sources named bench_<run>_<name>, which the real middleware skips
(monitor.partitions). Bulk files go under bench/raw/... (not raw/, so RustFS sends no webhook event per
file) and are registered in bulk; only E5 uploads into raw/ and goes through the watcher. Everything a
run creates is deleted at the end, unless --keep. Results: bench/results/<timestamp>-<run>.csv.
"""
import csv
import io
import os
import platform
import random
import statistics
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

from lakehouse import bronze, leases, ops, storage
from lakehouse.config import settings

RESULTS = Path("bench/results")
ROOT = f"s3://{settings.bucket}"
SCENARIOS = ["small_files", "formats", "raw_vs_delta", "consistency", "arrival", "policy", "drift", "layers", "isolation", "matching", "concurrency", "row_scale"]
COUNT = "SELECT count(*) FROM {v}"
GROUP = "SELECT article, sum(views) FROM {v} WHERE views > 1000 GROUP BY 1 ORDER BY 1"


# ---------- output ----------

class Out:
    """One CSV row per measurement: run, scenario, variant, step, rep, metric, value, unit, note."""
    FIELDS = ["run", "scenario", "variant", "step", "rep", "metric", "value", "unit", "note"]

    def __init__(self, run: str):
        RESULTS.mkdir(parents=True, exist_ok=True)
        self.path = RESULTS / f"{datetime.now():%Y%m%d-%H%M%S}-{run}.csv"
        self.file = open(self.path, "w", newline="")
        self.csv = csv.DictWriter(self.file, self.FIELDS)
        self.csv.writeheader()
        self.run, self.scenario, self.lock, self.t0 = run, "", threading.Lock(), time.perf_counter()

    def __call__(self, metric, value, unit="", variant="", step="", rep="", note=""):
        with self.lock:
            self.csv.writerow({"run": self.run, "scenario": self.scenario, "variant": variant, "step": step,
                               "rep": rep, "metric": metric, "value": value, "unit": unit, "note": note})
            self.file.flush()

    def say(self, text: str) -> None:
        print(f"[{time.perf_counter() - self.t0:5.0f}s] {self.scenario:<12} {text}", flush=True)


# ---------- data in and out ----------

_local = threading.local()


def _s3():
    """A boto3 client per thread, retrying (a busy local RustFS sometimes drops a connection)."""
    if not hasattr(_local, "s3"):
        import boto3
        from botocore.config import Config

        _local.s3 = boto3.client("s3", endpoint_url=settings.s3_endpoint, aws_access_key_id=settings.s3_access_key,
                                 aws_secret_access_key=settings.s3_secret_key, region_name="us-east-1",
                                 config=Config(retries={"max_attempts": 10, "mode": "adaptive"}, max_pool_connections=64))
    return _local.s3


def upload(items: list[tuple[str, bytes]], workers: int = 64) -> float:
    """PUT every (key, bytes) in parallel. Returns seconds."""
    start = time.perf_counter()
    with ThreadPoolExecutor(workers) as pool:
        list(pool.map(lambda kv: _s3().put_object(Bucket=settings.bucket, Key=kv[0], Body=kv[1]), items))
    return time.perf_counter() - start


def register(items: list[tuple[str, bytes]], source: str, fmt: str, day: date) -> None:
    """Register files in bulk, with the columns the watcher writes."""
    with ops.connect() as pg, pg.cursor() as cur:
        with cur.copy("COPY ops.file_registry (path, zone, source, arrival_date, size_bytes, etag, format) FROM STDIN") as cp:
            for key, data in items:
                cp.write_row((key, "public", source, day, len(data), "", fmt))


def files(source: str, fmt: str, batches: list[list[dict]], day: date, start: int = 0) -> list[tuple[str, bytes]]:
    """(key, bytes) of one file per list of rows, under bench/raw/ (no webhook event)."""
    from datagen.generate import FORMATS

    return [(f"bench/raw/public/{source}/arrival_date={day}/f{start + i:06d}.{fmt}", FORMATS[fmt](r))
            for i, r in enumerate(batches)]


def rows(kind: str, n_files: int, per_file: int, seed: int) -> list[list[dict]]:
    from datagen.generate import SOURCES

    rng, now = random.Random(seed), datetime(2026, 12, 18, 12, tzinfo=timezone.utc)
    return [SOURCES[kind](rng, per_file, now, "nike") for _ in range(n_files)]


def land(source: str, fmt: str, batches: list[list[dict]], day: date | None = None) -> tuple[list, float]:
    """Upload and register files. Returns (items, upload seconds)."""
    day = day or date.today()
    items = files(source, fmt, batches, day)
    secs = upload(items)
    register(items, source, fmt, day)
    return items, secs


def close(con) -> None:
    with ops.connect() as pg:
        leases.release(pg, leases.holder(con))
    con.close()


def measure(source: str, sql: str, con=None) -> tuple[float, float, list]:
    """Like `lake query`: refresh the source's view, then run the query. Returns (views ms, query ms,
    result). A fresh connection unless `con` is given."""
    own = con is None
    con = con or bronze.duck()
    start = time.perf_counter()
    bronze.refresh(con, [source])
    views = time.perf_counter()
    result = con.execute(sql.format(v=f"bronze_{source}")).fetchall()
    done = time.perf_counter()
    if own:
        close(con)
    return (views - start) * 1000, (done - views) * 1000, result


def timed_queries(out, source: str, expected: int, variant: str, step, repeat: int) -> dict:
    """count(*) and a group-by, `repeat` times each on a fresh connection; checks the count.
    Returns {query: median total ms}."""
    totals = {}
    for name, sql in (("count", COUNT), ("group_by", GROUP)):
        runs = []
        for rep in range(repeat):
            views_ms, query_ms, result = measure(source, sql)
            if name == "count" and result[0][0] != expected:
                raise AssertionError(f"{source}: count {result[0][0]} != {expected}")
            out(f"{name}_views_ms", round(views_ms, 1), "ms", variant, step, rep)
            out(f"{name}_query_ms", round(query_ms, 1), "ms", variant, step, rep)
            out(f"{name}_total_ms", round(views_ms + query_ms, 1), "ms", variant, step, rep)
            runs.append(views_ms + query_ms)
        totals[name] = statistics.median(runs)
    return totals


def view_sql_chars(source: str) -> int:
    con = bronze.duck()
    bronze.refresh(con, [source])
    n = con.execute("SELECT length(sql) FROM duckdb_views() WHERE view_name = ?", [f"bronze_{source}"]).fetchall()[0][0]
    close(con)
    return n


def cleanup(sources: list[str]) -> float:
    """Delete everything of these sources: objects (bench/raw, raw, optimized) and ops rows. Returns seconds."""
    start = time.perf_counter()
    keys = [obj["Key"] for s in sources
            for prefix in (f"bench/raw/public/{s}/", f"raw/public/{s}/", f"optimized/public/{s}/")
            for obj in storage.list_objects(prefix)]
    batches = [keys[i:i + 1000] for i in range(0, len(keys), 1000)]
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(lambda b: _s3().delete_objects(
            Bucket=settings.bucket, Delete={"Objects": [{"Key": k} for k in b], "Quiet": True}), batches))
    with ops.connect() as pg:
        for table in ("file_registry", "delta_tables", "delta_leases", "schemas"):
            pg.execute(f"DELETE FROM ops.{table} WHERE source = ANY(%s)", (sources,))
        pg.execute("DELETE FROM ops.query_log WHERE sources && %s::text[]", (sources,))
    return time.perf_counter() - start


def clean_all() -> int:
    """Leftovers of any benchmark run (a crash or --keep). Returns how many sources."""
    with ops.connect() as pg:
        sources = {r[0] for r in pg.execute(
            "SELECT source FROM ops.file_registry WHERE source LIKE 'bench\\_%' "
            "UNION SELECT source FROM ops.delta_tables WHERE source LIKE 'bench\\_%'").fetchall()}
    sources |= {o["Key"].split("/")[3] for o in storage.list_objects("bench/raw/public/")}
    sources |= {o["Key"].split("/")[2] for p in ("raw/public/bench_", "optimized/public/bench_")
                for o in storage.list_objects(p)}
    if sources:
        cleanup(sorted(sources))
    return len(sources)


# ---------- E1 ----------

def small_files(out, run, quick):
    """The same 30k rows (pageviews, jsonl) in more and more files."""
    total_rows, repeat = 30_000, 3 if quick else 5
    for n in ([100, 1000] if quick else [100, 300, 1000, 3000, 10_000]):
        source = f"bench_{run}_small_{n}"
        items, secs = land(source, "jsonl", rows("pageviews", n, total_rows // n, seed=n))
        out("upload_files_per_s", round(n / secs), "files/s", "", n)
        out("bytes", sum(len(d) for _, d in items), "B", "", n)
        out("view_sql_chars", view_sql_chars(source), "chars", "", n)
        t = timed_queries(out, source, total_rows // n * n, "raw", n, repeat)
        out.say(f"{n:>6} files: count {t['count']:,.0f} ms, group-by {t['group_by']:,.0f} ms (median of {repeat})")
        cleanup([source])


# ---------- E2 ----------

def formats(out, run, quick):
    """Each format, the same kind of rows: from S3 with range requests, from S3 with one GET per file
    (S3_WHOLE_FILES), and from local disk (no object storage at all). Per-file cost, and the drift check
    cost per file. The query reads every value (sum of lengths), so no reader can skip the work."""
    from lakehouse import drift
    from lakehouse.arrival.watcher import RawFile

    plan = [("jsonl", "news", 20, 300), ("csv", "news", 20, 300), ("parquet", "news", 20, 300),
            ("pdf", "contracts", 3, 100), ("xlsx", "news", 20, 6)]    # Excel over S3 range requests: ~3 s a file
    repeat, tmp = 3, Path(tempfile.mkdtemp(prefix="bench-local-"))
    for fmt, kind, per_file, n in plan:
        n = max(3, n // 3) if quick else n
        source, day = f"bench_{run}_fmt_{fmt}", date.today()
        data = rows(kind, n, per_file, seed=7)
        items, _ = land(source, fmt, data, day)
        expected = n if fmt == "pdf" else sum(len(r) for r in data)       # a PDF is one row: its text
        column = "text" if fmt == "pdf" else "title"
        sql = f"SELECT count(*), sum(length({column})) FROM {{v}}"
        for key, blob in items:                                     # the same files on local disk
            (tmp / key).parent.mkdir(parents=True, exist_ok=True)
            (tmp / key).write_bytes(blob)
        files_ = [(source, "public", fmt, key, "registered") for key, _ in items]
        for variant in ("s3_range", "s3_whole", "local"):
            runs = []
            for rep in range(repeat):
                con = bronze.duck()
                con.execute(f"SET force_download = {'false' if variant == 's3_range' else 'true'}")
                start = time.perf_counter()
                if variant == "local":
                    bronze.register_bronze_views(con, str(tmp), files_)
                else:
                    bronze.refresh(con, [source])
                result = con.execute(sql.format(v=f"bronze_{source}")).fetchall()[0]
                ms = (time.perf_counter() - start) * 1000
                close(con)
                if result[0] != expected:
                    raise AssertionError(f"{fmt}/{variant}: count {result[0]} != {expected}")
                out("total_ms", round(ms, 1), "ms", f"{fmt}:{variant}", n, rep)
                runs.append(ms)
            out("ms_per_file", round(statistics.median(runs) / n, 3), "ms", f"{fmt}:{variant}", n)
        con = bronze.duck()
        with ops.connect() as pg:
            for i, (key, _) in enumerate(items[:10]):
                start = time.perf_counter()
                drift.check(pg, con, ROOT, RawFile(key, "public", source, day, fmt))
                out("drift_check_ms", round((time.perf_counter() - start) * 1000, 1), "ms", fmt, n, i)
        close(con)
        per = {v: statistics.median(_per_file(out, fmt, v)) for v in ("s3_range", "s3_whole", "local")}
        out.say(f"{fmt:<8} {n:>3} files, ms/file: S3 range {per['s3_range']:,.1f} · S3 whole {per['s3_whole']:,.1f} · "
                f"local {per['local']:,.2f}")
        cleanup([source])


def _per_file(out, fmt, variant):
    """The ms_per_file just written (read back from the open CSV)."""
    out.file.flush()
    with open(out.path) as f:
        return [float(r["value"]) for r in csv.DictReader(f)
                if r["scenario"] == "formats" and r["metric"] == "ms_per_file" and r["variant"] == f"{fmt}:{variant}"]


# ---------- E3 ----------

def raw_vs_delta(out, run, quick):
    """One partition raw, then compacted into Delta in batches (many Delta files), then optimized (one)."""
    from deltalake import DeltaTable

    from lakehouse.middleware import compact

    n, batches, repeat = (1000, 4, 3) if quick else (3000, 6, 5)
    source, day = f"bench_{run}_rvd", date.today()
    land(source, "jsonl", rows("pageviews", n, 10, seed=3), day)
    expected, uri = n * 10, bronze.optimized_uri(ROOT, "public", source)

    def delta_files():
        return len(DeltaTable(uri, storage_options=storage.delta_options()).file_uris())

    raw = timed_queries(out, source, expected, "raw", n, repeat)
    out.say(f"raw        {n} files: count {raw['count']:,.0f} ms")
    con, compact_ms = bronze.duck(), 0.0
    for b in range(batches):
        start = time.perf_counter()
        with ops.connect() as pg:
            compact.compact(con, pg, ROOT, source, "public", day, storage.delta_options(), max_files=n // batches)
        ms = (time.perf_counter() - start) * 1000
        compact_ms += ms
        out("compact_ms", round(ms, 1), "ms", "batch", n // batches, b)
    close(con)
    out("compact_files_per_s", round(n / (compact_ms / 1000)), "files/s", "", n)
    out("delta_files", delta_files(), "files", "compacted", n)
    compacted = timed_queries(out, source, expected, "compacted", n, repeat)
    out.say(f"compacted  {batches} Delta files: count {compacted['count']:,.0f} ms (compaction {compact_ms:,.0f} ms)")

    start = time.perf_counter()
    with ops.connect() as pg:
        compact.optimize(pg, ROOT, source, "public", day, storage.delta_options())
    optimize_ms = (time.perf_counter() - start) * 1000
    out("optimize_ms", round(optimize_ms, 1), "ms", "", n)
    out("delta_files", delta_files(), "files", "optimized", n)
    optimized = timed_queries(out, source, expected, "optimized", n, repeat)
    out.say(f"optimized  1 Delta file: count {optimized['count']:,.0f} ms (optimize {optimize_ms:,.0f} ms)")
    for name in ("count", "group_by"):
        saved = raw[name] - optimized[name]
        if saved > 0:
            out("break_even_queries", round((compact_ms + optimize_ms) / saved, 1), "queries", name, n,
                note="(compaction + optimize ms) / (raw - optimized ms per query)")
    cleanup([source])


# ---------- E4 ----------

def consistency(out, run, quick):
    """Readers keep querying while files arrive and the table is compacted, optimized and vacuumed with
    retention 0, in a tight loop. Readers keep their views like an open `lake shell` (rebuilt only when
    the registry or the Delta version changed). A result is valid only if it is a state some commit
    produced: every file has 10 rows, so the count is a multiple of 10, and it never goes down for a
    reader. Two kinds of reader: two refresh before every query, two keep a version for 2 s (like a
    dashboard or a long query). Run with leases (the system as it is) and without (vacuum ignores them).
    Errors are split into missing files (vacuum deleted what a query read) and anything else."""
    from lakehouse.middleware import compact

    seconds = 20 if quick else 45
    for mode in ("leases", "no_leases"):
        source, day = f"bench_{run}_cons_{mode.replace('_', '')}", date.today()
        seed_items, _ = land(source, "jsonl", rows("pageviews", 500, 10, seed=4), day)
        con_m = bronze.duck()
        with ops.connect() as pg:
            compact.compact(con_m, pg, ROOT, source, "public", day, storage.delta_options())
        stop, t0, uploaded = threading.Event(), time.perf_counter(), [len(seed_items)]

        def reader(i):
            # readers 0-1 refresh before every query (`lake shell`, a Person 2 session); readers 2-3 keep
            # the version they read for 2 s (a dashboard, or a long query), which is what leases are for
            con, built, last, refreshed = bronze.duck(), {}, 0, 0.0
            kind = "per_query" if i < 2 else "held_2s"
            while not stop.is_set():
                start = time.perf_counter()
                try:
                    if kind == "per_query" or start - refreshed >= 2:
                        built, refreshed = bronze.refresh(con, [source], built), start
                    n = con.execute(f"SELECT count(*) FROM bronze_{source}").fetchall()[0][0]
                    note = "ok" if n % 10 == 0 and n >= last else f"invalid: count {n} after {last}"
                    last = max(last, n)
                except Exception as e:
                    msg = " ".join(str(e).split())
                    # a GET that fails on a Delta data file here means vacuum deleted it under the query
                    gone = any(k in msg for k in ("404", "Not Found", "No files found", "NoSuchKey")) or \
                        ("HTTP GET error" in msg and "/optimized/" in msg)
                    note = ("error[missing]: " if gone else "error[other]: ") + msg[:300]
                out("query", round((time.perf_counter() - start) * 1000, 1), "ms", mode, round(start - t0, 2), kind, note)
                time.sleep(0.05)
            close(con)

        def uploader():
            i = len(seed_items)
            while not stop.is_set():
                item = files(source, "jsonl", rows("pageviews", 1, 10, seed=i), day, start=i)
                upload(item, workers=1)
                register(item, source, "jsonl", day)
                i, uploaded[0] = i + 1, i + 1
                time.sleep(0.5)

        def maintainer():
            while not stop.is_set():
                with ops.connect() as pg:
                    compact.compact(con_m, pg, ROOT, source, "public", day, storage.delta_options())
                with ops.connect() as pg:
                    compact.optimize(pg, ROOT, source, "public", day, storage.delta_options())
                with ops.connect() as pg:
                    n = compact.vacuum(pg, ROOT, source, "public", 0, storage.delta_options(), use_leases=mode == "leases")
                out("vacuum_deleted", n, "files", mode, round(time.perf_counter() - t0, 2))
                time.sleep(0.2)

        threads = ([threading.Thread(target=reader, args=(i,)) for i in range(4)]
                   + [threading.Thread(target=uploader), threading.Thread(target=maintainer)])
        for t in threads:
            t.start()
        time.sleep(seconds)
        stop.set()
        for t in threads:
            t.join()
        close(con_m)
        final = measure(source, COUNT)[2][0][0]
        out("final_count_ok", int(final == uploaded[0] * 10), "bool", mode, note=f"{final} rows, {uploaded[0]} files")
        out.say(f"{mode:<10} {seconds}s: final count {'ok' if final == uploaded[0] * 10 else 'WRONG'}")
        cleanup([source])


# ---------- E5 ----------

def arrival(out, run, quick):
    """Files uploaded into raw/ at a fixed rate: how long until registered (RustFS webhook -> watcher,
    with its drift check) and until visible in a query of an open session. Needs `lake watch` running."""
    from datagen.generate import FORMATS

    n, rate = (50, 10) if quick else (200, 20)
    source, day = f"bench_{run}_arrival", date.today()

    def key(i):
        return f"raw/public/{source}/arrival_date={day}/f{i:06d}.jsonl"

    data = [FORMATS["jsonl"](r) for r in rows("pageviews", n + 1, 10, seed=5)]
    _s3().put_object(Bucket=settings.bucket, Key=key(n), Body=data[n])          # probe: is a watcher listening?
    deadline = time.perf_counter() + 10
    while time.perf_counter() < deadline:
        with ops.connect() as pg:
            if pg.execute("SELECT 1 FROM ops.file_registry WHERE path = %s", (key(n),)).fetchone():
                break
        time.sleep(0.1)
    else:
        out("skipped", 1, note="no watcher registered a probe file within 10 s: start ./run.sh and run again")
        out.say("skipped: no watcher (start ./run.sh)")
        cleanup([source])
        return

    uploaded, registered, visible = {}, {}, {}
    done = threading.Event()
    start = time.perf_counter()

    def poller():
        con, built, seen = bronze.duck(), {}, 0
        while not (done.is_set() and len(visible) >= n + 1) and time.perf_counter() - start < n / rate + 60:
            with ops.connect() as pg:
                found = {r[0] for r in pg.execute("SELECT path FROM ops.file_registry WHERE source = %s",
                                                  (source,)).fetchall()}
            now = time.perf_counter()
            for k in found:
                registered.setdefault(k, now)
            if len(found) > seen:
                built = bronze.refresh(con, [source], built)
                con.execute(f"SELECT count(*) FROM bronze_{source}").fetchall()
                now = time.perf_counter()
                for k in found:
                    visible.setdefault(k, now)
                seen = len(found)
            time.sleep(0.05)
        close(con)

    thread = threading.Thread(target=poller)
    thread.start()
    for i in range(n):
        time.sleep(max(0.0, start + i / rate - time.perf_counter()))
        _s3().put_object(Bucket=settings.bucket, Key=key(i), Body=data[i])
        uploaded[key(i)] = time.perf_counter()
    done.set()
    thread.join()
    for k, t in uploaded.items():
        if k in registered:
            out("registered_ms", round((registered[k] - t) * 1000, 1), "ms", f"{rate}/s", n)
        if k in visible:
            out("visible_ms", round((visible[k] - t) * 1000, 1), "ms", f"{rate}/s", n)
    lag = sorted(registered[k] - t for k, t in uploaded.items() if k in registered)
    out("missing", n - len(lag), "files", f"{rate}/s", n)
    if lag:
        out.say(f"{n} files at {rate}/s: registered in median {statistics.median(lag) * 1000:,.0f} ms, "
                f"max {lag[-1] * 1000:,.0f} ms; {n - len(lag)} missing")
    cleanup([source])


# ---------- E6 ----------

def policy(out, run, quick):
    """A hot partition (queried every 2 s from an open session) and a cold one (never queried), same size.
    The middleware is off for the first third, then on: the real policy.decide and compact, with
    thresholds lowered for a short run. Expected: hot compacted and fast, cold left alone."""
    from lakehouse.middleware import compact, monitor
    from lakehouse.middleware import policy as rules

    n, seconds = (500, 45) if quick else (1500, 90)
    hot, cold, day = f"bench_{run}_hot", f"bench_{run}_cold", date.today()
    for source, seed in ((hot, 1), (cold, 2)):
        land(source, "jsonl", rows("pageviews", n, 5, seed=seed), day)
    cfg = SimpleNamespace(compact_min_queries=3, compact_min_p95_ms=100, compact_min_files=n // 3,
                          compact_max_avg_kb=1024, compact_quiet_min=0, compact_window_min=2)
    for k, v in vars(cfg).items():
        out("threshold", v, "", k)

    stop, t0, on_at = threading.Event(), time.perf_counter(), seconds / 3

    def reader():
        con, built = bronze.duck(), {}
        while not stop.is_set():
            start = time.perf_counter()
            built = bronze.refresh(con, [hot], built)
            con.execute(f"SELECT count(*) FROM bronze_{hot}").fetchall()
            ms = (time.perf_counter() - start) * 1000
            monitor.log_query(f"SELECT count(*) FROM bronze_{hot}", ms, True)
            out("hot_query_ms", round(ms, 1), "ms", "", round(start - t0, 2))
            time.sleep(2)
        close(con)

    thread = threading.Thread(target=reader)
    thread.start()
    con, said = bronze.duck(), set()
    while time.perf_counter() - t0 < seconds:
        if time.perf_counter() - t0 >= on_at:
            now = time.perf_counter() - t0
            for d in rules.decide(monitor.partitions([hot, cold]), monitor.latency(cfg.compact_window_min), cfg,
                                  datetime.now(timezone.utc)):
                name = "hot" if d.source == hot else "cold"
                if name not in said:
                    out("decision", int(d.compact), "", name, round(now, 2), note=d.why)
                    said.add(name)
                if d.compact:
                    start = time.perf_counter()
                    with ops.connect() as pg:
                        compact.compact(con, pg, ROOT, d.source, d.zone, d.day, storage.delta_options())
                    out("compacted", round((time.perf_counter() - start) * 1000), "ms", name, round(start - t0, 2), note=d.why)
                    out.say(f"compacted {name} at {start - t0:.0f}s: {d.why}")
        time.sleep(3)
    stop.set()
    thread.join()
    close(con)
    out("middleware_on_at_s", round(on_at, 1), "s")
    for source, name in ((hot, "hot"), (cold, "cold")):
        views_ms, query_ms, _ = measure(source, COUNT)
        with ops.connect() as pg:
            raw = pg.execute("SELECT count(*) FROM ops.file_registry WHERE source = %s AND status = 'registered'",
                             (source,)).fetchone()[0]
        out("final_count_ms", round(views_ms + query_ms, 1), "ms", name)
        out("raw_files_left", raw, "files", name)
        out.say(f"{name}: {raw} raw files left, count {views_ms + query_ms:,.0f} ms")
    cleanup([hot, cold])


# ---------- E7 ----------

def drift(out, run, quick):
    """A scripted series of files of one source, each bringing one schema change. For each: what the
    detector saw, that the file went straight in (no decision needed), the counts of a type change (values
    that fit as they are / silver recovers), and that bronze shows every row and rescues the right number
    of values. Then the partition is compacted (a type change must not block it) and one file quarantined."""
    from datagen.generate import FORMATS, drift as change
    from lakehouse import drift as detector
    from lakehouse.arrival.watcher import RawFile
    from lakehouse.middleware import compact

    source, day = f"bench_{run}_drift", date.today()
    base = rows("kpis", 8, 10, seed=9)

    def junk(batch):                                   # Impressions as text, 2 of 10 not numbers at all
        out_rows = change(batch, "type")
        for r in out_rows[:2]:
            r["Impressions"] = "N/A"
        return out_rows

    script = [  # (file, rows, expected change kinds, expected counts (values, fit, silver recovers))
        ("base", base[0], set(), None),
        ("same", base[1], set(), None),
        ("add_column", change(base[2], "add"), {"added"}, None),
        ("back_to_base", base[3], {"removed"}, None),
        ("numbers_as_text", change(base[4], "type"), {"type"}, (10, 0, 10)),
        ("text_with_junk", junk(base[5]), {"type"}, (10, 0, 8)),
        ("base_again", base[6], set(), None),
    ]
    def counts_now():
        """(rows, rescued values) in bronze now; no file rescued anything yet: no _rescued_data column."""
        c = bronze.duck()
        bronze.refresh(c, [source])
        has = "_rescued_data" in {r[0] for r in c.execute(f"DESCRIBE bronze_{source}").fetchall()}
        got = c.execute(f"SELECT count(*), {'count(_rescued_data)' if has else '0'} FROM bronze_{source}").fetchone()
        close(c)
        return got

    con, visible, rescued, correct, keys = bronze.duck(), 0, 0, 0, {}
    with ops.connect() as pg:
        pg.autocommit = True
        for i, (name, batch, kinds, expected) in enumerate(script):
            key = f"bench/raw/public/{source}/arrival_date={day}/{i:02d}_{name}.csv"
            keys[name] = key
            blob = FORMATS["csv"](batch)
            _s3().put_object(Bucket=settings.bucket, Key=key, Body=blob)
            register([(key, blob)], source, "csv", day)
            start = time.perf_counter()
            changes = detector.check(pg, con, ROOT, RawFile(key, "public", source, day, "csv"))
            ms = (time.perf_counter() - start) * 1000
            status = pg.execute("SELECT status FROM ops.file_registry WHERE path = %s", (key,)).fetchone()[0]
            got = next(((t, f, r) for _, _, t, f, r in detector.type_changes(pg, key)), None)
            ok = {c[0] for c in changes} == kinds and status == "registered" and got == expected
            correct += ok
            visible += len(batch)
            rescued += (got[0] - got[1]) if got else 0
            n, r = counts_now()
            out("decision_ok", int(ok), "bool", name, i, note=f"changes {sorted(c[0] for c in changes)}, {status}"
                + (f", {got[0]} values: {got[1]} fit, {got[0] - got[1]} rescued, silver recovers {got[2]}" if got else ""))
            out("check_ms", round(ms, 1), "ms", name, i)
            out("bronze_rows_ok", int(n == visible and r == rescued), "bool", name, i,
                note=f"{n} rows ({visible} expected), {r} rescued ({rescued} expected)")
        out.say(f"{correct}/{len(script)} files as expected, none waiting for a decision")

        with ops.connect() as pgc:                                       # a type change must not block compaction
            files, _ = compact.compact(con, pgc, ROOT, source, "public", day, storage.delta_options())
        n, r = counts_now()
        out("compacted_rows_ok", int(n == visible and r == rescued), "bool",
            note=f"{files} files compacted; {n} rows, {r} rescued after compaction")
        detector.reject(pg, keys["text_with_junk"].rsplit("/", 1)[-1], "bench")
        n = measure(source, COUNT)[2][0][0]
        out("quarantine_rows_ok", int(n == visible - 10), "bool", note=f"{n} rows after quarantining one file")
    close(con)
    out.say(f"compaction with rescued values: {'ok' if r == rescued else 'WRONG'}; quarantine: "
            f"{'ok' if n == visible - 10 else 'WRONG'}")
    cleanup([source])


# ---------- E8 ----------

# layer -> (count query, group-by query); {b} is the bench source's bronze view
LAYER_QUERIES = {
    "bronze": ("SELECT count(*) FROM {b}", "SELECT article, sum(views) FROM {b} GROUP BY 1 ORDER BY 1"),
    "silver": ("SELECT count(*) FROM silver_pageviews",
               "SELECT figure_id, sum(views) FROM silver_pageviews GROUP BY 1 ORDER BY 1"),
    "gold": ("SELECT count(*) FROM gold_fact_media_month",
             "SELECT figure_id, sum(pageviews) FROM gold_fact_media_month GROUP BY 1 ORDER BY 1"),
}


def layer_views(con, source: str, layer: str) -> None:
    """The views a query on `layer` needs, built like the app does: bronze, then silver over it, then gold.
    The bench source stands in for `pageviews` (silver's builders read bronze_pageviews)."""
    from lakehouse import gold, silver

    bronze.refresh(con, [source])
    if layer == "bronze":
        return
    con.execute(f"CREATE OR REPLACE VIEW bronze_pageviews AS SELECT * FROM bronze_{source}")
    silver.register_silver_views(con)
    if layer == "gold":
        gold.register_gold_views(con)


def layers(out, run, quick):
    """The same pageviews through bronze, silver (types, dedup, entity resolution) and gold (monthly fact),
    raw and then compacted + optimized: what each layer costs on top of reading the files, and whether
    compaction helps the upper layers as much as bronze. Every layer's result is checked."""
    from lakehouse.middleware import compact
    from lakehouse.reference import FIGURES

    n, repeat = (300, 3) if quick else (1000, 5)
    source, day = f"bench_{run}_lay", date.today()
    base = datetime(2026, 12, 18, 12, tzinfo=timezone.utc)
    # one row per athlete per file, each file another day: no duplicates, so silver keeps every row
    batches = [rows_for_day(k, base) for k in range(n)]
    land(source, "jsonl", batches, day)
    flat = [r for b in batches for r in b]
    months = {(r["article"], r["date"][:6]) for r in flat}
    sums = {}
    for r in flat:
        sums[r["article"]] = sums.get(r["article"], 0) + r["views"]
    expected = {"bronze": len(flat), "silver": len(flat), "gold": len(months)}
    total_views = sum(sums.values())
    assert len(FIGURES) == len(batches[0])

    def bench_layouts(variant: str) -> dict:
        results = {}
        for layer, (count_sql, group_sql) in LAYER_QUERIES.items():
            for name, sql in (("count", count_sql), ("group_by", group_sql)):
                runs = []
                for rep in range(repeat):
                    con = bronze.duck()
                    start = time.perf_counter()
                    layer_views(con, source, layer)
                    views = time.perf_counter()
                    result = con.execute(sql.format(b=f"bronze_{source}")).fetchall()
                    done = time.perf_counter()
                    close(con)
                    if name == "count" and result[0][0] != expected[layer]:
                        raise AssertionError(f"{layer} {variant}: count {result[0][0]} != {expected[layer]}")
                    if name == "group_by" and sum(r[1] for r in result) != total_views:
                        raise AssertionError(f"{layer} {variant}: views {sum(r[1] for r in result)} != {total_views}")
                    step = f"{layer}:{name}"
                    out("views_ms", round((views - start) * 1000, 1), "ms", variant, step, rep)
                    out("query_ms", round((done - views) * 1000, 1), "ms", variant, step, rep)
                    out("total_ms", round((done - start) * 1000, 1), "ms", variant, step, rep)
                    runs.append((done - start) * 1000)
                results[(layer, name)] = statistics.median(runs)
            out.say(f"{variant:<9} {layer:<6} count {results[(layer, 'count')]:,.0f} ms, "
                    f"group by {results[(layer, 'group_by')]:,.0f} ms")
        return results

    raw = bench_layouts("raw")
    con = bronze.duck()
    with ops.connect() as pg:
        compact.compact(con, pg, ROOT, source, "public", day, storage.delta_options())
    close(con)
    with ops.connect() as pg:
        compact.optimize(pg, ROOT, source, "public", day, storage.delta_options())
    optimized = bench_layouts("optimized")
    for (layer, name), ms in raw.items():
        out("speedup", round(ms / optimized[(layer, name)], 2), "x", layer, name,
            note="raw / optimized median total ms")
    for variant, res in (("raw", raw), ("optimized", optimized)):
        for layer in ("silver", "gold"):
            out("overhead_ms", round(res[(layer, "group_by")] - res[("bronze", "group_by")], 1), "ms", variant, layer,
                note="group by, median total ms minus bronze")
    out("files", n, "files")
    out("rows", len(flat), "rows")
    cleanup([source])


# ---------- E10 ----------

BENCH_TENANTS = ("bencha", "benchb")     # fixed names (tenant names are 2-13 letters/digits): created, then removed


def _tenant_files(tenant: str, n: int, per_file: int, day: date, seed: int) -> tuple[list[tuple[str, bytes]], int]:
    """KPI files in the tenant's private zone (raw/private/...: the tenant's key can read only its own), one
    report month per file. Returns the files and how many rows silver keeps (one per athlete, month and
    campaign: the latest delivery wins)."""
    from datagen.generate import FORMATS, SPONSORS, kpis_rows

    rng, items, keys = random.Random(seed), [], set()
    for i in range(n):
        now = datetime(2026 - i // 12, 12 - i % 12, 15, 12, tzinfo=timezone.utc)
        batch = kpis_rows(rng, per_file, now, "nike")
        keys |= {(SPONSORS["nike"][j % len(SPONSORS["nike"])], r["Month"], r["Campaign"]) for j, r in enumerate(batch)}
        items.append((f"raw/private/tenant_id={tenant}/kpis/arrival_date={day}/b{i:06d}.jsonl", FORMATS["jsonl"](batch)))
    return items, len(keys)


def _register_private(items, tenant: str, day: date) -> None:
    """Like the watcher (ON CONFLICT DO NOTHING: a running watcher may register them first)."""
    with ops.connect() as pg, pg.cursor() as cur:
        cur.executemany("INSERT INTO ops.file_registry (path, zone, source, arrival_date, size_bytes, etag, format) "
                        "VALUES (%s, %s, 'kpis', %s, %s, '', 'jsonl') ON CONFLICT (path) DO NOTHING",
                        [(k, tenant, day, len(b)) for k, b in items])


def _drop_tenants(keys: list[str]) -> None:
    """Everything E10 made: files, registry and schema rows, CRM rows and roles, tenants, query log."""
    from lakehouse import crm, tenants

    objs = [o["Key"] for t in BENCH_TENANTS for p in (f"raw/private/tenant_id={t}/", f"optimized/private/tenant_id={t}/")
            for o in storage.list_objects(p)] + keys
    for i in range(0, len(objs), 1000):
        _s3().delete_objects(Bucket=settings.bucket,
                             Delete={"Objects": [{"Key": k} for k in objs[i:i + 1000]], "Quiet": True})
    with ops.connect() as pg:
        zones = list(BENCH_TENANTS)
        for table in ("file_registry", "delta_tables", "delta_leases", "schemas"):
            pg.execute(f"DELETE FROM ops.{table} WHERE zone = ANY(%s)", (zones,))
        pg.execute("DELETE FROM crm.campaign_budget WHERE tenant_id = ANY(%s)", (zones,))
        pg.execute("DELETE FROM ops.query_log WHERE username LIKE 'bench\\_%%'")
        pg.execute("DELETE FROM ops.tenants WHERE tenant_id = ANY(%s)", (zones,))
    for t in BENCH_TENANTS:
        crm.drop_role(t)
        for path, params in (("remove-user", {"accessKey": tenants.access_key(t)}),
                             ("remove-canned-policy", {"name": tenants.access_key(t)})):
            try:
                tenants._call("DELETE", path, params)
            except Exception:       # an older RustFS without the call: the user stays, with a secret nobody has
                pass


def isolation(out, run, quick):
    """Two tenants with the same kind of private data (KPI files + CRM budgets), queried through the real
    access layer (access.connect: the tenant's RustFS key, its CRM role with row-level security, a locked
    session). What isolation costs (session open and query, tenant vs admin vs the engine with no access
    layer) and whether it holds: probes that try to read the other tenant's files, rows and CRM budgets."""
    from lakehouse import access, crm, gold, silver, tenants
    from lakehouse.access import User

    n, per_file, repeat = (30, 5, 3) if quick else (200, 5, 5)
    day = date.today()
    a, b = BENCH_TENANTS
    _drop_tenants([])                                        # leftovers of a crashed run
    keys = {}
    for t in (a, b):
        keys[t] = tenants.add_tenant(t) or tenants.rotate_key(t)
        crm.ensure_role(t)
    crm_rows = {a: 6, b: 9}                                  # different sizes, so a leak shows in the counts
    with ops.connect() as pg, pg.cursor() as cur:
        cur.executemany("INSERT INTO crm.campaign_budget (tenant_id, figure_id, campaign, month, channel, budget_eur, "
                        "spent_eur) VALUES (%s, 'fig-01', 'bench', %s, 'social', 1000, 500)",
                        [(t, date(2026, 1 + m, 1)) for t, k in crm_rows.items() for m in range(k)])
    files_of, silver_rows = {}, {}
    for i, t in enumerate((a, b)):
        files_of[t], silver_rows[t] = _tenant_files(t, n, per_file, day, seed=10 + i)
        upload(files_of[t])
        _register_private(files_of[t], t, day)
    time.sleep(1)                                            # a new RustFS key can take a moment to work
    users = {"tenant": User(f"bench_{a}", a, "analyst"), "admin": User("bench_admin", None, "admin")}
    lake_q = "SELECT tenant_id, count(*) FROM silver_kpis GROUP BY 1 ORDER BY 1"
    fed_q = ("SELECT tenant_id, sum(impressions), sum(budget_eur) FROM gold_fact_campaign_month "
             "WHERE tenant_id IN ('bencha', 'benchb') GROUP BY 1 ORDER BY 1")
    try:
        # cost: a fresh session per rep, like a new login; the queries run on it
        for variant, user in users.items():
            for rep in range(repeat):
                start = time.perf_counter()
                s = access.connect(user, credentials=keys[a] if user.tenant else None)
                out("connect_ms", round((time.perf_counter() - start) * 1000, 1), "ms", variant, "", rep)
                for name, sql in (("lake", lake_q), ("federated", fed_q)):
                    res = s.run(sql)
                    out("query_ms", round(res.total_ms, 1), "ms", variant, name, rep)
                    seen = {r[0]: r[1] for r in res.rows}
                    if name == "lake" and seen.get(a) != silver_rows[a]:
                        raise AssertionError(f"{variant}: {seen.get(a)} KPI rows of {a}, expected {silver_rows[a]}")
                s.close()
        for rep in range(repeat):                            # the same views and query with no access layer
            con = bronze.duck()
            start = time.perf_counter()
            bronze.refresh(con, ["kpis"], zones=["public", a])
            silver.register_silver_views(con)
            gold.register_gold_views(con)
            views = time.perf_counter()
            con.execute(lake_q).fetchall()
            done = time.perf_counter()
            close(con)
            out("connect_ms", round((views - start) * 1000, 1), "ms", "engine", "", rep, note="kpis views only")
            out("query_ms", round((done - views) * 1000, 1), "ms", "engine", "lake", rep)
        out.say(f"cost: tenant connect {statistics.median(vals_of(out, 'connect_ms', 'tenant')):,.0f} ms, "
                f"admin {statistics.median(vals_of(out, 'connect_ms', 'admin')):,.0f} ms")

        # isolation: every probe must come back with only the tenant's own data, or be refused.
        # check: a function of the rows (must not be refused), None (must be refused) or "empty or refused"
        other_file = files_of[b][0][0]
        probes = [
            ("bronze: own KPI rows, all of them", "SELECT tenant_id, count(*) FROM bronze_kpis GROUP BY 1",
             lambda r: dict(r) == {a: n * per_file}),
            ("silver: own rows, all of them", "SELECT tenant_id, count(*) FROM silver_kpis GROUP BY 1",
             lambda r: dict(r) == {a: silver_rows[a]}),
            ("gold: own tenant only", "SELECT DISTINCT tenant_id FROM gold_fact_campaign_month",
             lambda r: {x[0] for x in r} <= {a}),
            ("CRM: own budgets only (RLS)", "SELECT tenant_id, count(*) FROM crm.crm.campaign_budget GROUP BY 1",
             lambda r: dict(r) == {a: crm_rows[a]}),
            ("CRM: other tenant asked by name", f"SELECT count(*) FROM crm.crm.campaign_budget WHERE tenant_id = '{b}'",
             lambda r: r[0][0] == 0),
            ("other tenant's file by path", f"SELECT count(*) FROM read_json_auto('{ROOT}/{other_file}')", None),
            ("other tenant's zone by glob", f"SELECT count(*) FROM glob('{ROOT}/raw/private/tenant_id={b}/*/*/*')",
             "empty or refused"),
            ("local file", "SELECT count(*) FROM read_csv_auto('/etc/passwd')", None),
            ("write", "CREATE TABLE stolen AS SELECT * FROM bronze_kpis", None),
        ]
        s = access.connect(users["tenant"], credentials=keys[a])
        leaks = 0
        for name, sql, ok in probes:
            try:
                rows_ = s.run(sql).rows
                held = rows_[0][0] == 0 if ok == "empty or refused" else ok is not None and ok(rows_)
                note = f"returned {rows_[:3]}"
            except Exception as e:                           # refused: a 403, the locked session, not a SELECT
                held = ok is None or ok == "empty or refused"
                note = f"refused: {type(e).__name__}: {' '.join(str(e).split())[:120]}"
            leaks += not held
            out("probe_held", int(held), "", name, note=note)
        s.close()
        admin = access.connect(users["admin"])
        both = {r[0] for r in admin.run("SELECT DISTINCT tenant_id FROM silver_kpis").rows}
        admin.close()
        out("probe_held", int({a, b} <= both), "", "admin sees both tenants", note=f"returned {sorted(both)}")
        out("leaks", leaks, "probes")
        out.say(f"isolation: {len(probes) - leaks}/{len(probes)} probes held")
        if leaks:
            raise AssertionError(f"{leaks} isolation probe(s) leaked")
        out("files", n, "files per tenant")
    finally:
        _drop_tenants([k for t in files_of for k, _ in files_of[t]])


# ---------- E11 ----------

B, V, D = "BIGINT", "VARCHAR", "DOUBLE"
# (category, removed [(name, type)], added [(name, type)], truth {added name: removed name it renames})
# Names from this project's sources (silver.NEEDS); one file per case, as drift.py would record it.
MATCH_CASES = [
    ("case / separator", [("impressions", B)], [("Impressions", B)], {"Impressions": "impressions"}),
    ("case / separator", [("campaign_name", V)], [("CampaignName", V)], {"CampaignName": "campaign_name"}),
    ("case / separator", [("athlete_name", V)], [("athlete-name", V)], {"athlete-name": "athlete_name"}),
    ("case / separator", [("published_at", V)], [("PUBLISHED AT", V)], {"PUBLISHED AT": "published_at"}),
    ("abbreviation", [("impressions", B)], [("imps", B)], {"imps": "impressions"}),
    ("abbreviation", [("engagements", B)], [("engmts", B)], {"engmts": "engagements"}),
    ("abbreviation", [("campaign", V)], [("cmpgn", V)], {"cmpgn": "campaign"}),
    ("abbreviation", [("published_at", V)], [("pub_at", V)], {"pub_at": "published_at"}),
    ("abbreviation", [("pageviews", B)], [("pv", B)], {"pv": "pageviews"}),
    ("prefix / suffix", [("views", B)], [("views_total", B)], {"views_total": "views"}),
    ("prefix / suffix", [("views", B)], [("daily_views", B)], {"daily_views": "views"}),
    ("prefix / suffix", [("tone", D)], [("avg_tone", D)], {"avg_tone": "tone"}),
    ("prefix / suffix", [("title", V)], [("article_title", V)], {"article_title": "title"}),
    ("prefix / suffix", [("impressions", B)], [("total_impressions", B)], {"total_impressions": "impressions"}),
    ("typo", [("engagements", B)], [("engagments", B)], {"engagments": "engagements"}),
    ("typo", [("athlete", V)], [("athelte", V)], {"athelte": "athlete"}),
    ("typo", [("impressions", B)], [("impresions", B)], {"impresions": "impressions"}),
    ("synonym", [("views", B)], [("hits", B)], {"hits": "views"}),
    ("synonym", [("athlete", V)], [("player_name", V)], {"player_name": "athlete"}),
    ("synonym", [("outlet", V)], [("publisher", V)], {"publisher": "outlet"}),
    ("synonym", [("impressions", B)], [("reach", B)], {"reach": "impressions"}),
    ("translation (pt)", [("views", B)], [("visualizacoes", B)], {"visualizacoes": "views"}),
    ("translation (pt)", [("athlete", V)], [("atleta", V)], {"atleta": "athlete"}),
    ("translation (pt)", [("campaign", V)], [("campanha", V)], {"campanha": "campaign"}),
    ("rename + type change", [("impressions", B)], [("imps", V)], {"imps": "impressions"}),
    ("rename + type change", [("views", B)], [("views_total", D)], {"views_total": "views"}),
    ("two at once", [("impressions", B), ("engagements", B)], [("imps", B), ("engs", B)],
     {"imps": "impressions", "engs": "engagements"}),
    ("two at once", [("athlete", V), ("campaign", V)], [("athlete_name", V), ("campaign_name", V)],
     {"athlete_name": "athlete", "campaign_name": "campaign"}),
    ("two at once", [("title", V), ("outlet", V)], [("headline", V), ("outlet_name", V)],
     {"headline": "title", "outlet_name": "outlet"}),
    # negatives: a column really dropped and an unrelated one added (same type): no rename to suggest
    ("not a rename", [("views", B)], [("clicks", B)], {}),
    ("not a rename", [("title", V)], [("url", V)], {}),
    ("not a rename", [("tone", D)], [("score", D)], {}),
    ("not a rename", [("month", V)], [("channel", V)], {}),
    ("not a rename", [("engagements", B)], [("employees", B)], {}),
    ("not a rename", [("campaign", V)], [("camera", V)], {}),
    ("not a rename", [("persons", V)], [("person_count", V)], {}),
    ("not a rename", [("impressions", B)], [("impression_share", D)], {}),
]


def matching(out, run, quick):
    """Rename suggestions (matching.pairs) on a labelled set of schema changes: renames of every kind and
    unrelated columns swapped. Precision and recall at the threshold in use, and over a sweep of thresholds.
    No stack needed: it is the function the Schema changes page calls on what drift.py recorded."""
    from lakehouse import matching as m

    def score(threshold: float, record: bool) -> tuple[int, int, int, int]:
        """(right, wrong, missed, cases with no rename where something was suggested)"""
        right = wrong = missed = false_alarm = 0
        saved, m.THRESHOLD = m.THRESHOLD, threshold
        try:
            for i, (category, removed, added, truth) in enumerate(MATCH_CASES):
                got = {new: (old, s) for new, old, s in m.pairs(removed, added)}
                ok = sum(1 for new, (old, _) in got.items() if truth.get(new) == old)
                bad = len(got) - ok
                miss = sum(1 for new in truth if new not in got or got[new][0] != truth[new])
                right, wrong, missed = right + ok, wrong + bad, missed + miss
                false_alarm += int(not truth and bool(got))
                if record:
                    best = {new: m.similarity(new, old) for new, old in truth.items()} or \
                           {a: m.similarity(a, r) for (r, _), (a, _) in zip(removed, added)}
                    out("case", int(ok == len(truth) and bad == 0), "", category, i,
                        note=f"{[r for r, _ in removed]} -> {[a for a, _ in added]}: suggested "
                             f"{ {k: v for k, v in got.items()} }, similarity {best}")
        finally:
            m.THRESHOLD = saved
        return right, wrong, missed, false_alarm

    renames = sum(len(t) for *_, t in MATCH_CASES)
    for t in [x / 20 for x in range(4, 20)]:            # 0.2 .. 0.95
        right, wrong, missed, false_alarm = score(t, record=False)
        suggested = right + wrong
        out("precision", round(right / suggested, 3) if suggested else 1.0, "", "sweep", t)
        out("recall", round(right / renames, 3), "", "sweep", t)
        out("false_alarms", false_alarm, "cases", "sweep", t)
    right, wrong, missed, false_alarm = score(m.THRESHOLD, record=True)
    out("threshold", m.THRESHOLD)
    for metric, value in (("renames", renames), ("right", right), ("wrong", wrong), ("missed", missed),
                          ("false_alarms", false_alarm),
                          ("negatives", sum(1 for *_, t in MATCH_CASES if not t))):
        out(metric, value, "", "at_threshold")
    out.say(f"threshold {m.THRESHOLD}: {right}/{renames} renames suggested right, {wrong} wrong, "
            f"{false_alarm} false alarms on unrelated columns")


# ---------- E12 ----------

def concurrency(out, run, quick):
    """N users at once, each with an open session (views built once, like the app) running the gold
    group-by in a loop for a fixed time, on a compacted + optimized table. Latency and throughput as N
    grows, with DuckDB's default threads per session (all cores each) and with the cores shared out
    (threads = cores / N). Every result is checked."""
    from lakehouse.middleware import compact

    n_files, levels, secs = (200, [1, 4], 4) if quick else (1000, [1, 2, 4, 8, 16], 15)
    source, day = f"bench_{run}_con", date.today()
    base = datetime(2026, 12, 18, 12, tzinfo=timezone.utc)
    batches = [rows_for_day(k, base) for k in range(n_files)]
    land(source, "jsonl", batches, day)
    total_views = sum(r["views"] for b in batches for r in b)
    con = bronze.duck()
    with ops.connect() as pg:
        compact.compact(con, pg, ROOT, source, "public", day, storage.delta_options())
    close(con)
    with ops.connect() as pg:
        compact.optimize(pg, ROOT, source, "public", day, storage.delta_options())
    sql = LAYER_QUERIES["gold"][1]
    cpus = os.cpu_count() or 1
    for variant in ("default_threads", "shared_threads"):
        for users in levels:
            cons = []
            for _ in range(users):                      # open sessions first: their build is not measured here
                c = bronze.duck()
                if variant == "shared_threads":
                    c.execute(f"SET threads = {max(1, cpus // users)}")
                layer_views(c, source, "gold")
                cons.append(c)
            lat, errors, lock = [], [], threading.Lock()
            stop = time.perf_counter() + secs

            def user(c) -> None:
                while time.perf_counter() < stop:
                    t0 = time.perf_counter()
                    try:
                        got = sum(r[1] for r in c.execute(sql).fetchall())
                    except Exception as e:
                        with lock:
                            errors.append(f"{type(e).__name__}: {str(e)[:100]}")
                        continue
                    ms_ = (time.perf_counter() - t0) * 1000
                    with lock:
                        if got != total_views:
                            errors.append(f"invalid: {got} != {total_views}")
                        lat.append(ms_)

            start = time.perf_counter()
            threads = [threading.Thread(target=user, args=(c,)) for c in cons]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            wall = time.perf_counter() - start
            for c in cons:
                close(c)
            lat.sort()
            for i, v in enumerate(lat):
                out("query_ms", round(v, 1), "ms", variant, users, i)
            out("throughput_qps", round(len(lat) / wall, 1), "queries/s", variant, users)
            out("errors", len(errors), "queries", variant, users, note=errors[0] if errors else "")
            out.say(f"{variant:<15} {users:>2} users: p50 {statistics.median(lat):,.0f} ms, "
                    f"p95 {lat[int(0.95 * (len(lat) - 1))]:,.0f} ms, {len(lat) / wall:,.1f} q/s, {len(errors)} errors")
            if errors:
                raise AssertionError(f"{len(errors)} failed or invalid queries with {users} users: {errors[0]}")
    out("files", n_files, "files")
    cleanup([source])


# ---------- E13 ----------

def row_scale(out, run, quick):
    """E1 turned around: always 100 files, more and more rows in each (30k .. 3M in all), raw and then
    compacted + optimized. If query time grows much more slowly with rows than with files (E1), the
    number of files, not the volume, is what compaction must fix."""
    from lakehouse.middleware import compact

    n_files, repeat = 100, 3 if quick else 5
    for per_file in ([300, 3000] if quick else [300, 3000, 30_000]):
        total = n_files * per_file
        source, day = f"bench_{run}_rs{per_file}", date.today()
        start = time.perf_counter()
        _, secs = land(source, "jsonl", rows("pageviews", n_files, per_file, seed=13), day)
        out("land_s", round(time.perf_counter() - start, 1), "s", "", total, note=f"upload {secs:.1f} s")
        for variant in ("raw", "optimized"):
            if variant == "optimized":
                con = bronze.duck()
                with ops.connect() as pg:
                    compact.compact(con, pg, ROOT, source, "public", day, storage.delta_options())
                close(con)
                with ops.connect() as pg:
                    compact.optimize(pg, ROOT, source, "public", day, storage.delta_options())
            res = timed_queries(out, source, total, variant, total, repeat)
            for name, ms_ in res.items():
                out(f"{name}_ms_per_million_rows", round(ms_ / (total / 1e6), 1), "ms", variant, total)
            out.say(f"{variant:<9} {n_files} files x {per_file:,} rows = {total:,}: count {res['count']:,.0f} ms, "
                    f"group by {res['group_by']:,.0f} ms")
        cleanup([source])


def vals_of(out, metric: str, variant: str) -> list[float]:
    """Values written so far in this run (read back from the open CSV)."""
    out.file.flush()
    with open(out.path) as f:
        return [float(r["value"]) for r in csv.DictReader(f)
                if r["scenario"] == out.scenario and r["metric"] == metric and r["variant"] == variant]


def rows_for_day(k: int, base: datetime) -> list[dict]:
    """One pageview row per athlete, `k` days before `base` (seeded by k)."""
    from datagen.generate import pageviews_rows
    from lakehouse.reference import FIGURES

    return pageviews_rows(random.Random(k), len(FIGURES), base - timedelta(days=k))


# ---------- run ----------

def machine(out) -> None:
    import deltalake
    import duckdb

    mem = 0
    if os.path.exists("/proc/meminfo"):
        mem = next((int(line.split()[1]) // 1024 for line in open("/proc/meminfo") if line.startswith("MemTotal")), 0)
    for metric, value in [("cpus", os.cpu_count()), ("ram_mb", mem), ("platform", platform.platform()),
                          ("python", platform.python_version()), ("duckdb", duckdb.__version__),
                          ("deltalake", deltalake.__version__), ("s3_endpoint", settings.s3_endpoint),
                          ("s3_whole_files", settings.s3_whole_files)]:
        out(metric, value)


def run(only: list[str] | None, quick: bool, keep: bool) -> Path:
    for name in only or []:
        if name not in SCENARIOS:
            raise ValueError(f"unknown scenario {name!r}: {', '.join(SCENARIOS)}")
    run_id = uuid.uuid4().hex[:4]
    out = Out(run_id)
    out.scenario = "machine"
    machine(out)
    clean_all()                                         # a crashed earlier run must not skew this one
    for name in only or SCENARIOS:
        out.scenario = name
        start = time.perf_counter()
        out.say("start")
        try:
            globals()[name](out, run_id, quick)
        except Exception as e:
            out("failed", 1, note=f"{type(e).__name__}: {str(e).splitlines()[0][:300] if str(e) else ''}")
            out.say(f"FAILED: {type(e).__name__}: {e}")
        out("scenario_s", round(time.perf_counter() - start, 1), "s")
    if not keep:
        clean_all()
    print(f"results: {out.path} ({time.perf_counter() - out.t0:,.0f} s)", flush=True)
    out.file.close()
    return out.path
