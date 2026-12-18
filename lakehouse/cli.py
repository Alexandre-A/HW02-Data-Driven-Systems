"""Project CLI: `uv run lake --help`.

Heavy libraries are imported inside the commands that need them, so each command starts fast."""
import typer

from lakehouse.config import settings

app = typer.Typer(no_args_is_help=True, help="Multi-tenant lakehouse: platform commands.")


@app.command()
def up() -> None:
    """Create the bucket and apply the ops schema in Postgres (safe to run repeatedly). Admin only."""
    from lakehouse import ops, storage

    admin_only()
    created = storage.ensure_bucket()
    typer.echo(f"bucket '{settings.bucket}': {'created' if created else 'already exists'}")
    storage.notify_on_raw()
    typer.echo("webhook: RustFS will report new objects under raw/")
    ops.apply_schema()
    typer.echo("ops schema: applied")


@app.command()
def datagen(
    source: str = typer.Argument(..., help="One of: news, pageviews, kpis, contracts."),
    fmt: str = typer.Option("jsonl", "--format", help="One of: jsonl, csv, parquet, xlsx, pdf."),
    files: int = typer.Option(1, help="How many files to drop."),
    rows: int = typer.Option(20, help="Rows per file."),
    tenant: str = typer.Option(None, help="Tenant for private sources (default: every tenant)."),
    seed: int = typer.Option(None, help="Random seed, for repeatable data."),
    drift: str = typer.Option(None, help="Change the schema: add (a column), drop (the last column), type (a number as text)."),
) -> None:
    """Drop synthetic files of a source, in any format, into raw/."""
    import random

    from datagen import generate
    from lakehouse import storage

    rng = random.Random(seed)
    if source in generate.PRIVATE_SOURCES:
        tenants = [tenant] if tenant else list(generate.SPONSORS)
    else:
        tenants = [tenant]
    for t in tenants:
        for _ in range(files):
            now = generate.now_utc()
            key = generate.raw_key(source, now, fmt, rng, t)
            storage.put_bytes(key, generate.make_file(source, fmt, rng, rows, now, t, drift))
            typer.echo(key)


@app.command()
def watch() -> None:
    """Register new files that land in raw/ (no conversion), as RustFS reports them, and check their schema."""
    from lakehouse.arrival import watcher

    import threading

    from lakehouse import bronze, drift, ops

    con, lock = bronze.duck(), threading.Lock()     # events arrive on several threads; DuckDB is used by one at a time

    def on_new(f) -> None:
        typer.echo(f"registered  {f.zone:<8} {f.source:<10} {f.path}")
        try:
            with lock, ops.connect() as pg:
                changes = drift.check(pg, con, f"s3://{settings.bucket}", f)
        except Exception as e:      # a file we can't read must not stop the watcher
            typer.echo(f"  drift check failed: {e}")
            return
        for change, column, old, new in changes:
            typer.echo(f"  DRIFT {f.source}/{f.format}: {change} {column} {old or ''}{' -> ' if old and new else ''}{new or ''}")
        if drift.needs_confirmation(changes):
            typer.echo(f"  PENDING {f.path.rsplit('/', 1)[-1]}: out of the views until `lake drift confirm|reject` (admin)")

    typer.echo(f"listening for RustFS events on :{settings.webhook_port}/webhook (Ctrl+C to stop)")
    try:
        watcher.serve(settings.webhook_port, on_new)
    except KeyboardInterrupt:
        typer.echo("watch stopped")


drift_app = typer.Typer(no_args_is_help=True, help="Schema drift: what changed, and type changes waiting for an admin.")
app.add_typer(drift_app, name="drift")


@drift_app.command("list")
def drift_list(source: str = typer.Option(None, help="Only this source."),
               limit: int = typer.Option(30, help="How many changes, newest first.")) -> None:
    """Schema changes the watcher noticed: columns added, removed or with a new type, and the file that brought them."""
    from lakehouse import ops

    with ops.connect() as pg:
        rows = pg.execute(
            "SELECT c.ts, c.source, c.format, r.zone, c.change, c.column_name, c.old_type, c.new_type, c.path, "
            "       CASE WHEN r.status = 'pending' THEN 'PENDING' ELSE coalesce(c.resolution, '') END "
            "FROM ops.schema_changes c JOIN ops.file_registry r USING (path) "
            "WHERE %s::text IS NULL OR c.source = %s ORDER BY c.id DESC LIMIT %s", (source, source, limit)).fetchall()
    if not rows:
        typer.echo("no schema changes")
    for ts, src, fmt, zone, change, column, old, new, path, state in rows:
        types = f"{old} -> {new}" if change == "type" else (new or old)
        typer.echo(f"{ts:%Y-%m-%d %H:%M:%S}  {src}/{fmt:<8} {zone:<8} {change:<8} {column:<14} {types:<22} "
                   f"{path.rsplit('/', 1)[-1]:<28} {state}")


def _preview(total, ok, typ) -> str:
    if total is None:
        return ""
    if ok == total:
        return f"{ok}/{total} values convert to {typ}"
    return f"{ok}/{total} values convert to {typ}, {total - ok} would be empty (NULL) in silver"


@drift_app.command("pending")
def drift_pending() -> None:
    """Files with a type change, out of the views until an admin decides; and how many of their values
    convert to the accepted type (the rule silver uses)."""
    from lakehouse import drift, ops

    with ops.connect() as pg:
        rows = drift.pending(pg)
        types = dict(((p, c), n) for p, c, n in pg.execute(
            "SELECT path, column_name, new_type FROM ops.schema_changes WHERE change = 'type'").fetchall())
    if not rows:
        typer.echo("nothing pending")
    for path, column, old, total, ok in rows:
        typer.echo(f"{path.rsplit('/', 1)[-1]:<28} {column} {old} -> {types.get((path, column))}: {_preview(total, ok, old)}")


@drift_app.command("confirm")
def drift_confirm(
    file: str = typer.Argument(..., help="File name (or full path) from `lake drift pending`."),
    new_reference: bool = typer.Option(False, "--new-reference",
                                       help="The source changed for good: its new types become the reference."),
) -> None:
    """Let the file in. By default the column keeps its accepted type (silver converts the values), so
    the next file with the usual types is not a change."""
    from lakehouse import bronze, drift, ops

    admin_only()
    with ops.connect() as pg:
        preview = [r for r in drift.pending(pg) if r[0].endswith("/" + file) or r[0] == file]
        path = drift.confirm(pg, bronze.duck(), f"s3://{settings.bucket}", file, settings.s3_access_key,
                             keep_reference=not new_reference)
    typer.echo(f"confirmed {path}: back in the views")
    for _, column, old, total, ok in preview:
        typer.echo(f"  {column}: {_preview(total, ok, old)}"
                   + ("" if new_reference else f"; {old} stays the reference"))


@drift_app.command("reject")
def drift_reject(file: str = typer.Argument(..., help="File name (or full path) from `lake drift pending`.")) -> None:
    """Keep the file out for good: quarantined (stays in raw/, never read)."""
    from lakehouse import drift, ops

    admin_only()
    with ops.connect() as pg:
        path = drift.reject(pg, file, settings.s3_access_key)
    typer.echo(f"rejected {path}: quarantined")


def run_sql(con, sql: str, built: dict) -> dict:
    """Run one query and show it. Builds the views it reads first, and counts that time too:
    opening every raw file to learn its columns is part of what reading raw files costs.
    The total goes to ops.query_log, the middleware's latency signal. Returns the updated `built`."""
    from lakehouse import bronze
    from lakehouse.middleware import monitor

    built, views_ms = monitor.timed(lambda: bronze.refresh(con, monitor.sources_in(sql), built))
    con.execute("DROP TABLE IF EXISTS _result")
    try:
        # run once into a temp table, so the timing is the query and showing it doesn't run it again
        _, query_ms = monitor.timed(lambda: con.execute(f"CREATE TEMP TABLE _result AS {sql}"))
    except Exception:
        monitor.log_query(sql, 0, ok=False)
        raise
    monitor.log_query(sql, views_ms + query_ms, ok=True)
    con.sql("FROM _result").show(max_width=200)
    rows = con.sql("SELECT count(*) FROM _result").fetchall()[0][0]
    typer.echo(f"{rows} rows in {views_ms + query_ms:,.0f} ms (views {views_ms:,.0f} + query {query_ms:,.0f})")
    return built


@app.command()
def query(sql: str = typer.Argument(..., help='SQL over the bronze views, e.g. "SELECT * FROM bronze_news LIMIT 5".')) -> None:
    """Run one SQL query over the lake: one view, bronze_<source>, per registered source."""
    from lakehouse import bronze

    typer.echo(identity_line())
    run_sql(bronze.duck(), sql, {})


@app.command()
def shell() -> None:
    """Interactive SQL over the lake. Starts once, then each query only costs its own run.

    A view is rebuilt only when its source's files changed, so new and compacted files still show up straight away.
    Besides SQL: .status, .compact / .optimize <source> <zone> <YYYY-MM-DD>, .quit
    """
    from lakehouse import bronze

    con, built = bronze.duck(), {}
    typer.echo(f"lake shell {identity_line()}: one SQL query per line; .status, .compact|.optimize <source> <zone> <day>, .quit")
    while True:
        try:
            line = input("lake> ").strip().rstrip(";")
        except EOFError:
            break
        if line in (".quit", ".exit"):
            break
        try:
            if not line:
                continue
            elif line == ".status":
                show_status(60)
            elif line.startswith(".compact"):
                _, source, zone, day = line.split()
                compact_partition(con, source, zone, day)
            elif line.startswith(".optimize"):
                _, source, zone, day = line.split()
                optimize_partition(source, zone, day)
            else:
                built = run_sql(con, line, built)
        except Exception as e:  # a bad query must not end the session
            typer.echo(f"error: {e}")


middleware = typer.Typer(no_args_is_help=True, help="Compaction middleware.")
app.add_typer(middleware, name="middleware")


def show_status(minutes: int) -> None:
    from lakehouse import storage
    from lakehouse.middleware import monitor

    lat = monitor.latency(minutes)
    typer.echo(f"{'source':<11} {'zone':<8} {'arrival':<11} {'raw files':>9} {'raw total':>10} {'raw avg':>9}"
               f" {'compacted':>9}   queries/{minutes}m  p95")
    for source, zone, day, files, total, avg, compacted, _last in monitor.partitions():
        n, p95 = lat.get(source, (0, None))
        p95_txt = f"{p95:,.0f} ms" if p95 is not None else "-"
        typer.echo(f"{source:<11} {zone:<8} {day!s:<11} {files:>9} {total / 1024:>8.1f}KB {avg / 1024:>7.1f}KB"
                   f" {compacted:>9}   {n:>10}  {p95_txt}")
    delta = monitor.delta_partitions(f"s3://{settings.bucket}", storage.delta_options())
    if delta:
        typer.echo(f"\n{'delta':<11} {'zone':<8} {'arrival':<11} {'files':>9} {'total':>10} {'avg':>9}")
        for source, zone, day, files, total in delta:
            typer.echo(f"{source:<11} {zone:<8} {day!s:<11} {files:>9} {total / 1024:>8.1f}KB {total / files / 1024:>7.1f}KB")


def compact_partition(con, source: str, zone: str, day: str) -> None:
    from datetime import date

    from lakehouse import bronze, ops, storage
    from lakehouse.middleware import compact as compaction

    root = f"s3://{settings.bucket}"
    with ops.connect() as pg:
        n, version = compaction.compact(con, pg, root, source, zone, date.fromisoformat(day), storage.delta_options())
    typer.echo(f"{n} file(s) compacted" +
               (f" into {bronze.optimized_uri(root, zone, source)} (version {version})" if n else ""))


def optimize_partition(source: str, zone: str, day: str) -> None:
    from datetime import date

    from lakehouse import ops, storage
    from lakehouse.middleware import compact as compaction

    with ops.connect() as pg:
        removed, added, version = compaction.optimize(pg, f"s3://{settings.bucket}", source, zone,
                                                      date.fromisoformat(day), storage.delta_options())
    typer.echo(f"{removed} Delta file(s) rewritten into {added} (version {version}); "
               f"vacuum deletes the old ones once no reader has them leased")


@middleware.command()
def status(minutes: int = typer.Option(60, help="Latency window, in minutes.")) -> None:
    """Show each partition (raw files still read in their own format, files already compacted) and query latency."""
    show_status(minutes)


@middleware.command()
def compact(
    source: str = typer.Argument(..., help="Source, e.g. news."),
    zone: str = typer.Argument(..., help="public, or a tenant id."),
    day: str = typer.Argument(..., help="Arrival date, YYYY-MM-DD."),
) -> None:
    """Compact one partition's raw files into its Delta table (by hand; `run` will do it automatically)."""
    from lakehouse import bronze

    compact_partition(bronze.duck(), source, zone, day)


@middleware.command()
def optimize(
    source: str = typer.Argument(..., help="Source, e.g. news."),
    zone: str = typer.Argument(..., help="public, or a tenant id."),
    day: str = typer.Argument(..., help="Arrival date, YYYY-MM-DD."),
) -> None:
    """Rewrite one partition of a Delta table into one file (by hand; `run` does it automatically)."""
    optimize_partition(source, zone, day)


@middleware.command()
def run(
    once: bool = typer.Option(False, "--once", help="Check a single time and exit."),
    dry_run: bool = typer.Option(False, "--dry-run", help="Only say what would be compacted."),
) -> None:
    """Compact partitions automatically, by the policy in lakehouse/middleware/policy.py (thresholds: COMPACT_* in .env).
    Then optimize fragmented Delta partitions, and vacuum the Delta files no recent version uses."""
    import time
    from datetime import datetime, timezone

    from lakehouse import bronze, ops, storage
    from lakehouse.middleware import compact as compaction
    from lakehouse.middleware import monitor, policy

    s = settings
    typer.echo(f"policy: queries>={s.compact_min_queries} in {s.compact_window_min}min, p95>={s.compact_min_p95_ms:g}ms, "
               f"files>={s.compact_min_files}, avg<{s.compact_max_avg_kb:g}KB, quiet>={s.compact_quiet_min:g}min; "
               f"optimize delta files>={s.compact_delta_min_files}, vacuum unleased files; "
               f"every {s.compact_interval_s:g}s")
    root = f"s3://{s.bucket}"
    con = None
    while True:
        decisions = policy.decide(monitor.partitions(), monitor.latency(s.compact_window_min), s,
                                  datetime.now(timezone.utc), monitor.type_drift())
        for d in decisions:
            name = f"{d.source}/{d.zone}/{d.day}"
            if not d.compact:
                if once or dry_run:
                    typer.echo(f"skip     {name}: {d.why}")
                continue
            typer.echo(f"{'would compact' if dry_run else 'compact'}  {name}: {d.why}")
            if not dry_run:
                con = con or bronze.duck()
                compact_partition(con, d.source, d.zone, str(d.day))
        delta = monitor.delta_partitions(root, storage.delta_options())
        for d in policy.decide_optimize(delta, s):
            name = f"{d.source}/{d.zone}/{d.day}"
            if not d.compact:
                if once or dry_run:
                    typer.echo(f"skip     delta {name}: {d.why}")
                continue
            typer.echo(f"{'would optimize' if dry_run else 'optimize'} delta {name}: {d.why}")
            if not dry_run:
                optimize_partition(d.source, d.zone, str(d.day))
        if not dry_run:
            for source, zone in sorted({(p[0], p[1]) for p in delta}):
                with ops.connect() as pg:
                    n = compaction.vacuum(pg, root, source, zone, s.compact_vacuum_hours, storage.delta_options())
                if n:
                    typer.echo(f"vacuum   delta {source}/{zone}: {n} old file(s) deleted")
        if once:
            break
        try:
            time.sleep(s.compact_interval_s)
        except KeyboardInterrupt:
            typer.echo("middleware stopped")
            break


bench_app = typer.Typer(no_args_is_help=True, help="Benchmarks E1-E7: numbers for the report (lakehouse/bench.py).")
app.add_typer(bench_app, name="bench")


@bench_app.command("run")
def bench_run(
    only: list[str] = typer.Option(None, "--only", help="small_files, formats, raw_vs_delta, consistency, arrival, "
                                                        "policy, drift (repeat --only for several). Default: all."),
    quick: bool = typer.Option(False, "--quick", help="Smaller sizes and shorter runs, to check it works (~4 min)."),
    keep: bool = typer.Option(False, "--keep", help="Leave the benchmark's files and ops rows in place."),
) -> None:
    """Run the benchmarks against the running stack (~15 min) and write the report. Results in bench/results/.
    E5 (arrival) needs the watcher running (./run.sh); the other scenarios don't."""
    from lakehouse import bench, bench_report

    path = bench.run(only, quick, keep)
    typer.echo(f"report: {bench_report.report(path)}")


@bench_app.command("report")
def bench_report_cmd(csv_file: str = typer.Argument(None, help="A results CSV (default: the latest).")) -> None:
    """Charts (bench/results/charts/) and bench/results/RESULTS.md from a run."""
    from lakehouse import bench_report

    typer.echo(f"report: {bench_report.report(csv_file)}")


@bench_app.command("clean")
def bench_clean() -> None:
    """Delete what benchmark runs left behind (after a crash or --keep)."""
    from lakehouse import bench

    typer.echo(f"{bench.clean_all()} benchmark source(s) cleaned")


def admin_only() -> None:
    """Management commands need the admin key (the RustFS root account)."""
    from lakehouse import tenants

    if not tenants.is_admin():
        typer.echo("This command needs the admin key (see `lake whoami`).")
        raise typer.Exit(1)


tenants_app = typer.Typer(no_args_is_help=True, help="Tenants (brands): each gets its own storage key. Admin only.",
                          callback=admin_only)
app.add_typer(tenants_app, name="tenants")


SHOW = typer.Option(False, "--show", help="Print the secret instead of copying it to the clipboard.")


def hand_over(key: tuple[str, str], show: bool) -> None:
    """Give a tenant its key: the secret goes to the clipboard, so it doesn't stay in the terminal's
    scrollback or in logs. Printed only with --show, or with no clipboard tool. It is not stored anywhere."""
    import shutil
    import subprocess

    access, secret = key
    typer.echo(f"  access key: {access}")
    tools = [["wl-copy"], ["xclip", "-selection", "clipboard"], ["xsel", "--clipboard", "--input"], ["pbcopy"]]
    tool = next((t for t in tools if shutil.which(t[0])), None)
    if show or tool is None:
        typer.echo(f"  secret key: {secret}" + ("" if show else "   (no clipboard tool found: wl-copy, xclip, xsel)"))
        typer.echo("  It is not stored anywhere: if it is lost, rotate it with `lake tenants key`.")
        return
    subprocess.run(tool, input=secret.encode(), check=True)
    typer.echo("  secret key: copied to the clipboard. Hand it to the tenant, then copy something else over it.\n"
               "  It is not stored anywhere: if it is lost, rotate it with `lake tenants key`.")


@tenants_app.command("add")
def tenants_add(tenant: str = typer.Argument(..., help="e.g. nike"), show: bool = SHOW) -> None:
    """Create a tenant, or re-apply its policy: RustFS user + policy limited to public data and its own zone."""
    from lakehouse import tenants

    key = tenants.add_tenant(tenant)
    typer.echo(f"tenant {tenant}: its key reads public data and raw|optimized/private/tenant_id={tenant}/ only")
    if key:
        hand_over(key, show)
    else:
        typer.echo("  already existed: policy re-applied, key unchanged (`lake tenants key` rotates it)")


@tenants_app.command("key")
def tenants_key(tenant: str = typer.Argument(...), show: bool = SHOW) -> None:
    """Rotate a tenant's storage key: a new secret, the old one stops working at once."""
    from lakehouse import tenants

    hand_over(tenants.rotate_key(tenant), show)
    typer.echo("  the previous secret no longer works")


@tenants_app.command("list")
def tenants_list() -> None:
    """List tenants."""
    from lakehouse import tenants

    for t in tenants.list_tenants():
        typer.echo(t)


def identity_line() -> str:
    from lakehouse import tenants

    kind, tenant = tenants.whoami()
    return {"admin": "as admin (sees every tenant)", "tenant": f"as tenant {tenant}"}.get(
        kind, f"with an invalid key ({settings.s3_access_key!r}: wrong secret, or not a tenant's key)")


@app.command()
def whoami() -> None:
    """Who the key in .env is: admin, or which tenant."""
    typer.echo(f"{settings.s3_access_key}: {identity_line().removeprefix('as ').removeprefix('with ')}")
