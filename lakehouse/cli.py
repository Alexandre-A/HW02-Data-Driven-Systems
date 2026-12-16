"""Project CLI: `uv run lake --help`."""
import random

import typer

from datagen import generate

from lakehouse import bronze, ops, storage
from lakehouse.arrival import watcher
from lakehouse.middleware import monitor
from lakehouse.config import settings

app = typer.Typer(no_args_is_help=True, help="Multi-tenant lakehouse: platform commands.")


@app.command()
def up() -> None:
    """Create the bucket and apply the ops schema in Postgres (safe to run repeatedly)."""
    created = storage.ensure_bucket()
    typer.echo(f"bucket '{settings.bucket}': {'created' if created else 'already exists'}")
    storage.notify_on_raw()
    typer.echo("webhook: RustFS will report new objects under raw/")
    ops.apply_schema()
    typer.echo("ops schema: applied")


@app.command()
def datagen(
    source: str = typer.Argument(..., help=f"One of: {', '.join(generate.SOURCES)}."),
    fmt: str = typer.Option("jsonl", "--format", help=f"One of: {', '.join(generate.FORMATS)}."),
    files: int = typer.Option(1, help="How many files to drop."),
    rows: int = typer.Option(20, help="Rows per file."),
    tenant: str = typer.Option(None, help="Tenant for private sources (default: every tenant)."),
    seed: int = typer.Option(None, help="Random seed, for repeatable data."),
) -> None:
    """Drop synthetic files of a source, in any format, into raw/."""
    rng = random.Random(seed)
    if source in generate.PRIVATE_SOURCES:
        tenants = [tenant] if tenant else list(generate.SPONSORS)
    else:
        tenants = [tenant]
    for t in tenants:
        for _ in range(files):
            now = generate.now_utc()
            key = generate.raw_key(source, now, fmt, rng, t)
            storage.put_bytes(key, generate.make_file(source, fmt, rng, rows, now, t))
            typer.echo(key)


@app.command()
def watch() -> None:
    """Register new files that land in raw/ (no conversion), as RustFS reports them."""
    typer.echo(f"listening for RustFS events on :{settings.webhook_port}/webhook (Ctrl+C to stop)")
    watcher.serve(settings.webhook_port, lambda f: typer.echo(f"registered  {f.zone:<8} {f.source:<10} {f.path}"))


@app.command()
def query(sql: str = typer.Argument(..., help='SQL over the bronze views, e.g. "SELECT * FROM bronze_news LIMIT 5".')) -> None:
    """Run SQL directly over the raw files: one view, bronze_<source>, per registered source.

    Each run is timed and logged in ops.query_log (the middleware's latency signal).
    """
    con = bronze.connect()
    try:
        # run once into a temp table, so the timing is the query and showing it doesn't run it again
        _, ms = monitor.timed(lambda: con.execute(f"CREATE TEMP TABLE _result AS {sql}"))
    except Exception:
        monitor.log_query(sql, 0, ok=False)
        raise
    monitor.log_query(sql, ms, ok=True)
    result = con.sql("FROM _result")
    result.show(max_width=200)
    typer.echo(f"{con.sql('SELECT count(*) FROM _result').fetchall()[0][0]} rows in {ms:.0f} ms")

middleware = typer.Typer(no_args_is_help=True, help="Compaction middleware.")
app.add_typer(middleware, name="middleware")


@middleware.command()
def status(minutes: int = typer.Option(60, help="Latency window, in minutes.")) -> None:
    """Show each raw partition (files, size) and each source's query latency."""
    lat = monitor.latency(minutes)
    typer.echo(f"{'source':<11} {'zone':<8} {'arrival':<11} {'files':>6} {'total':>10} {'avg':>9}"
               f"   queries/{minutes}m  p95")
    for source, zone, day, files, total, avg in monitor.partitions():
        n, p95 = lat.get(source, (0, None))
        p95_txt = f"{p95:,.0f} ms" if p95 is not None else "-"
        typer.echo(f"{source:<11} {zone:<8} {day!s:<11} {files:>6} {total / 1024:>8.1f}KB {avg / 1024:>7.1f}KB"
                   f"   {n:>10}  {p95_txt}")
