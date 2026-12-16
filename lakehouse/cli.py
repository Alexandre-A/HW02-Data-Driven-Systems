"""Project CLI: `uv run lake --help`."""
import random

import typer

from datagen import generate

from lakehouse import bronze, ops, storage
from lakehouse.arrival import watcher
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
    news: int = typer.Option(3, help="How many news files (JSON lines) to drop."),
    articles: int = typer.Option(20, help="Articles per news file."),
    pageviews: int = typer.Option(1, help="How many pageviews files (CSV) to drop."),
    seed: int = typer.Option(None, help="Random seed, for repeatable data."),
) -> None:
    """Drop synthetic public files into raw/, exactly as a source would deliver them."""
    rng = random.Random(seed)
    for _ in range(news):
        key = generate.raw_key("news", generate.now_utc(), "jsonl", rng)
        storage.put_bytes(key, generate.news_jsonl(rng, articles, generate.now_utc()))
        typer.echo(key)
    for _ in range(pageviews):
        key = generate.raw_key("pageviews", generate.now_utc(), "csv", rng)
        storage.put_bytes(key, generate.pageviews_csv(rng, generate.now_utc().date()))
        typer.echo(key)


@app.command()
def watch() -> None:
    """Register new files that land in raw/ (no conversion), as RustFS reports them."""
    typer.echo(f"listening for RustFS events on :{settings.webhook_port}/webhook (Ctrl+C to stop)")
    watcher.serve(settings.webhook_port, lambda f: typer.echo(f"registered  {f.zone:<8} {f.source:<10} {f.path}"))


@app.command()
def query(sql: str = typer.Argument(..., help='SQL over the bronze views, e.g. "SELECT * FROM bronze_news LIMIT 5".')) -> None:
    """Run SQL directly over the raw files (views: bronze_news, bronze_pageviews)."""
    bronze.connect().sql(sql).show(max_width=200)
