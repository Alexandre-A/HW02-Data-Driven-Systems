"""Project CLI: `uv run lake --help`."""
import typer

from lakehouse import ops, storage
from lakehouse.config import settings

app = typer.Typer(no_args_is_help=True)


@app.command()
def up() -> None:
    """Create the bucket and apply the ops schema in Postgres (safe to run repeatedly)."""
    created = storage.ensure_bucket()
    typer.echo(f"bucket '{settings.bucket}': {'created' if created else 'already exists'}")
    ops.apply_schema()
    typer.echo("ops schema: applied")


@app.callback()
def main() -> None:
    """Multi-tenant lakehouse: platform commands."""
