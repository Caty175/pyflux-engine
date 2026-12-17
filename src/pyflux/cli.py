import os
import sys
from importlib import import_module
from typing import Annotated

import typer

from .broker.redis import RedisBroker
from .scheduler.engine import PyFlux
from .storage.store import Store
from .workers.redis_worker import serve

cli = typer.Typer(name="pyflux", no_args_is_help=True)
worker = typer.Typer(no_args_is_help=True)
cli.add_typer(worker, name="worker")


@cli.command()
def migrate() -> None:
    """Upgrade PostgreSQL to the latest schema."""
    Store().setup()
    typer.echo("PostgreSQL schema is up to date")


@worker.command()
def start(
    name: Annotated[str, typer.Option("--name")],
    app: Annotated[str, typer.Option("--app", envvar="PYFLUX_APP")] = "pyflux.demo:app",
    queue: Annotated[str | None, typer.Option("--queue")] = None,
    capacity: Annotated[
        int, typer.Option("--capacity", min=1, help="Maximum simultaneous tasks")
    ] = 1,
    durable: Annotated[
        bool, typer.Option("--durable", help="Consume PostgreSQL outbox tasks")
    ] = False,
) -> None:
    """Start a Redis Streams worker."""
    module, sep, attr = app.partition(":")
    if not sep or not module or not attr:
        raise typer.BadParameter("Expected module:attribute", param_hint="--app")
    sys.path.append(os.getcwd())
    registry = getattr(import_module(module), attr, None)
    if not isinstance(registry, PyFlux):
        raise typer.BadParameter("Expected a PyFlux instance", param_hint="--app")
    if durable:
        broker = RedisBroker(queue=queue or os.getenv("PYFLUX_API_QUEUE", "api"))
    elif registry.broker is not None and not queue:
        broker = registry.broker
    else:
        broker = RedisBroker(registry.broker_url, queue=queue)
    try:
        serve(registry, broker, name, Store() if durable else None, capacity=capacity)
    except KeyboardInterrupt:
        pass


def main() -> None:
    cli(prog_name="pyflux")


if __name__ == "__main__":
    main()
