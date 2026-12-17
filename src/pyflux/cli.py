import argparse
import os
import sys
from importlib import import_module

from .broker.redis import RedisBroker
from .scheduler.engine import PyFlux
from .storage.store import Store
from .workers.redis_worker import serve


def main() -> None:
    parser = argparse.ArgumentParser(prog="pyflux")
    commands = parser.add_subparsers(dest="component", required=True)
    commands.add_parser("migrate", help="Upgrade PostgreSQL to the latest schema")
    worker = commands.add_parser("worker")
    worker.add_argument("action", choices=["start"])
    worker.add_argument("--name", required=True)
    worker.add_argument("--app", default=os.getenv("PYFLUX_APP", "pyflux.demo:app"))
    worker.add_argument("--queue")
    worker.add_argument(
        "--capacity", type=int, default=1, help="Maximum simultaneous tasks (default 1)"
    )
    worker.add_argument(
        "--durable", action="store_true", help="Consume PostgreSQL outbox tasks"
    )
    args = parser.parse_args()
    if args.component == "migrate":
        Store().setup()
        print("PostgreSQL schema is up to date")
        return
    if args.capacity < 1:
        worker.error("--capacity must be positive")
    module, sep, attr = args.app.partition(":")
    if not sep:
        parser.error("--app must be module:attribute")
    sys.path.append(os.getcwd())
    app = getattr(import_module(module), attr)
    if not isinstance(app, PyFlux):
        parser.error("--app must reference a PyFlux instance")
    try:
        queue = args.queue or (
            os.getenv("PYFLUX_API_QUEUE", "api") if args.durable else None
        )
        serve(
            app,
            app.broker
            if app.broker is not None and not args.durable and not queue
            else RedisBroker(None if args.durable else app.broker_url, queue=queue),
            args.name,
            Store() if args.durable else None,
            capacity=args.capacity,
        )
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
