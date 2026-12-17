from pathlib import Path
from threading import Lock

import psycopg
from alembic import command
from alembic.config import Config
from sqlalchemy import Engine, create_engine
from sqlalchemy.pool import NullPool

# Alembic installs process-wide proxies while running an environment.
_migration_lock = Lock()


def database_engine(dsn: str) -> Engine:
    return create_engine(
        "postgresql+psycopg://",
        creator=lambda: psycopg.connect(dsn, connect_timeout=3),
        poolclass=NullPool,
    )


def upgrade(engine: Engine) -> None:
    config = Config()
    config.set_main_option(
        "script_location",
        str(Path(__file__).with_name("migrations")).replace("%", "%%"),
    )
    with _migration_lock, engine.begin() as connection:
        connection.exec_driver_sql("SELECT pg_advisory_xact_lock(701023)")
        config.attributes["connection"] = connection
        command.upgrade(config, "head")
