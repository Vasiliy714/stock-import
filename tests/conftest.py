from __future__ import annotations

import os
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"


def _force_test_database_url() -> str:
    current = os.environ.get(
        "DATABASE_URL",
        "postgresql+psycopg://stock:stock@postgres:5432/stock_import",
    )
    url = make_url(current)
    database = url.database or "stock_import"
    if not database.endswith("_test"):
        url = url.set(database=f"{database}_test")
        os.environ["DATABASE_URL"] = str(url)
    return str(make_url(os.environ["DATABASE_URL"]))


_force_test_database_url()

from stock_import.settings import get_settings  # noqa: E402

get_settings.cache_clear()

from stock_import.infrastructure.db.session import engine  # noqa: E402


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "integration: нужны PostgreSQL/MinIO")


def _ensure_test_database() -> None:
    url = make_url(get_settings().database_url)
    database = url.database or ""
    if not database.endswith("_test"):
        raise RuntimeError(f"тесты требуют базу *_test, сейчас {database!r}")
    if not all(char.isalnum() or char == "_" for char in database):
        raise RuntimeError(f"недопустимое имя тестовой базы {database!r}")
    admin = url.set(database="postgres")
    admin_engine = create_engine(admin)
    try:
        with admin_engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            exists = connection.execute(
                text("SELECT 1 FROM pg_database WHERE datname = :name"),
                {"name": database},
            ).scalar()
            if not exists:
                connection.execute(text(f'CREATE DATABASE "{database}"'))
    finally:
        admin_engine.dispose()


def _upgrade_schema() -> None:
    from alembic import command
    from alembic.config import Config

    root = Path(__file__).resolve().parents[1]
    config = Config(str(root / "alembic.ini"))
    config.set_main_option("script_location", str(root / "alembic"))
    config.set_main_option("sqlalchemy.url", get_settings().database_url)
    command.upgrade(config, "head")


_POSTGRES_OK: bool | None = None


def postgres_available() -> bool:
    global _POSTGRES_OK
    if _POSTGRES_OK is not None:
        return _POSTGRES_OK
    try:
        _ensure_test_database()
        _upgrade_schema()
        with engine.connect() as connection:
            connection.exec_driver_sql("SELECT 1")
        _POSTGRES_OK = True
    except Exception:
        _POSTGRES_OK = False
    return _POSTGRES_OK


requires_infra = pytest.mark.skipif(
    not postgres_available(),
    reason="PostgreSQL недоступен",
)
