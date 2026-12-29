"""
The test database: its tables as the backend's migrations make them, which is the only place they are written. So a column
or a word that production refuses is refused here too.

The migrations are read from the backend's checkout beside this one, or from BACKEND_MIGRATIONS.
"""

import os
from contextlib import contextmanager
from pathlib import Path

import pytest
from yoyo import get_backend, read_migrations

from core.settings import settings
from db.base import db

MIGRATIONS = Path(os.environ.get("BACKEND_MIGRATIONS") or Path(__file__).resolve().parents[2] / "backend" / "migrations")


def migrate() -> None:
    """Brings the test database up to the newest migration."""
    if not MIGRATIONS.is_dir():
        pytest.exit(f"The database tests need the backend's migrations, and there are none in {MIGRATIONS}: "
                    "clone the backend beside this repo, or say where they are in BACKEND_MIGRATIONS", returncode=1)
    with get_backend(settings.database_url) as backend, backend.lock():
        backend.apply_migrations(backend.to_apply(read_migrations(str(MIGRATIONS))))


@contextmanager
def without(*tables: str):
    """A database whose migrations haven't made these tables yet."""
    for table in tables:
        db.execute_sql(f"ALTER TABLE {table} RENAME TO {table.split('.')[1]}_away")
    try:
        yield
    finally:
        for table in tables:
            db.execute_sql(f"ALTER TABLE {table}_away RENAME TO {table.split('.')[1]}")
