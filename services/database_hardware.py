"""
How much memory and processor Postgres's container takes: `database.memory` and `database.cpu`.

Every service reads that of its own container (`metrics_client.hardware`). Nothing of ours runs in the database's, so this
service asks the database for the same files, and pushes what they say as it pushes everything else. /health asks for it
each time and has already answered by then (core/health.py): a look counts for five minutes, and any other call does nothing.

Only a superuser may read a file of the server, which the user in this service's DATABASE_URL is. Declared in a module that
both processes import, for the reason that services/price_checks.py gives.
"""

from __future__ import annotations

from typing import Optional

from cv_core.logging import get_logger
from metrics_client import metric
from metrics_client.container import Container

from db.base import db

log = get_logger("database_hardware")

MEMORY = metric("database.memory", "The memory that Postgres's container takes, with the files that are kept in it", unit="MB")
CPU = metric("database.cpu", "How much of a processor's core Postgres's container took since the last look", unit="% of a core")


def _file(path: str) -> Optional[str]:
    """What is in a file on the database's machine. None where there is no such file."""
    with db.connection_context():
        return db.execute_sql("SELECT pg_read_file(%s, true)", (path,)).fetchone()[0]


_postgres = Container(_file)


def look() -> None:
    try:
        if (seen := _postgres.look()) is None:
            return
        once = f"postgres {seen.slot}"      # both processes look
        if seen.memory is not None:
            MEMORY.ok(value=seen.memory, at=seen.at, once=once)
        if seen.cpu is not None:
            CPU.ok(value=seen.cpu, at=seen.at, once=once)
    except Exception:
        log.exception("database_hardware_not_measured")
