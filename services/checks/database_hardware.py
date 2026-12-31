"""
How much memory and processor Postgres's container takes: `database.memory` and `database.cpu`.

Every service reads that of its own container (`metrics_client.hardware`). Nothing of ours runs in the database's, so this
service asks the database for the same files, and pushes what they say as it pushes everything else. gofer's clock says when,
at `POST /hardware/database` (main.py), beside the one for this service's own container.

Only a superuser may read a file of the server, so the database reads these for us, and no others (`ops.machine_file`, the
backend's migration 0105). Both processes import this module, though only the private one is asked, for the reason that
services/checks/price_checks.py gives.
"""

from __future__ import annotations

from typing import Optional

from metrics_client import metric
from metrics_client.hardware import Container

from db.base import db

MEMORY = metric("database.memory", "The memory that Postgres's container takes, with the files that are kept in it", unit="MB")
CPU = metric("database.cpu", "How much of a processor's core Postgres's container took since the last look", unit="% of a core")


def _file(path: str) -> Optional[str]:
    """What is in a file on the database's machine. None where there is no such file."""
    with db.connection_context():
        return db.execute_sql("SELECT ops.machine_file(%s)", (path,)).fetchone()[0]


_postgres = Container(_file)


def look() -> None:
    """Raises when the database can't be asked, which the clock then hears."""
    seen = _postgres.look()
    if seen.memory is not None:
        MEMORY.ok(value=seen.memory, at=seen.at)
    if seen.cpu is not None:
        CPU.ok(value=seen.cpu, at=seen.at)
