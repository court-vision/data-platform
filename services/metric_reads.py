"""
Reading the metrics' points (ops.metric_points, which the metrics proxy writes: the repo moxie) without slowing down everybody
else. A month of them is hundreds of megabytes, on the database that the app answers from: on 2026-12-28 one page that read them
all left the api without a database for half a minute.

So a window of days reads the daily totals (ops.metric_days) wherever they can say it, asks the totals how many points it would
have to read where they can't, and goes without above READ_AT_MOST. What is still too slow is cut off here.
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager

from psycopg2.errors import QueryCanceled

from cv_core.errors import AppError
from db.base import db

READ_AT_MOST = 10_000       # points
CUT_OFF_MS = 5_000          # for each query


class TooSlowToReadError(AppError):
    status_code = 504
    error_code = "TOO_SLOW_TO_READ"
    default_message = "That was too much to read at once, so it was stopped. A shorter window may be answered."
    log_level = "warning"


@contextmanager
def snapshot() -> Generator[None]:
    """One snapshot for a page's several queries, so that they are all of the same moment. Postgres is told not to compile
    them, which over many points takes longer than it saves, and to stop one that runs for too long."""
    try:
        with db.atomic(isolation_level="REPEATABLE READ"):
            db.execute_sql("SET LOCAL jit = off")
            db.execute_sql(f"SET LOCAL statement_timeout = {CUT_OFF_MS}")
            yield
    except QueryCanceled as error:
        raise TooSlowToReadError() from error
