"""
Reading the metrics' points (ops.metric_points, which the metrics proxy writes: the repo moxie) without slowing down everybody
else: on 2026-12-28 one page that read a month of them left the api without a database for half a minute.

What our services measured is moxie's to say, and the dashboard asks it (api/v1/measured.py). Three things are still read from
its tables here: gofer's job runs (services/job_runs.py), the pipelines' runs (services/pipeline_runs.py) and the runs of our own
checks (services/data_quality_service.py). Nothing new should be.
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager

from psycopg2.errors import QueryCanceled

from cv_core.errors import AppError
from db.base import db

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
