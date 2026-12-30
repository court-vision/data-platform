"""
The runs of the pipelines, for the dashboard: the points of the metric `pipeline.run`, one for each run that ended
(services/ops_checks.py). A point is kept for 30 days and says why a run failed in fixed words. What the error said is in
Sentry and in the logs, under the run's id. Older runs are left as a count for each day.

A run that is still going has no point yet. Its pipeline's lock says that it is (core/locks.py). One that a deploy or a
crash cut off gets its point from whoever finds that (services/cut_runs.py), and shows as failed when it began.

Nothing decides from what is read here: a point can come late or be lost. What has run tonight is asked of
nba.pipeline_runs (services/post_game.py).

Times are naive and in UTC, as the dashboard's others are.

Blocking: call these through `run_in_db_thread`.
"""

from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from datetime import date, datetime, time
from typing import Any, Optional

from db.base import db
from schemas.dashboard import PipelineRunEntry
from services.metric_reads import snapshot
from services.ops_checks import CUT_OFF

_OF_THE_RUNS = "FROM ops.metric_points WHERE service = 'data-platform' AND metric = 'pipeline.run'"

# A point is made as its run ends. The backend's migration 0099 gave the first ones their `run`, where it found the run's row.
_FIELDS = f"""
    coalesce(detail->>'run', id::text) AS id,
    (at - make_interval(secs => coalesce(value, 0) / 1000)) AT TIME ZONE 'UTC' AS started_at,
    at AT TIME ZONE 'UTC' AS completed_at,
    CASE WHEN outcome = 'ok' THEN 'success' WHEN outcome = 'refused' AND why <> '{CUT_OFF}' THEN 'not_ready' ELSE 'failed' END AS status,
    value / 1000 AS duration_seconds, (detail->>'records')::int AS records_processed, why
"""

_NEWEST_SQL = f"SELECT {_FIELDS} {_OF_THE_RUNS} AND subject = %(pipeline)s ORDER BY at DESC LIMIT %(limit)s"

# Looked up by the index (service, metric, subject, at): live_game_stats alone runs thousands of times a night
_LATEST_SQL = f"""
SELECT name, newest.*, worked.at AT TIME ZONE 'UTC' AS last_success_at,
       (SELECT count(*) {_OF_THE_RUNS} AND subject = name AND outcome = 'failed'
            AND at > coalesce(worked.at, '-infinity')) AS error_streak
FROM unnest(%(pipelines)s::text[]) AS pipeline (name)
CROSS JOIN LATERAL (SELECT {_FIELDS} {_OF_THE_RUNS} AND subject = name ORDER BY at DESC LIMIT 1) AS newest
LEFT JOIN LATERAL (SELECT at {_OF_THE_RUNS} AND subject = name AND outcome = 'ok' ORDER BY at DESC LIMIT 1) AS worked ON true
"""

# The last day each of them ran at all, worked, and failed, and how often it failed since it worked. A day counts a run that
# was cut off among the refused ones: it is the only one whose point has no value
_DAYS_SQL = """
WITH days AS (
    SELECT subject, day, failed, "values" < points AS cut, max(day) FILTER (WHERE ok > 0) OVER (PARTITION BY subject) AS worked
    FROM ops.metric_days
    WHERE service = 'data-platform' AND metric = 'pipeline.run' AND subject = ANY(%s)
)
SELECT subject, max(day), max(worked), max(day) FILTER (WHERE failed > 0 OR cut),
       coalesce(sum(failed) FILTER (WHERE worked IS NULL OR day > worked), 0)::int
FROM days
GROUP BY subject
"""


@dataclass(frozen=True)
class LatestRuns:
    """How a pipeline stands."""

    newest: PipelineRunEntry
    last_success_at: Optional[datetime]
    error_streak: int               # how many failed since. One that found its source not ready didn't, nor one that was cut off


def _rows(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    cursor = db.execute_sql(sql, params)
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def newest(pipeline: str, limit: int) -> list[PipelineRunEntry]:
    """One pipeline's runs of the last 30 days, the newest first."""
    with snapshot():  # for its limit: a read that takes too long is stopped
        return [PipelineRunEntry(**row) for row in _rows(_NEWEST_SQL, {"pipeline": pipeline, "limit": limit})]


def latest(pipelines: Collection[str]) -> dict[str, LatestRuns]:
    """How each of these pipelines stands, by its name. One that never ran isn't in it."""
    with snapshot():
        return _latest(pipelines)


def _latest(pipelines: Collection[str]) -> dict[str, LatestRuns]:
    found = {}
    for row in _rows(_LATEST_SQL, {"pipelines": sorted(pipelines)}):
        name, worked, streak = row.pop("name"), row.pop("last_success_at"), row.pop("error_streak")
        found[name] = LatestRuns(newest=PipelineRunEntry(**row), last_success_at=worked, error_streak=streak)
    # Runs of more than 30 days ago
    if older := [name for name in pipelines if name not in found or found[name].last_success_at is None]:
        for name, ran, worked, failed, streak in db.execute_sql(_DAYS_SQL, (older,)).fetchall():
            known = found.get(name)
            found[name] = LatestRuns(
                newest=known.newest if known else PipelineRunEntry(
                    id=f"{name} {ran}", started_at=_noon(ran), completed_at=_noon(ran),
                    status="success" if ran == worked else "failed" if ran == failed else "not_ready"),
                last_success_at=_noon(worked) if worked else None, error_streak=streak)
    return found


def _noon(day: date) -> datetime:
    """A day's total has no hour."""
    return datetime.combine(day, time(12))
