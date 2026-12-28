"""
The runs of gofer's jobs, for the dashboard: the points of the metric `job.run`, one for each run, which gofer's clock and flows
send to the metrics proxy (gofer's internal/reporter). The points are kept for 30 days. What an answer or an error said is in the
logs, under the run's request id.

Times are naive and in UTC, as the dashboard's others are.

Blocking: call these through `run_in_db_thread`.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from db.base import db
from schemas.dashboard import JobRun, SchedulerBucket, SchedulerRunsData
from services.latency_service import snapshot

# Until December 29, 2026 gofer reported its runs to this service, which sent the points
SERVICES = ["clock", "flows", "data-platform"]

# Both mirror the timeline: SLOTS in dashboard/src/lib/timeline.ts, and LISTED in SchedulerTimeline.tsx (the failed or
# retried runs one mark's popover lists).
COLUMNS = 96
LISTED = 5

_FIELDS = """
    id::text, subject AS job_name, at AT TIME ZONE 'UTC' AS triggered_at, value / 1000 AS duration_seconds,
    CASE outcome WHEN 'failed' THEN 'failure' ELSE 'success' END AS result, (labels->>'status')::int AS http_status,
    coalesce((detail->>'tries')::int, 1) AS attempts, why, detail->>'request' AS request
"""

# The day picks the table's partitions
_RUNS = f"""
    SELECT {_FIELDS}
    FROM ops.metric_points
    WHERE metric = 'job.run' AND service = ANY(%(services)s)
        AND day >= (%(since)s AT TIME ZONE 'UTC')::date AND at >= %(since)s
"""

_RECENT_SQL = _RUNS + "ORDER BY at DESC LIMIT %(limit)s"

# Every run in the window, counted per job and column. `retried` is the timeline's own word for a success that took more
# than one attempt.
_COUNTS_SQL = f"""
SELECT job_name,
       floor(extract(epoch FROM triggered_at) / %(seconds)s)::bigint AS col,
       count(*) AS runs,
       count(*) FILTER (WHERE result = 'failure') AS failed,
       count(*) FILTER (WHERE result <> 'failure' AND attempts > 1) AS retried,
       min(triggered_at) AS first_triggered_at,
       max(triggered_at) AS last_triggered_at
FROM ({_RUNS}) AS run
GROUP BY job_name, col
ORDER BY job_name, col
"""

# The runs a mark can open: each job-and-column's newest, and its newest few that failed or were retried. Bounded by the
# columns, not by the runs.
_OPENED_SQL = f"""
SELECT id, job_name, triggered_at, duration_seconds, result, http_status, attempts, why, request
FROM (
    SELECT run.*,
           row_number() OVER (PARTITION BY job_name, col ORDER BY triggered_at DESC) AS newest,
           row_number() OVER (PARTITION BY job_name, col, troubled ORDER BY triggered_at DESC) AS newest_of_its_kind
    FROM (
        SELECT *, floor(extract(epoch FROM triggered_at) / %(seconds)s) AS col, (result = 'failure' OR attempts > 1) AS troubled
        FROM ({_RUNS}) AS run
    ) AS run
) AS ranked
WHERE newest = 1 OR (troubled AND newest_of_its_kind <= %(listed)s)
ORDER BY triggered_at DESC
"""

# Each job's newest run, looked up by the index (service, metric, subject, at): live-stats alone is 10,000 a day.
_LATEST_SQL = f"""
SELECT DISTINCT ON (job_name) found.*
FROM unnest(%(services)s::text[]) AS sent (by_service)
CROSS JOIN unnest(%(jobs)s::text[]) AS job (name)
CROSS JOIN LATERAL (
    SELECT {_FIELDS}
    FROM ops.metric_points
    WHERE metric = 'job.run' AND service = by_service AND subject = name
    ORDER BY at DESC
    LIMIT 1
) AS found
ORDER BY job_name, triggered_at DESC
"""


def _rows(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    cursor = db.execute_sql(sql, {"services": SERVICES, **params})
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def recent(hours: int, limit: Optional[int] = None) -> list[JobRun]:
    """The runs of the last `hours` hours, newest first."""
    since = datetime.now(timezone.utc) - timedelta(hours=hours)
    return [JobRun(**row) for row in _rows(_RECENT_SQL, {"since": since, "limit": limit})]


def latest(jobs: Iterable[str]) -> dict[str, JobRun]:
    """The newest run of each of these jobs, by its name."""
    return {row["job_name"]: JobRun(**row) for row in _rows(_LATEST_SQL, {"jobs": sorted(jobs)})}


def counted(hours: int, now: Optional[datetime] = None) -> SchedulerRunsData:
    """
    Every run of a longer window counted per job and column, and in full only the runs a mark can open. A week at gofer's
    cadence is a few hundred counts and runs, not seventy thousand.

    A column is the window cut in COLUMNS, measured from the epoch rather than from the window's start, so it holds the same
    runs from one poll to the next. `now` pins the window's end, for tests.
    """
    now = now or datetime.now(timezone.utc)
    seconds = hours * 3600 // COLUMNS
    params = {"since": now - timedelta(hours=hours), "seconds": seconds, "listed": LISTED}
    # One snapshot for both reads: a run that came between them would open from a mark whose counts leave it out.
    with snapshot():
        columns = _rows(_COUNTS_SQL, params)
        opened = _rows(_OPENED_SQL, params)
    return SchedulerRunsData(
        hours=hours,
        runs=[JobRun(**row) for row in opened],
        buckets=[
            SchedulerBucket(start=datetime.fromtimestamp(column.pop("col") * seconds, timezone.utc).replace(tzinfo=None), **column)
            for column in columns
        ],
        bucket_seconds=seconds,
        truncated=False,  # nothing is cut: what is not carried is counted
        fetched_at=now,
    )
