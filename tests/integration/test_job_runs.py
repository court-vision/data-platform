"""
services/job_runs.py against Postgres: the scheduler's windows, from points at gofer's cadence.

gofer measures every run. Its registry (gofer internal/jobs/registry.go) has live-stats for 16 hours a day, every 5 seconds
while a game is on and every 15 the rest of the time (the job rests on the endpoint's quiet answers). Beside it stand here
two jobs every 15 minutes for half a day each, two daily ones and a weekly one: about 6,800 runs a day, with six hours of
games a night. A day and a week of them have to come back whole, and small.
"""

from __future__ import annotations

import threading
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from db.base import db
from services import job_runs
from tests.metric_tables import TABLES, drop_metric_tables

pytestmark = pytest.mark.integration

NOW = datetime(2026, 3, 5, 13, 0, tzinfo=timezone.utc)  # a Thursday
SEEDED_FROM = datetime(2026, 2, 25, 0, 0)               # more than a week before
WEEK, THREE_DAYS = 168, 72

LIVE_HOURS = {*range(16, 24), *range(0, 8)}       # */5 * 16-23,0-7 * * * (with seconds)
GAME_HOURS = {23, *range(0, 5)}                   # every 5 s; quiet answers rest it to 15 s otherwise
PRE_GAME_HOURS = {*range(13, 24), 0, 1}           # 0/15 13-23,0-1 * * *
POST_GAME_HOURS = set(range(2, 14))               # 0/15 2-13 * * *

A_FAILURE = datetime(2026, 2, 27, 9, 15)          # post-game, six days back
A_RETRY = datetime(2026, 3, 1, 20, 0, 30)         # live-stats, four days back
AN_OUTAGE = datetime(2026, 3, 3, 3, 0)            # live-stats, in game time: eight polls in a row from here


def registry_firings(start: datetime, end: datetime) -> list[tuple[str, datetime]]:
    """Every (job, moment) gofer's registry fires in [start, end], UTC."""
    firings = []
    at = start
    while at <= end:
        on_the_minute = at.second == 0
        quarter = on_the_minute and at.minute in (0, 15, 30, 45)
        on_the_hour = on_the_minute and at.minute == 0
        if at.hour in LIVE_HOURS and (at.hour in GAME_HOURS or at.second % 15 == 0):
            firings.append(("live-stats", at))
        if quarter and at.hour in PRE_GAME_HOURS:
            firings.append(("pre-game", at))
        if quarter and at.hour in POST_GAME_HOURS:
            firings.append(("post-game", at))
        if on_the_hour and at.hour == 6:
            firings.append(("playoffs", at))
        if on_the_hour and at.hour == 11:
            firings.append(("preseason-market", at))
        if on_the_hour and at.hour == 12 and at.weekday() == 0:
            firings.append(("schedule-sync", at))
        at += timedelta(seconds=5)
    return firings


def _keep(runs: list[tuple[str, datetime]], **said) -> None:
    """The points of these runs, as gofer sends them. `said` is what else is true of all of them."""
    points = []
    for job, at in runs:
        outage = job == "live-stats" and AN_OUTAGE <= at < AN_OUTAGE + timedelta(seconds=40)
        failed = outage or (job, at) == ("post-game", A_FAILURE)
        tries = 3 if failed or (job, at) == ("live-stats", A_RETRY) else 1
        point = dict(
            id=str(uuid.uuid4()), at=at.replace(tzinfo=timezone.utc), service="clock" if job == "live-stats" else "flows", subject=job,
            outcome="failed" if failed else "ok", value=2000.0, status="503" if failed else "200",
            why="answered 503" if failed else None, detail=f'{{"request": "r-{job}"{", \"tries\": 3" if tries > 1 else ""}}}',
        )
        points.append(point | said)
    columns = {name: [point[name] for point in points] for name in points[0]}
    db.execute_sql("""
        INSERT INTO ops.metric_points (day, metric, id, at, service, subject, outcome, value, labels, why, detail)
        SELECT (at AT TIME ZONE 'UTC')::date, 'job.run', id::uuid, at, service, subject, outcome, value,
            CASE WHEN status IS NOT NULL THEN jsonb_build_object('status', status) END, why, detail::jsonb
        FROM unnest(%(id)s::text[], %(at)s::timestamptz[], %(service)s::text[], %(subject)s::text[], %(outcome)s::text[],
            %(value)s::double precision[], %(status)s::text[], %(why)s::text[], %(detail)s::text[])
            AS point (id, at, service, subject, outcome, value, status, why, detail)""", columns)


@pytest.fixture(scope="module")
def firings(integration_db) -> list[tuple[str, datetime]]:
    """Eight days and a bit at the registry's cadence, written once for the module."""
    drop_metric_tables()
    db.execute_sql(TABLES)
    seeded = registry_firings(SEEDED_FROM, NOW.replace(tzinfo=None))
    _keep(seeded)
    yield seeded
    drop_metric_tables()


def _within(firings, hours: int) -> list[tuple[str, datetime]]:
    since = (NOW - timedelta(hours=hours)).replace(tzinfo=None)
    return [(job, at) for job, at in firings if at >= since]


def test_the_seed_is_the_registrys_cadence(firings):
    one_day = _within(firings, 24)
    per_job = {job: sum(1 for name, _ in one_day if name == job) for job, _ in one_day}
    # 6 h of 5-second polls and 10 h of 15-second ones, 13 h and 12 h of
    # quarter hours (and the one at this very minute), two daily jobs.
    assert per_job == {
        "live-stats": 6720, "pre-game": 53, "post-game": 49, "playoffs": 1, "preseason-market": 1,
    }
    assert len(_within(firings, WEEK)) > 47_000


def test_a_week_comes_back_whole(firings):
    data = job_runs.counted(WEEK, now=NOW)
    in_window = _within(firings, WEEK)

    assert data.truncated is False
    assert sum(bucket.runs for bucket in data.buckets) == len(in_window)
    # The oldest run counted is the window's first, seven days back.
    since = (NOW - timedelta(hours=WEEK)).replace(tzinfo=None)
    assert min(bucket.first_triggered_at for bucket in data.buckets) == since
    # Every lane reaches back, not only the one that fires most.
    for job in ("live-stats", "pre-game", "post-game", "playoffs", "preseason-market"):
        oldest = min(b.first_triggered_at for b in data.buckets if b.job_name == job)
        assert oldest == min(at for name, at in in_window if name == job), job
    assert [b.runs for b in data.buckets if b.job_name == "schedule-sync"] == [1]


def test_a_week_is_a_small_reply(firings):
    data = job_runs.counted(WEEK, now=NOW)
    # 47,000 rows are megabytes. Counts and the rows a mark can open are not.
    assert len(data.buckets) < 400 and len(data.runs) < 400
    assert len(data.model_dump_json()) < 200_000


def test_three_days_and_a_week_are_different_windows(firings):
    week = job_runs.counted(WEEK, now=NOW)
    three_days = job_runs.counted(THREE_DAYS, now=NOW)

    assert (week.bucket_seconds, three_days.bucket_seconds) == (6300, 2700)  # the window in 96 columns
    assert sum(b.runs for b in three_days.buckets) == len(_within(firings, THREE_DAYS))
    since = (NOW - timedelta(hours=THREE_DAYS)).replace(tzinfo=None)
    assert min(b.first_triggered_at for b in three_days.buckets) == since
    assert sum(b.runs for b in three_days.buckets) < sum(b.runs for b in week.buckets)


def test_a_day_comes_back_counted_and_small(firings):
    """The Overview's 24 hours: a game night's rows pass the rows cap (8,000
    with the other jobs' minute ticks), so a day is counted as longer windows are."""
    data = job_runs.counted(24, now=NOW)

    assert data.bucket_seconds == 900  # a quarter hour a column
    assert sum(b.runs for b in data.buckets) == len(_within(firings, 24))
    assert len(data.model_dump_json()) < 100_000


def test_every_run_is_counted_in_the_column_it_fired_in(firings):
    data = job_runs.counted(WEEK, now=NOW)
    width = timedelta(seconds=data.bucket_seconds)
    epoch = datetime(1970, 1, 1)
    for bucket in data.buckets:
        # Columns are cut from the epoch, so they stay put from poll to poll.
        assert (bucket.start - epoch) % width == timedelta(0)
        assert bucket.start <= bucket.first_triggered_at <= bucket.last_triggered_at < bucket.start + width
    keys = [(b.job_name, b.start) for b in data.buckets]
    assert len(set(keys)) == len(keys)


def test_a_run_that_failed_or_was_retried_comes_as_a_row(firings):
    data = job_runs.counted(WEEK, now=NOW)

    failure, = [run for run in data.runs if run.triggered_at == A_FAILURE and run.job_name == "post-game"]
    assert (failure.result, failure.http_status, failure.attempts) == ("failure", 503, 3)
    assert (failure.why, failure.request, failure.duration_seconds) == ("answered 503", "r-post-game", 2.0)
    column, = [b for b in data.buckets if b.job_name == "post-game" and b.start <= A_FAILURE < b.start + timedelta(seconds=6300)]
    assert (column.failed, column.retried) == (1, 0) and column.runs > 1

    retry, = [run for run in data.runs if run.triggered_at == A_RETRY]
    assert (retry.result, retry.attempts) == ("success", 3)
    column, = [b for b in data.buckets if b.job_name == "live-stats" and b.start <= A_RETRY < b.start + timedelta(seconds=6300)]
    assert (column.failed, column.retried) == (0, 1)


def test_a_column_of_failures_is_counted_in_full_and_listed_in_part(firings):
    data = job_runs.counted(WEEK, now=NOW)
    column, = [b for b in data.buckets if b.job_name == "live-stats" and b.start <= AN_OUTAGE < b.start + timedelta(seconds=6300)]
    assert column.failed == 8

    width = timedelta(seconds=6300)
    carried = [run for run in data.runs if run.job_name == "live-stats" and column.start <= run.triggered_at < column.start + width]
    troubled = [run for run in carried if run.result == "failure"]
    # The newest five of the eight, and the column's newest run of all.
    assert [run.triggered_at for run in troubled] == [
        AN_OUTAGE + timedelta(seconds=5 * i) for i in (7, 6, 5, 4, 3)
    ]
    assert carried[0].triggered_at == column.last_triggered_at and len(carried) == 6


def test_a_run_alone_in_its_column_comes_as_a_row(firings):
    data = job_runs.counted(WEEK, now=NOW)
    carried = {(run.job_name, run.triggered_at) for run in data.runs}
    alone = [b for b in data.buckets if b.job_name == "playoffs"]
    assert len(alone) == 7 and all(b.runs == 1 for b in alone)
    assert all((b.job_name, b.first_triggered_at) in carried for b in alone)
    # And every column's newest run, whatever the job.
    assert all((b.job_name, b.last_triggered_at) in carried for b in data.buckets)


def test_runs_are_newest_first(firings):
    data = job_runs.counted(WEEK, now=NOW)
    times = [run.triggered_at for run in data.runs]
    assert times == sorted(times, reverse=True)


def test_a_run_that_comes_between_the_two_reads_is_in_neither(firings, monkeypatch):
    """Counts and runs come from one snapshot: a failure that comes in while the window is read must not open from a mark
    whose counts say all went well."""
    late = (NOW - timedelta(seconds=58)).replace(tzinfo=None)  # off the 5-second grid
    mine = str(uuid.uuid4())

    def elsewhere():
        with db.connection_context():  # this thread's own connection, autocommit
            _keep([("live-stats", late)], id=mine, outcome="failed", status="503")

    real_rows = job_runs._rows
    reads = []

    def rows(sql, params):
        if reads:  # the first read is done: the run lands before the second
            sender = threading.Thread(target=elsewhere)
            sender.start()
            sender.join()
        reads.append(sql)
        return real_rows(sql, params)

    monkeypatch.setattr(job_runs, "_rows", rows)
    try:
        data = job_runs.counted(24, now=NOW)
    finally:
        db.execute_sql("DELETE FROM ops.metric_points WHERE id = %s", (mine,))

    assert len(reads) == 2
    assert sum(b.runs for b in data.buckets) == len(_within(firings, 24))
    assert all(run.triggered_at != late for run in data.runs)


def test_the_newest_run_of_each_job(firings):
    runs = job_runs.latest(["live-stats", "schedule-sync", "never-ran"])
    assert {job: run.triggered_at for job, run in runs.items()} == {
        job: max(at for name, at in firings if name == job) for job in ("live-stats", "schedule-sync")}


@pytest.fixture
def lately(metric_tables):
    now = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
    _keep([("news", now - timedelta(minutes=minutes)) for minutes in (30, 20, 60 * 7)])
    # From before gofer sent its own: it said neither the status nor the request
    _keep([("news", now - timedelta(minutes=10))], service="data-platform", outcome="failed", status=None, why="HTTP 502", detail=None)
    _keep([("news", now - timedelta(minutes=5))], service="backend")  # not a job of gofer's
    return now


def test_the_last_hours_newest_first(lately):
    runs = job_runs.recent(6)
    assert [run.triggered_at for run in runs] == [lately - timedelta(minutes=minutes) for minutes in (10, 20, 30)]
    assert [run.id for run in job_runs.recent(6, limit=2)] == [run.id for run in runs[:2]]
    old, new, _ = runs
    assert (old.result, old.http_status, old.attempts, old.why, old.request) == ("failure", None, 1, "HTTP 502", None)
    assert (new.result, new.http_status, new.attempts, new.why, new.request) == ("success", 200, 1, None, "r-news")
    assert job_runs.latest(["news"])["news"] == old
