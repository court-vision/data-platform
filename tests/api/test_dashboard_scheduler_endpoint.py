"""
GET /v1/dashboard/scheduler: gofer's job runs over a chosen window,
for the Overview's range selector. Token-gated, bounded in hours and in rows.
The runs are stubbed here: no database. What services/job_runs.py reads, against
real points at gofer's cadence, is in tests/integration/test_job_runs.py.
"""

import os
from datetime import datetime, timedelta, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import dashboard
from core.middleware import setup_middleware
from schemas.dashboard import JobRun, SchedulerBucket, SchedulerRunsData
from services import job_runs

_AUTH = {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}
NOW = datetime(2026, 3, 5, 13, 0, tzinfo=timezone.utc)


def _make_app() -> FastAPI:
    app = FastAPI()
    setup_middleware(app)
    app.include_router(dashboard.router, prefix="/v1")
    return app


RUNS = [
    JobRun(id=f"run-{i}", job_name="live-stats", triggered_at=NOW - timedelta(minutes=i), duration_seconds=2.0, result="success",
           http_status=200, attempts=1, request=f"request-{i}")
    for i in range(8)
]


@pytest.fixture
def asked(monkeypatch):
    """Stubs `job_runs.recent`; returns the (hours, limit) it was asked for."""
    asked = []

    def recent(hours, limit=None):
        asked.append((hours, limit))
        return RUNS[:limit]

    async def run_inline(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(job_runs, "recent", recent)
    monkeypatch.setattr(dashboard, "run_in_db_thread", run_inline)
    return asked


@pytest.mark.api
def test_scheduler_requires_bearer_token() -> None:
    assert TestClient(_make_app()).get("/v1/dashboard/scheduler").status_code in (401, 403)


@pytest.mark.api
@pytest.mark.parametrize("hours", ["0", "169", "soon"])
def test_hours_are_bounded_to_a_week(hours) -> None:
    response = TestClient(_make_app()).get(f"/v1/dashboard/scheduler?hours={hours}", headers=_AUTH)
    assert response.status_code == 422


@pytest.mark.api
def test_six_hours_are_every_run(asked) -> None:
    response = TestClient(_make_app()).get("/v1/dashboard/scheduler?hours=6", headers=_AUTH)
    assert response.status_code == 200
    data = response.json()["data"]
    assert (data["hours"], data["truncated"]) == (6, False)
    assert [run["id"] for run in data["runs"]] == [f"run-{i}" for i in range(8)]
    # Every run is in hand, so nothing is counted for the timeline.
    assert (data["buckets"], data["bucket_seconds"]) == (None, None)
    assert asked == [(6, dashboard.SCHEDULER_MAX_RUNS + 1)]


@pytest.mark.api
def test_a_window_holding_more_than_the_cap_says_it_was_cut(asked, monkeypatch) -> None:
    monkeypatch.setattr(dashboard, "SCHEDULER_MAX_RUNS", 5)
    data = TestClient(_make_app()).get("/v1/dashboard/scheduler?hours=3", headers=_AUTH).json()["data"]
    assert data["hours"] == 3
    assert (len(data["runs"]), data["truncated"]) == (5, True)
    assert asked == [(3, 6)]  # one over the cap is how a cut page is told from a full one


@pytest.mark.api
def test_a_window_that_fits_is_not_marked_cut(asked, monkeypatch) -> None:
    monkeypatch.setattr(dashboard, "SCHEDULER_MAX_RUNS", 8)
    data = TestClient(_make_app()).get("/v1/dashboard/scheduler?hours=6", headers=_AUTH).json()["data"]
    assert (len(data["runs"]), data["truncated"]) == (8, False)


@pytest.mark.api
def test_the_status_payload_carries_six_hours(asked) -> None:
    assert dashboard._build_job_runs() == RUNS
    assert asked == [(6, None)]


@pytest.mark.api
def test_a_query_that_fails_is_an_error_not_an_empty_window(asked, monkeypatch) -> None:
    def broken(*_):
        raise RuntimeError("relation ops.metric_points does not exist")

    monkeypatch.setattr(job_runs, "recent", broken)
    response = TestClient(_make_app(), raise_server_exceptions=False).get(
        "/v1/dashboard/scheduler?hours=6", headers=_AUTH,
    )
    assert response.status_code == 500
    assert response.json()["status"] != "success"
    # The status payload's section stays best-effort: one broken read is an empty list there.
    assert dashboard._build_job_runs() == []


@pytest.fixture
def counted(monkeypatch):
    """Stubs `job_runs.counted`; returns the hours it was asked for."""
    counted = []

    def build(hours):
        counted.append(hours)
        at = NOW.replace(tzinfo=None)
        return SchedulerRunsData(
            hours=hours,
            runs=RUNS[:1],
            buckets=[SchedulerBucket(
                job_name="live-stats", start=at - timedelta(minutes=45), runs=90, failed=2, retried=1,
                first_triggered_at=at - timedelta(minutes=45), last_triggered_at=at,
            )],
            bucket_seconds=hours * 3600 // 96,
            truncated=False,
            fetched_at=NOW,
        )

    monkeypatch.setattr(job_runs, "counted", build)
    return counted


@pytest.mark.api
@pytest.mark.parametrize("hours, column_seconds", [(7, 262), (24, 900), (72, 2700), (168, 6300)])
def test_past_six_hours_the_runs_are_counted_not_carried(asked, counted, hours, column_seconds) -> None:
    # gofer has some 10,000 runs on a game night (live-stats every
    # 5 s while a game is on): a day of rows is over the cap, and megabytes.
    response = TestClient(_make_app()).get(f"/v1/dashboard/scheduler?hours={hours}", headers=_AUTH)
    assert response.status_code == 200
    body = response.json()
    data = body["data"]
    assert counted == [hours]
    assert (data["hours"], data["truncated"], data["bucket_seconds"]) == (hours, False, column_seconds)
    assert data["buckets"] == [{
        "job_name": "live-stats", "start": "2026-03-05T12:15:00", "runs": 90, "failed": 2, "retried": 1,
        "first_triggered_at": "2026-03-05T12:15:00", "last_triggered_at": "2026-03-05T13:00:00",
    }]
    assert [run["id"] for run in data["runs"]] == ["run-0"]
    assert body["message"] == f"90 job runs in the last {hours} hours"  # the count, not the rows carried


@pytest.mark.api
def test_the_default_day_is_counted(asked, counted) -> None:
    """The Overview's 24 hours: since live-stats asks every 5 s a game night's
    rows pass the cap, so a day is counted like longer windows."""
    data = TestClient(_make_app()).get("/v1/dashboard/scheduler", headers=_AUTH).json()["data"]
    assert counted == [24] and data["bucket_seconds"] == 900
