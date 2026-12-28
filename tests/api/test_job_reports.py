"""
POST /v1/internal/cron/job-runs: each run that gofer reports is kept as a row and measured as
`job.run`, whose rules say how many failures in a row of a job the owners hear of. The row's write
is stubbed: no database.
"""

import os
from datetime import datetime, timedelta, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import cron as cron_module

AT = datetime(2026, 8, 26, 1, 0, tzinfo=timezone.utc)
PATH = "/v1/internal/cron/job-runs"


@pytest.fixture
def kept(monkeypatch):
    rows = []

    class FakeCronJobRun:
        @staticmethod
        def create(**fields):
            rows.append(fields)

    async def same_thread(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(cron_module, "CronJobRun", FakeCronJobRun)
    monkeypatch.setattr(cron_module, "run_in_db_thread", same_thread)
    return rows


@pytest.fixture
def client(kept):
    app = FastAPI()
    app.include_router(cron_module.router, prefix="/v1/internal")
    return TestClient(app)


def _report(client, job, result="success", status=200, **extra):
    res = client.post(PATH, headers={"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}, json={
        "job_name": job, "triggered_at": AT.isoformat(), "completed_at": (AT + timedelta(seconds=2)).isoformat(),
        "duration_ms": 2000, "result": result, "http_status": status, "attempts": 1, "error_message": None, **extra})
    assert (res.status_code, res.json()) == (201, {"status": "ok"})


@pytest.mark.api
@pytest.mark.parametrize("result, status, outcome, why", [
    ("success", 200, "ok", None),
    ("failure", 502, "failed", "HTTP 502"),
    ("failure", None, "failed", "no answer"),
    ("failure", 200, "failed", "it answered that it failed"),       # a batch whose pipeline failed answers 200
])
def test_a_reported_run_is_kept_and_measured(client, kept, measured, result, status, outcome, why):
    _report(client, "post-game", result, status, error_message="Traceback: what the answer said, which no point holds")

    assert [(row["job_name"], row["result"], row["http_status"]) for row in kept] == [("post-game", result, status)]
    (point,) = measured("job.run")
    assert (point["subject"], point["outcome"], point["value"], point.get("why")) == ("post-game", outcome, 2000, why)
    assert datetime.fromisoformat(point["at"]) == AT        # when it ran, however late the report comes
    assert not {"labels", "detail"} & set(point)


@pytest.mark.api
def test_a_report_that_could_not_be_kept_is_not_measured_yet(client, monkeypatch, measured):
    """gofer sends it once more, and one run is one failure."""
    def down(**fields):
        raise RuntimeError("the database is down")

    monkeypatch.setattr(cron_module.CronJobRun, "create", staticmethod(down))
    with pytest.raises(RuntimeError):
        _report(client, "post-game", "failure", 502)
    assert not measured("job.run")


@pytest.mark.api
def test_job_runs_require_the_pipeline_token(client):
    assert client.post(PATH, json={}).status_code in (401, 403)
