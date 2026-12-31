from __future__ import annotations

import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import quality
from services.checks.data_quality_service import CheckResult, QualityRun


class _FakeService:
    def __init__(self):
        self._run_id = str(uuid.uuid4())

    def run_checks(self, check_names=None, triggered_by: str = "manual"):
        at = datetime(2026, 3, 4, 10, 0, tzinfo=timezone.utc)
        run = QualityRun(self._run_id, triggered_by, at, at + timedelta(seconds=1), total_checks=1, passed_checks=0)
        return run, [CheckResult("player_ownership_ran_for_last_game_night", at, "failed", "warning", 1, "it didn't run",
                                 [{"game_date": "2026-03-03"}], 12)]


def _make_app() -> FastAPI:
    app = FastAPI()
    app.include_router(quality.router, prefix="/v1/internal")
    return app


@pytest.mark.api
def test_quality_endpoints_require_auth() -> None:
    client = TestClient(_make_app())
    res = client.post("/v1/internal/quality/run")
    assert res.status_code in (401, 403)


@pytest.mark.api
def test_a_run_answers_with_what_it_found(monkeypatch) -> None:
    fake = _FakeService()
    monkeypatch.setattr(quality, "_service", fake)

    client = TestClient(_make_app())
    token = os.environ.get("PIPELINE_API_TOKEN", "test-token")
    headers = {"Authorization": f"Bearer {token}"}

    run_res = client.post("/v1/internal/quality/run", headers=headers)
    assert run_res.status_code == 200
    run_payload = run_res.json()
    assert run_payload["status"] == "success"
    # What it found, without waiting for it to be stored
    assert (run_payload["data"]["status"], run_payload["data"]["duration_seconds"]) == ("failed", 1.0)
    assert run_payload["data"]["checks"] == [{
        "check_name": "player_ownership_ran_for_last_game_night", "status": "failed", "severity": "warning", "failures": 1,
        "message": "it didn't run", "details": {"failures": 1, "sample": [{"game_date": "2026-03-03"}]}, "duration_ms": 12}]


@pytest.mark.api
def test_a_run_of_no_check_there_is_says_so() -> None:
    res = TestClient(_make_app()).post("/v1/internal/quality/run?checks=not_a_check", headers={
        "Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"})
    assert (res.status_code, res.json()["detail"]) == (422, "there is no check named not_a_check")
