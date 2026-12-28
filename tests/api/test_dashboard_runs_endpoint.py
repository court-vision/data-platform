"""
GET /v1/dashboard/pipelines/{name}/runs: one pipeline's config and its run
history. The summary is a pure function over the runs, and the endpoint's test
stubs the query. The reads themselves: tests/integration/test_pipeline_runs.py.
"""

import os
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import dashboard
from core.middleware import setup_middleware
from core.settings import settings
from pipelines import PIPELINE_REGISTRY, PipelineCategory
from schemas.dashboard import PipelineInfo, PipelineRunEntry, PipelineRunsData

_AUTH = {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}


def _make_app() -> FastAPI:
    app = FastAPI()
    setup_middleware(app)  # the JSON error envelope, for the 404
    app.include_router(dashboard.router, prefix="/v1")
    return app


def _run(status="success", started=(2026, 3, 5, 7, 0), seconds=12.0, records=240, why=None, id="r1"):
    started_at = datetime(*started)
    return PipelineRunEntry(
        id=id, started_at=started_at, completed_at=started_at + timedelta(seconds=seconds), status=status,
        duration_seconds=seconds, records_processed=records if status == "success" else None, why=why,
    )


@pytest.mark.unit
class TestSummarizeRuns:
    def test_counts_rates_and_durations_over_the_window(self):
        runs = [
            _run("not_ready", (2026, 3, 6, 7, 0), seconds=1.0, why="its source isn't in yet", id="a"),
            _run("failed", (2026, 3, 5, 7, 0), seconds=400.0, why="ReadTimeout", id="b"),
            _run("success", (2026, 3, 4, 7, 0), seconds=20.0, id="c"),
            _run("success", (2026, 3, 3, 7, 0), seconds=10.0, id="d"),
        ]
        s = dashboard.summarize_runs(runs)
        assert (s.total, s.succeeded, s.failed, s.not_ready) == (4, 2, 1, 1)
        assert s.success_rate == pytest.approx(2 / 3)     # a source that isn't out yet is nobody's failure
        assert s.median_duration_seconds == 15.0            # of 10 and 20: the runs that worked
        assert s.max_duration_seconds == 20.0
        assert s.oldest_started_at == datetime(2026, 3, 3, 7, 0)

    def test_last_success_is_the_callers_not_the_windows(self):
        runs = [_run("failed", seconds=4.0, why="KeyError", id="b"), _run("success", (2026, 3, 4, 7, 0), id="c")]
        assert dashboard.summarize_runs(runs).last_success_at is None
        earlier = datetime(2026, 2, 1, 7, 0, 12)
        assert dashboard.summarize_runs(runs, last_success_at=earlier).last_success_at == earlier

    def test_a_window_of_waiting_has_no_rate_and_no_durations(self):
        s = dashboard.summarize_runs([_run("not_ready")])
        assert (s.total, s.not_ready, s.success_rate, s.median_duration_seconds) == (1, 1, None, None)

    def test_an_empty_window(self):
        s = dashboard.summarize_runs([])
        assert s.total == 0 and s.oldest_started_at is None and s.last_success_at is None


@pytest.mark.api
class TestPipelineInfo:
    @pytest.mark.parametrize("name", sorted(PIPELINE_REGISTRY))
    def test_every_registry_entry_describes_itself(self, name):
        info = dashboard.pipeline_info(name)
        assert info.name == name and info.display_name and info.target_table
        assert info.trigger_endpoint.startswith("/v1/internal/pipelines/")

    def test_gates_come_through_as_the_page_shows_them(self):
        ownership = dashboard.pipeline_info("player_ownership")
        assert ownership.category == "post_game"
        # The wall-clock gate is a string the page can print, not a time object.
        assert ownership.earliest_run_time_cst is None or len(ownership.earliest_run_time_cst) == 5
        alerts = dashboard.pipeline_info("lineup_alerts")
        assert alerts.accepts_date is False and alerts.cron_job == "pre-game"

    def test_the_run_button_forces_the_availability_tick(self):
        # Its route skips when no source is due; the page's Run must still run.
        assert dashboard.pipeline_info("availability").force_on_run is True
        assert dashboard.pipeline_info("lineup_alerts").force_on_run is False

    def test_the_pre_game_window_is_the_one_the_gate_uses(self, monkeypatch):
        # trigger_pre_game falls back to the setting, which the environment
        # can change; the page used to print a literal 150 for it.
        monkeypatch.setattr(settings, "pre_game_window_minutes", 90)
        for name, cls in PIPELINE_REGISTRY.items():
            window = dashboard.pipeline_info(name).pre_game_window_minutes
            if cls.config.category == PipelineCategory.PRE_GAME:
                assert window == (cls.config.pre_game_window_minutes or 90), name
            else:
                assert window is None, name
        assert dashboard.pipeline_info("lineup_alerts").pre_game_window_minutes == 90
        # A pipeline's own window wins over the setting. None declares one since
        # espn_injury_status (120 minutes) was retired, so one is given here.
        alerts = PIPELINE_REGISTRY["lineup_alerts"]
        monkeypatch.setattr(alerts, "config", replace(alerts.config, pre_game_window_minutes=120))
        assert dashboard.pipeline_info("lineup_alerts").pre_game_window_minutes == 120

    def test_the_timeout_nothing_enforces_is_not_presented_as_a_fact(self):
        # PipelineConfig.timeout_seconds is declared and never read: no code
        # stops a run at it. Put it back here when something does.
        assert "timeout_seconds" not in PipelineInfo.model_fields


@pytest.mark.api
def test_runs_requires_bearer_token() -> None:
    assert TestClient(_make_app()).get("/v1/dashboard/pipelines/player_game_stats/runs").status_code in (401, 403)


@pytest.mark.api
def test_an_unknown_pipeline_is_a_json_404() -> None:
    res = TestClient(_make_app()).get("/v1/dashboard/pipelines/nope/runs", headers=_AUTH)
    assert res.status_code == 404
    assert res.headers["content-type"].startswith("application/json")
    assert "nope" in res.json()["message"]


@pytest.mark.api
def test_limit_is_bounded() -> None:
    client = TestClient(_make_app())
    assert client.get("/v1/dashboard/pipelines/player_game_stats/runs?limit=0", headers=_AUTH).status_code == 422
    assert client.get("/v1/dashboard/pipelines/player_game_stats/runs?limit=201", headers=_AUTH).status_code == 422


@pytest.mark.api
def test_runs_payload(monkeypatch) -> None:
    seen = {}

    def fake_build(name, limit):
        seen["args"] = (name, limit)
        runs = [_run("failed", seconds=4.0, why="HTTPError", id="b"), _run("success", (2026, 3, 4, 7, 0), id="c")]
        return PipelineRunsData(
            pipeline=dashboard.pipeline_info(name, is_running=False),
            runs=runs, summary=dashboard.summarize_runs(runs), limit=limit,
            fetched_at=datetime(2026, 3, 5, 13, 0, tzinfo=timezone.utc),
        )

    monkeypatch.setattr(dashboard, "_build_runs", fake_build)
    res = TestClient(_make_app()).get("/v1/dashboard/pipelines/player_game_stats/runs?limit=25", headers=_AUTH)

    assert res.status_code == 200
    assert seen["args"] == ("player_game_stats", 25)
    body = res.json()
    assert body["message"] == "2 runs of player_game_stats"
    data = body["data"]
    assert data["pipeline"]["name"] == "player_game_stats" and data["pipeline"]["accepts_date"] is True
    assert [r["status"] for r in data["runs"]] == ["failed", "success"]
    assert data["runs"][0]["why"] == "HTTPError"
    assert data["summary"]["success_rate"] == 0.5 and data["limit"] == 25
