from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import dashboard
from pipelines import PIPELINE_REGISTRY
from tests.dashboard_sign_in import signed_in


class _FakeJobManager:
    async def list_jobs(self, limit: int = 10):
        return [
            SimpleNamespace(
                job_id="job-1",
                status="completed",
                created_at="2026-03-04T10:00:00Z",
                started_at="2026-03-04T10:00:01Z",
                completed_at="2026-03-04T10:00:03Z",
                duration_seconds=2.0,
                pipelines_total=3,
                pipelines_completed=3,
                pipelines_failed=0,
                current_pipeline=None,
            )
        ]


def _make_app() -> FastAPI:
    app = FastAPI()
    app.include_router(dashboard.router, prefix="/v1")
    return app


@pytest.mark.api
def test_dashboard_root_redirects_to_the_app() -> None:
    res = TestClient(_make_app()).get("/v1/dashboard", follow_redirects=False)
    assert res.status_code == 307
    assert res.headers["location"] == "/"


@pytest.mark.api
def test_dashboard_status_asks_for_the_sign_in() -> None:
    client = TestClient(_make_app())
    res = client.get("/v1/dashboard/status")
    assert res.status_code in (401, 403)


@pytest.mark.api
def test_every_pipeline_as_registered_and_which_are_running(monkeypatch) -> None:
    monkeypatch.setattr(dashboard, "held", lambda names: {"player_game_stats"} & set(names))
    monkeypatch.setattr(dashboard, "get_job_manager", lambda: _FakeJobManager())

    res = TestClient(_make_app()).get("/v1/dashboard/status", headers=signed_in())

    assert res.status_code == 200
    data = res.json()["data"]
    # How they went is moxie's to say, and the page asks it
    assert set(data) == {"pipelines", "recent_jobs"} and data["recent_jobs"][0]["job_id"] == "job-1"
    rows = {row["name"]: row for row in data["pipelines"]}
    assert list(rows) == list(PIPELINE_REGISTRY)
    assert [name for name, row in rows.items() if row["is_running"]] == ["player_game_stats"]
    assert (rows["player_game_stats"]["category"], rows["player_game_stats"]["target_table"]) == ("post_game", "nba.player_game_stats")


@pytest.mark.api
def test_a_pipeline_goes_by_one_name() -> None:
    # Its lock and its points go by its config's name, and the page finds them by the registry's
    assert {name: cls.config.name for name, cls in PIPELINE_REGISTRY.items()} == {name: name for name in PIPELINE_REGISTRY}


@pytest.mark.api
def test_the_run_button_is_told_to_force_only_the_gated_ticks(monkeypatch) -> None:
    # The Data page's Run button posts what its row says. The availability route
    # skips a call with no source due, the news-claims route one with no item
    # unread, and the daily-rankings route one whose day is stored, so without
    # ?force=true Run did nothing.
    monkeypatch.setattr(dashboard, "held", lambda names: set())
    assert [row.name for row in dashboard._pipelines() if row.force_on_run] == [
        "availability", "news_claims", "live_projection", "daily_rankings",
    ]


# --- GET /v1/dashboard/services -------------------------------------------

_AUTH = signed_in()


@pytest.mark.api
def test_services_requires_bearer_token() -> None:
    assert TestClient(_make_app()).get("/v1/dashboard/services").status_code in (401, 403)


@pytest.mark.api
def test_services_reports_this_process_and_the_backend(monkeypatch) -> None:
    from schemas.dashboard import ServiceInfo

    monkeypatch.setattr(
        dashboard, "_probe_backend",
        lambda: ServiceInfo(key="backend", name="Backend", ok=True, version="abc1234",
                            environment="production", uptime_s=120),
    )
    res = TestClient(_make_app()).get("/v1/dashboard/services", headers=_AUTH)

    assert res.status_code == 200
    services = {s["key"]: s for s in res.json()["data"]["services"]}
    assert list(services) == ["data_platform", "backend"]
    own = services["data_platform"]
    assert own["ok"] is True and own["configured"] is True
    assert own["version"] and own["environment"] == "development"
    assert isinstance(own["uptime_s"], int)
    assert services["backend"]["version"] == "abc1234"


class _Response:
    def __init__(self, status_code: int, body: dict):
        self.status_code = status_code
        self._body = body

    def json(self) -> dict:
        return self._body


@pytest.mark.api
def test_probe_backend_without_a_url_is_not_configured(monkeypatch) -> None:
    monkeypatch.setattr(dashboard.settings, "backend_internal_url", None)
    info = dashboard._probe_backend()
    assert info.configured is False and info.ok is False
    assert "BACKEND_INTERNAL_URL" in (info.error or "")


@pytest.mark.api
def test_probe_backend_reads_health_and_strips_a_trailing_slash(monkeypatch) -> None:
    seen = {}

    def fake_get(url, timeout):
        seen["url"] = url
        return _Response(200, {"status": "ok", "version": "9f8e7d6", "environment": "production",
                               "uptime_s": 4242, "checks": {"database": {"ok": True}}})

    monkeypatch.setattr(dashboard.settings, "backend_internal_url", "http://backend.railway.internal:8000/")
    monkeypatch.setattr(dashboard.httpx, "get", fake_get)

    info = dashboard._probe_backend()
    assert seen["url"] == "http://backend.railway.internal:8000/health"
    assert (info.ok, info.version, info.environment, info.uptime_s, info.error) == (
        True, "9f8e7d6", "production", 4242, None)


@pytest.mark.api
def test_probe_backend_degraded_names_the_failing_checks(monkeypatch) -> None:
    monkeypatch.setattr(dashboard.settings, "backend_internal_url", "http://backend")
    monkeypatch.setattr(dashboard.httpx, "get", lambda url, timeout: _Response(503, {
        "status": "degraded", "version": "9f8e7d6", "environment": "production", "uptime_s": 7,
        "checks": {"database": {"ok": False, "error": "OperationalError"}, "calendar": {"ok": True}},
    }))
    info = dashboard._probe_backend()
    assert info.ok is False and info.version == "9f8e7d6"
    assert info.error == "degraded: database"


@pytest.mark.api
def test_probe_backend_unreachable_is_an_error_not_a_500(monkeypatch) -> None:
    import httpx

    def boom(url, timeout):
        raise httpx.ConnectError("refused")

    monkeypatch.setattr(dashboard.settings, "backend_internal_url", "http://backend")
    monkeypatch.setattr(dashboard.httpx, "get", boom)
    info = dashboard._probe_backend()
    assert info.configured is True and info.ok is False
    assert info.error == "ConnectError" and info.version is None


# Valid JSON that is not the backend's /health: whatever BACKEND_INTERNAL_URL
# points at answered, or the contract moved.
_NOT_A_HEALTH_BODY = [
    pytest.param([1, 2, 3], id="a list"),
    pytest.param("ok", id="a string"),
    pytest.param({"status": "ok", "uptime_s": 12.5}, id="fractional uptime"),
    pytest.param({"status": "ok", "version": 1234567}, id="numeric version"),
    pytest.param({"status": "degraded", "checks": ["database"]}, id="checks as a list"),
]


@pytest.mark.api
@pytest.mark.parametrize("body", _NOT_A_HEALTH_BODY)
def test_probe_backend_unreadable_body_is_an_error_not_a_500(monkeypatch, body) -> None:
    monkeypatch.setattr(dashboard.settings, "backend_internal_url", "http://backend")
    monkeypatch.setattr(dashboard.httpx, "get", lambda url, timeout: _Response(200, body))
    info = dashboard._probe_backend()
    assert info.configured is True and info.ok is False
    assert info.error and info.version is None


@pytest.mark.api
def test_probe_backend_body_that_is_not_an_object_says_so(monkeypatch) -> None:
    monkeypatch.setattr(dashboard.settings, "backend_internal_url", "http://backend")
    monkeypatch.setattr(dashboard.httpx, "get", lambda url, timeout: _Response(200, [1, 2, 3]))
    assert dashboard._probe_backend().error == "HTTP 200: not a /health body"


@pytest.mark.api
@pytest.mark.parametrize("body", _NOT_A_HEALTH_BODY)
def test_services_keeps_this_process_when_the_backend_body_is_unreadable(monkeypatch, body) -> None:
    monkeypatch.setattr(dashboard.settings, "backend_internal_url", "http://backend")
    monkeypatch.setattr(dashboard.httpx, "get", lambda url, timeout: _Response(200, body))
    res = TestClient(_make_app(), raise_server_exceptions=False).get("/v1/dashboard/services", headers=_AUTH)

    assert res.status_code == 200
    services = {s["key"]: s for s in res.json()["data"]["services"]}
    assert services["data_platform"]["ok"] is True and services["data_platform"]["version"]
    assert services["backend"]["ok"] is False and services["backend"]["error"]
