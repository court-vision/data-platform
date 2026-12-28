"""
`GET /health` on both processes: the private server reports its database and
calendar; the public server additionally probes the private server, so a
dead pipeline process degrades the only port Railway / the watcher ask.
"""

import asyncio

import httpx
import pytest
from fastapi.testclient import TestClient
from freezegun import freeze_time

import main
import main_public
from core import health as health_module
from core.settings import settings
from services import ops_checks

DB_OK = {"ok": True, "latency_ms": 1.0}
DB_DOWN = {"ok": False, "error": "OperationalError"}


def _fake_database_check(result):
    async def check(timeout=2.0):
        return result
    return check


def _fake_private_check(result):
    async def check():
        return result
    return check


@pytest.fixture
def db_ok(monkeypatch):
    monkeypatch.setattr(health_module, "database_check", _fake_database_check(DB_OK))


@pytest.fixture
def db_down(monkeypatch):
    monkeypatch.setattr(health_module, "database_check", _fake_database_check(DB_DOWN))
    monkeypatch.setattr(health_module, "_last_degraded_log_at", 0.0)


@pytest.mark.api
def test_private_health_ok_shape(db_ok):
    res = TestClient(main.app, raise_server_exceptions=False).get("/health", headers={"X-Correlation-ID": "t-h"})

    assert res.status_code == 200
    body = res.json()
    assert body["status"] == "ok"
    assert body["service"] == "court-vision-data-platform"
    assert body["version"]
    assert body["environment"] == "development"
    assert isinstance(body["uptime_s"], int)
    assert body["checks"]["database"] == DB_OK
    assert body["checks"]["calendar"]["season"] == "2025-26"
    assert "private_server" not in body["checks"]
    assert res.headers["X-Correlation-ID"] == "t-h"
    assert res.headers["Cache-Control"] == "no-store"


@pytest.mark.api
def test_private_health_degraded_when_database_down(db_down):
    res = TestClient(main.app, raise_server_exceptions=False).get("/health")
    assert res.status_code == 503
    body = res.json()
    assert body["status"] == "degraded"
    assert body["checks"]["database"] == DB_DOWN


@pytest.mark.api
@pytest.mark.parametrize("found, looks", [(DB_OK, 1), (DB_DOWN, 0)])
def test_health_looks_at_the_databases_container_once_it_has_answered(monkeypatch, found, looks):
    looked = []
    monkeypatch.setattr(health_module, "database_check", _fake_database_check(found))
    monkeypatch.setattr(health_module.database_hardware, "look", lambda: looked.append(1))
    TestClient(main.app, raise_server_exceptions=False).get("/health")
    assert len(looked) == looks


@pytest.mark.api
def test_public_health_includes_the_private_server(db_ok, monkeypatch):
    monkeypatch.setattr(main_public, "private_server_check",
                        _fake_private_check({"ok": True, "latency_ms": 3.0, "status_code": 200}))

    res = TestClient(main_public.app, raise_server_exceptions=False).get("/health")

    assert res.status_code == 200
    body = res.json()
    assert body["status"] == "ok"
    assert body["checks"]["database"] == DB_OK
    assert body["checks"]["private_server"]["ok"] is True
    assert body["checks"]["private_server"]["status_code"] == 200


@pytest.mark.api
def test_public_health_degrades_when_the_private_server_is_down(db_ok, monkeypatch):
    monkeypatch.setattr(health_module, "_last_degraded_log_at", 0.0)
    monkeypatch.setattr(main_public, "private_server_check",
                        _fake_private_check({"ok": False, "error": "ConnectError"}))

    res = TestClient(main_public.app, raise_server_exceptions=False).get("/health")

    assert res.status_code == 503
    body = res.json()
    assert body["status"] == "degraded"
    assert body["checks"]["database"]["ok"] is True
    assert body["checks"]["private_server"] == {"ok": False, "error": "ConnectError"}


@pytest.mark.api
def test_private_server_check_reports_unreachable(monkeypatch):
    # TCP port 9 (discard) refuses connections on a dev box; nothing listens there
    monkeypatch.setattr(settings, "private_health_url", "http://127.0.0.1:9/health")
    result = asyncio.run(main_public.private_server_check())
    assert result["ok"] is False
    assert result["error"]


@pytest.mark.api
def test_private_health_url_targets_the_ipv6_loopback():
    """uvicorn binds `::` IPv6-only, so 127.0.0.1 would never reach the private process."""
    assert settings.private_health_url == "http://[::1]:8001/health"


@pytest.mark.api
def test_the_private_ping_stays_static():
    res = TestClient(main.app).get("/ping")
    assert res.status_code == 200
    assert res.json() == {"message": "Pong!"}


@pytest.mark.api
@pytest.mark.parametrize("private, answers", [
    (200, 200),
    (500, 503),
    (httpx.ConnectError("refused"), 503),       # not started yet, or gone
    (httpx.ReadTimeout("no answer"), 200),      # up, and held by a database that hangs
])
def test_the_public_ping_answers_for_both_processes_and_not_for_the_database(monkeypatch, private, answers):
    """Railway's health check: one that failed with the database would have Railway restart us for an outage."""
    asked = []

    def get(url, timeout):
        asked.append(str(url))
        if isinstance(private, Exception):
            raise private
        return httpx.Response(private)

    def no_database():
        raise AssertionError("the health check asked the database")

    monkeypatch.setattr(main_public.httpx, "get", get)
    monkeypatch.setattr(health_module, "_probe_database", no_database)
    assert TestClient(main_public.app).get("/ping").status_code == answers
    assert asked == ["http://[::1]:8001/ping"]


# ---- the metric `health` ------------------------------------------------------


@pytest.fixture
def nothing_told_yet(monkeypatch):
    monkeypatch.setattr(ops_checks, "_told", {})


@pytest.mark.api
def test_what_it_needs_is_measured_when_it_changes_and_once_a_minute(db_down, nothing_told_yet, measured, monkeypatch):
    client = TestClient(main.app, raise_server_exceptions=False)
    with freeze_time("2026-12-27T12:00:00Z") as clock:
        for _ in range(3):      # whoever asks, however often
            assert client.get("/health").status_code == 503
        clock.tick(61)
        assert client.get("/health").status_code == 503
        monkeypatch.setattr(health_module, "database_check", _fake_database_check(DB_OK))
        for _ in range(3):
            assert client.get("/health").status_code == 200

    points = [(point["subject"], point["outcome"], point.get("why")) for point in measured("health")]
    # Two in a row are the alert, and the first that is well closes it
    assert points == [("database", "failed", "OperationalError")] * 2 + [("database", "ok", None)]


@pytest.mark.api
def test_the_public_app_measures_the_private_one_too(db_ok, nothing_told_yet, measured, monkeypatch):
    monkeypatch.setattr(main_public, "private_server_check", _fake_private_check({"ok": False, "error": "ConnectError"}))
    assert TestClient(main_public.app, raise_server_exceptions=False).get("/health").status_code == 503
    assert {(point["subject"], point["outcome"]) for point in measured("health")} == {("database", "ok"), ("private_server", "failed")}
