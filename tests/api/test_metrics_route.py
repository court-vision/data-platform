"""
/v1/dashboard/metrics: token-gated, the window and the filters passed through, and an honest message while the backend
has not made the tables. The service is stubbed; its SQL runs in tests/integration.
"""

import os
from datetime import date, datetime, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import metrics
from schemas.metrics import Hardware, HardwareSlice, MetricAlert, MetricDetail, MetricsNow, MetricsOverview, MetricSummary, ServiceUp

pytestmark = pytest.mark.api

_AUTH = {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}
AT = datetime(2026, 12, 25, 18, 0, tzinfo=timezone.utc)
WINDOW = {"since": date(2026, 11, 26), "until": date(2026, 12, 25)}
MOVES = MetricSummary(service="backend", name="espn.move", about="A move we sent to ESPN", ok=40, refused=2, failed=1)


def alert(id_, closed_at=None):
    return MetricAlert(id=id_, service="backend", metric="espn.move", level="critical", title="ESPN isn't taking our moves",
                       what_to_do="Check one by hand.", opened_at=AT, last_at=AT, failures=3, closed_at=closed_at)


@pytest.fixture
def client(monkeypatch):
    calls = []

    async def direct(fn, *args):
        return fn(*args)

    def overview(window):
        calls.append(("overview", window))
        return MetricsOverview(window=window, available=client.available, alerts=[alert(2), alert(1, AT)], metrics=[MOVES], **WINDOW)

    def one(service, name, window, outcome):
        calls.append((service, name, window, outcome))
        return MetricDetail(window=window, available=client.available, metric=MOVES if name == MOVES.name else None, **WINDOW)

    def now():
        return MetricsNow(since=AT, until=AT, available=client.available, alerts=[alert(2)],
                          up=[ServiceUp(service="clock", state="up", at=AT), ServiceUp(service="flows", state="down", at=AT)])

    def hardware(window):
        calls.append(("hardware", window))
        return Hardware(window=window, available=client.available, slice_seconds=900, slices=[HardwareSlice(at=AT, memory=1640, cpu=24.4, services=9)])

    monkeypatch.setattr(metrics, "run_in_db_thread", direct)
    monkeypatch.setattr(metrics, "build_hardware", hardware)
    monkeypatch.setattr(metrics, "build_now", now)
    monkeypatch.setattr(metrics, "build_overview", overview)
    monkeypatch.setattr(metrics, "build_metric", one)
    app = FastAPI()
    app.include_router(metrics.router, prefix="/v1")
    client = TestClient(app)
    client.calls, client.available = calls, True
    return client


@pytest.mark.parametrize("path", ["/v1/dashboard/metrics", "/v1/dashboard/metrics/now", "/v1/dashboard/metrics/hardware",
                                  "/v1/dashboard/metrics/one?service=backend&name=espn.move"])
def test_it_needs_the_token(client, path):
    assert client.get(path).status_code in (401, 403)
    assert client.calls == []


def test_every_metric_over_thirty_days_unless_asked(client):
    body = client.get("/v1/dashboard/metrics", headers=_AUTH).json()
    assert body["message"] == "1 metrics, 1 open alerts" and body["data"]["metrics"][0]["failed"] == 1
    client.get("/v1/dashboard/metrics?window=7d", headers=_AUTH)
    assert client.calls == [("overview", "30d"), ("overview", "7d")]
    assert client.get("/v1/dashboard/metrics?window=1h", headers=_AUTH).status_code == 422


def test_the_last_24_hours(client):
    body = client.get("/v1/dashboard/metrics/now", headers=_AUTH).json()
    assert body["message"] == "1 of 2 services up, 1 open alerts"
    assert [up["state"] for up in body["data"]["up"]] == ["up", "down"]


def test_what_all_services_take_over_the_last_24_hours_unless_asked(client):
    body = client.get("/v1/dashboard/metrics/hardware", headers=_AUTH).json()
    assert body["message"] == "1 slices of 900 s" and body["data"]["slices"][0]["services"] == 9
    client.get("/v1/dashboard/metrics/hardware?window=90d", headers=_AUTH)
    assert client.calls == [("hardware", "24h"), ("hardware", "90d")]
    assert client.get("/v1/dashboard/metrics/hardware?window=1h", headers=_AUTH).status_code == 422


def test_one_metric_and_only_its_failures(client):
    url = "/v1/dashboard/metrics/one?service=backend&name=espn.move"
    assert client.get(url, headers=_AUTH).json()["message"] == "43 points in 30d"
    client.get(f"{url}&outcome=failed&window=90d", headers=_AUTH)
    assert client.calls == [("backend", "espn.move", "30d", None), ("backend", "espn.move", "90d", "failed")]
    assert client.get(f"{url}&outcome=late", headers=_AUTH).status_code == 422
    missing = client.get("/v1/dashboard/metrics/one?service=backend&name=nope", headers=_AUTH).json()
    assert missing["message"] == "backend has no metric nope" and missing["data"]["metric"] is None


def test_before_the_tables_are_there(client):
    client.available = False
    for path in ("", "/now", "/hardware", "/one?service=backend&name=espn.move"):
        assert "No metrics yet" in client.get(f"/v1/dashboard/metrics{path}", headers=_AUTH).json()["message"]
