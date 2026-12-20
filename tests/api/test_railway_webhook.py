"""
POST /v1/webhooks/railway: a deploy that failed, crashed or ran out of memory is one critical ops
alert, deduped per service and kind; anything else Railway sends, and a PR's preview environment,
is answered 200 and dropped; the webhook's own token is required, and the pipeline token is not it.
"""

import os

import pytest
from pydantic import SecretStr
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import webhooks as webhooks_api
from api.v1.webhooks import railway_alert
from core.settings import settings

PATH = "/v1/webhooks/railway"
TOKEN = "railway-webhook-secret"


def _payload(kind="Deployment.crashed", service="api", environment="production", ephemeral=False, **details):
    return {
        "type": kind,
        "details": {"id": "d-1", "source": "GitHub", "status": "CRASHED", "branch": "main",
                    "commitHash": "abcdef1234567", "commitAuthor": "someone",
                    "commitMessage": "Merge pull request #1\n\nmore lines", **details},
        "resource": {
            "workspace": {"id": "w", "name": "ws"},
            "project": {"id": "p", "name": "court-vision"},
            "environment": {"id": "e", "name": environment, "isEphemeral": ephemeral},
            "service": {"id": "s", "name": service},
            "deployment": {"id": "dep-1"},
        },
        "severity": "WARNING",
        "timestamp": "2026-12-20T05:00:00.000Z",
    }


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(settings, "railway_webhook_token", SecretStr(TOKEN))
    app = FastAPI()
    app.include_router(webhooks_api.router, prefix="/v1")
    return TestClient(app)


def _headers(token=TOKEN):
    return {"Authorization": f"Bearer {token}"}


@pytest.mark.unit
@pytest.mark.parametrize("kind, title", [
    ("Deployment.failed", "Deploy failed: api"),
    ("Deployment.crashed", "Service crashed: api"),
    ("Deployment.oom_killed", "Service ran out of memory: api"),
])
def test_breakages_become_critical_alerts(kind, title):
    event = railway_alert(_payload(kind))

    assert event.severity == "critical"
    assert event.title == title
    assert event.key == f"railway:{kind}:production:api"
    assert event.fields["commit"] == "abcdef1"
    assert event.fields["deployment"] == "dep-1"
    assert "Merge pull request #1" in event.body and "more lines" not in event.body


@pytest.mark.unit
def test_other_environments_say_so_and_previews_are_dropped():
    assert railway_alert(_payload(environment="staging")).title == "Service crashed: api (staging)"
    assert railway_alert(_payload(ephemeral=True)) is None


@pytest.mark.unit
@pytest.mark.parametrize("payload", [
    _payload("Deployment.deployed"),
    _payload("Deployment.building"),
    {"type": None},
    {},
    {"type": "Deployment.crashed", "resource": "not an object", "details": None},
    {"type": "Deployment.crashed", "details": {"commitMessage": 1, "commitHash": 7}},
])
def test_nothing_broken_is_no_alert_and_odd_payloads_never_raise(payload):
    event = railway_alert(payload)
    if payload.get("type") == "Deployment.crashed":
        assert event is not None and event.title == "Service crashed: a service"
    else:
        assert event is None


@pytest.mark.api
def test_route_alerts_once_per_service_and_kind(client, alerts):
    first = client.post(PATH, json=_payload(), headers=_headers())
    again = client.post(PATH, json=_payload(), headers=_headers())
    other = client.post(PATH, json=_payload(service="data-platform"), headers=_headers())

    assert first.status_code == again.status_code == other.status_code == 200
    assert first.json()["data"] == {"alerted": True}
    assert again.json()["data"] == {"alerted": False}  # a crash loop is one alert
    assert alerts.keys() == [
        "railway:Deployment.crashed:production:api",
        "railway:Deployment.crashed:production:data-platform",
    ]


@pytest.mark.api
def test_route_ignores_what_is_not_broken(client, alerts):
    res = client.post(PATH, json=_payload("Deployment.deployed"), headers=_headers())

    assert res.status_code == 200
    assert res.json()["data"] == {"alerted": False}
    assert alerts.events == []


@pytest.mark.api
def test_route_needs_its_own_token(client, alerts):
    pipeline_token = os.environ.get("PIPELINE_API_TOKEN", "test-token")

    assert client.post(PATH, json=_payload()).status_code == 401
    assert client.post(PATH, json=_payload(), headers=_headers("wrong")).status_code == 401
    assert client.post(PATH, json=_payload(), headers=_headers(pipeline_token)).status_code == 401
    assert alerts.events == []


@pytest.mark.api
def test_route_is_closed_until_its_token_is_set(client, alerts, monkeypatch):
    monkeypatch.setattr(settings, "railway_webhook_token", None)

    assert client.post(PATH, json=_payload(), headers=_headers()).status_code == 503
    assert alerts.events == []
