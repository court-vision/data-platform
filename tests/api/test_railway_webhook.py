"""
POST /v1/webhooks/railway: a deploy that failed, crashed or ran out of memory is one push to the
owners, under one key per service, kind and half hour; anything else Railway sends, and a PR's
preview environment, is answered 200 and dropped; the webhook's own token is required, and the
pipeline token is not it.
"""

import os

import pytest
from pydantic import SecretStr
from fastapi import FastAPI
from fastapi.testclient import TestClient
from freezegun import freeze_time

from api.v1 import webhooks as webhooks_api
from api.v1.webhooks import railway_broke
from core.settings import settings
from services.clients import owners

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
def test_what_broke_and_what_to_do(kind, title):
    broke = railway_broke(_payload(kind))

    assert (broke.title, broke.what) == (title, f"railway/{kind}/production/api")
    assert "Merge pull request #1" in broke.body and "more lines" not in broke.body
    assert "It is commit abcdef1 on main." in broke.body and "What to do: open the service on Railway" in broke.body


@pytest.mark.unit
def test_other_environments_say_so_and_previews_are_dropped():
    assert railway_broke(_payload(environment="staging")).title == "Service crashed: api (staging)"
    assert railway_broke(_payload(ephemeral=True)) is None


@pytest.mark.unit
@pytest.mark.parametrize("payload", [
    _payload("Deployment.deployed"),
    _payload("Deployment.building"),
    {"type": None},
    {},
    {"type": "Deployment.crashed", "resource": "not an object", "details": None},
    {"type": "Deployment.crashed", "details": {"commitMessage": 1, "commitHash": 7}},
])
def test_nothing_broken_is_nothing_to_tell_and_odd_payloads_never_raise(payload):
    broke = railway_broke(payload)
    if payload.get("type") == "Deployment.crashed":
        assert broke is not None and broke.title == "Service crashed: a service"
    else:
        assert broke is None


@pytest.mark.api
def test_a_crash_loop_is_one_push_each_half_hour(client, told):
    """The key is what the notification service goes by: asked twice under one, it sends once."""
    for minute in (1, 9, 28, 31):
        with freeze_time(f"2026-12-20T05:{minute:02}:00Z"):
            res = client.post(PATH, json=_payload(), headers=_headers())
            assert (res.status_code, res.json()["data"]) == (200, {"told": True})
    with freeze_time("2026-12-20T05:31:00Z"):
        client.post(PATH, json=_payload(service="data-platform"), headers=_headers())

    keys = [message["key"] for message in told]
    assert keys[0] == keys[1] == keys[2] != keys[3] and len(set(keys)) == 3
    assert {message["by"] for message in told} == {"push"}
    # On the phone each takes the place of the one before, for its service
    assert [message["tag"] for message in told] == ["railway/Deployment.crashed/production/api"] * 4 + [
        "railway/Deployment.crashed/production/data-platform"]


@pytest.mark.api
def test_railway_is_asked_to_try_again_when_nobody_could_be_told(client, monkeypatch):
    monkeypatch.setattr(owners, "tell", lambda *_, **__: False)
    assert client.post(PATH, json=_payload(), headers=_headers()).status_code == 503


@pytest.mark.api
def test_route_ignores_what_is_not_broken(client, told):
    res = client.post(PATH, json=_payload("Deployment.deployed"), headers=_headers())

    assert (res.status_code, res.json()["data"]) == (200, {"told": False})
    assert told == []


@pytest.mark.api
def test_route_needs_its_own_token(client, told):
    pipeline_token = os.environ.get("PIPELINE_API_TOKEN", "test-token")

    assert client.post(PATH, json=_payload()).status_code == 401
    assert client.post(PATH, json=_payload(), headers=_headers("wrong")).status_code == 401
    assert client.post(PATH, json=_payload(), headers=_headers(pipeline_token)).status_code == 401
    assert told == []


@pytest.mark.api
def test_route_is_closed_until_its_token_is_set(client, told, monkeypatch):
    monkeypatch.setattr(settings, "railway_webhook_token", None)

    assert client.post(PATH, json=_payload(), headers=_headers()).status_code == 503
    assert told == []
