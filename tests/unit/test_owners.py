"""services.clients.owners: each owner is sent a message once under our own name for it, and what goes wrong is said and never raised."""

import json

import pytest
import responses
from pydantic import SecretStr
from structlog.testing import capture_logs

from core.settings import settings
from services.clients import owners

pytestmark = pytest.mark.unit

BASE = "http://notifier.railway.internal:8084"
SENT = {"devices": 2, "email": False, "off": False}


@pytest.fixture(autouse=True)
def set_up(monkeypatch):
    monkeypatch.setattr(settings, "notifier_url", BASE + "/")
    monkeypatch.setattr(settings, "notifier_token", SecretStr("notifier-secret"))
    monkeypatch.setattr(settings, "ops_alert_user_ids", "11, 12")


def tell(**over):
    return owners.tell("railway/x/1", "Service crashed: api", "What to do: look.", **{
        "by": "push", "url": "https://data.courtvision.dev", "tag": "railway/x", **over})


@pytest.mark.parametrize("raw, ids", [("11, 12", [11, 12]), ("11;12,11,", [11, 12]), (11, [11]), ("", []), (None, []), ("me,-3,4.5", [])])
def test_owner_ids(raw, ids):
    assert owners.owner_ids(raw) == ids


@responses.activate
def test_every_owner_is_sent_it():
    responses.post(BASE + "/v1/send", json=SENT)
    assert tell()
    bodies = [json.loads(call.request.body) for call in responses.calls]
    assert bodies == [{"user_id": user, "key": "data-platform/railway/x/1", "tag": "data-platform/railway/x", "by": "push",
                       "title": "Service crashed: api", "body": "What to do: look.", "url": "https://data.courtvision.dev"}
                      for user in (11, 12)]
    assert responses.calls[0].request.headers["Authorization"] == "Bearer notifier-secret"


@responses.activate
def test_a_message_without_a_tag_is_its_own():
    responses.post(BASE + "/v1/send", json=SENT)
    assert tell(tag=None)
    assert json.loads(responses.calls[0].request.body)["tag"] == "data-platform/railway/x/1"


@responses.activate
def test_a_secret_in_an_address_does_not_go_along():
    responses.post(BASE + "/v1/send", json=SENT)
    assert owners.tell("railway/x/1", "Deploy failed: api", "Commit: try /look?api_key=sesame", by="push", url="https://data.courtvision.dev")
    assert "sesame" not in responses.calls[0].request.body.decode()


@responses.activate
def test_one_owner_missed_is_not_told_and_the_next_is_still_asked():
    responses.post(BASE + "/v1/send", json={"title": "Unprocessable Entity", "status": 422}, status=422)
    responses.post(BASE + "/v1/send", json=SENT)
    with capture_logs() as logs:
        assert not tell()
    assert len(responses.calls) == 2
    assert [(entry["event"], entry["user_id"]) for entry in logs] == [("owner_not_told", 11), ("owner_told", 12)]
    assert "notifier-secret" not in str(logs)


@pytest.mark.parametrize("off", ["notifier_url", "ops_alert_user_ids"])
def test_without_an_address_or_anybody_to_tell_nothing_is_sent(monkeypatch, off):
    monkeypatch.setattr(settings, off, "")
    assert not tell()
