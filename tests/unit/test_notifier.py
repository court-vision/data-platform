"""services.clients.notifier: a user's alert goes out by their own pick under our own name for it, and what goes wrong is said and never
raised."""

import json

import pytest
import requests
import responses
from structlog.testing import capture_logs

from cv_core.notifications import Alert, NotificationResult
from services.clients import notifier as module
from services.clients.notifier import Notifier

pytestmark = pytest.mark.unit

SEND = "http://notifier.railway.internal:8084/v1/send"
SENT = {"devices": 2, "email": False, "off": False}
ALERT: Alert = {"kind": "daily_actions", "team_id": 22, "title": "Court Vision picked up Free Agent for Test Team",
                "line": "Test Team: +Free Agent", "body": "Team: Test Team", "url": "/home", "tag": "daily-actions-22"}


@pytest.fixture(autouse=True)
def pauses(monkeypatch):
    """How long it waited before each further try."""
    waited: list[float] = []
    monkeypatch.setattr(module.time, "sleep", waited.append)
    return waited


def send() -> NotificationResult:
    return Notifier("http://notifier.railway.internal:8084/", "notifier-secret").alert(7, "daily-actions/22/2026-11-24", ALERT)


@responses.activate
def test_an_alert_goes_the_way_its_user_picked():
    responses.post(SEND, json=SENT)
    assert send() == NotificationResult(True)
    (call,) = responses.calls
    assert json.loads(call.request.body) == {**ALERT, "user_id": 7, "key": "data-platform/daily-actions/22/2026-11-24", "by": "pick"}
    assert call.request.headers["Authorization"] == "Bearer notifier-secret"


@responses.activate
def test_one_that_was_picked_off_is_muted():
    responses.post(SEND, json={"devices": 0, "email": False, "off": True})
    assert send() == NotificationResult(True, muted=True)


@responses.activate
@pytest.mark.parametrize("failure", [
    {"status": 502, "json": {"status": 502, "title": "Bad Gateway"}},
    {"status": 503, "json": {"status": 503, "title": "Service Unavailable"}},
    {"body": requests.ConnectionError("refused")},
    {"body": requests.ConnectTimeout("no answer to the call")},
])
def test_one_that_could_not_go_out_is_asked_for_again_by_the_same_name(pauses, failure):
    responses.post(SEND, **failure)
    responses.post(SEND, **failure)
    responses.post(SEND, json=SENT)
    assert send() == NotificationResult(True)
    assert len({json.loads(call.request.body)["key"] for call in responses.calls}) == 1
    assert pauses == [1.0, 3.0]


@responses.activate
def test_after_three_tries_it_says_what_went_wrong():
    responses.post(SEND, status=502, json={"status": 502, "title": "Bad Gateway"})
    with capture_logs() as logs:
        result = send()
    assert len(responses.calls) == 3
    assert not result.success and result.error is not None and result.error.startswith("http_502: ")
    assert [(entry["event"], entry["log_level"]) for entry in logs] == [("notifier_asked_again", "info")] * 2 + [("alert_not_sent", "error")]
    assert "notifier-secret" not in str(logs)


@responses.activate
@pytest.mark.parametrize("answer, error", [
    ({"status": 422, "json": {"status": 422}}, "http_422"),             # a message it doesn't take: a bug here
    ({"body": requests.ReadTimeout("read timed out")}, "timeout"),      # it may still be sending
    ({"json": {"devices": "two"}}, "malformed_response"),
])
def test_what_another_try_would_not_help_is_asked_once(answer, error):
    responses.post(SEND, **answer)
    result = send()
    assert len(responses.calls) == 1
    assert not result.success and result.error is not None and result.error.startswith(error)


def test_without_a_notification_service_it_says_that_nothing_went():
    with capture_logs() as logs:
        result = Notifier(None, None).alert(7, "daily-actions/22/2026-11-24", ALERT)
    assert not result.success and "NOTIFIER_URL" in str(result.error)
    assert [(entry["event"], entry["log_level"]) for entry in logs] == [("alert_not_sent", "warning")]
