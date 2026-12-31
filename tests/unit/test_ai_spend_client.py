"""
The AI spend page's backend client: the report and a cap change go out with the
pipeline token, the backend's refusals come back with its status and words, and
anything else is unavailable with a reason. The page's own answers are read here
too, by the backend's contract (tests/ai_spend_answers.py).
"""

import json

import pytest
import requests
import responses

from services.clients.ai_spend_client import AiSpendClient, BackendRefused, BackendUnavailable
from tests.ai_spend_answers import BILL, CAP, REPORT
from tests.backend_fakes import envelope

pytestmark = pytest.mark.unit

BASE = "http://backend.internal:8000"
SPEND_PATH = "/v1/internal/jobs/ai/spend"
CAPS_PATH = "/v1/internal/jobs/ai/caps"
BILL_PATH = "/v1/internal/jobs/ai/bill"
TOKEN = "pipe-token"
CHANGE = {"line": "desk", "user_id": 3, "monthly_usd": "25.00", "author": "James"}


@responses.activate
def test_the_report_is_asked_for_over_its_window_with_the_token():
    responses.add(responses.GET, BASE + SPEND_PATH, json=envelope(REPORT), status=200)

    assert AiSpendClient(BASE + "/", TOKEN).report(7, correlation_id="corr-1") == REPORT
    (call,) = responses.calls
    assert call.request.url == f"{BASE}{SPEND_PATH}?days=7"
    assert call.request.headers["Authorization"] == f"Bearer {TOKEN}"
    assert call.request.headers["X-Correlation-ID"] == "corr-1"


@responses.activate
def test_the_bill_check_is_asked_for_with_the_token():
    responses.add(responses.GET, BASE + BILL_PATH, json=envelope(BILL), status=200)

    assert AiSpendClient(BASE, TOKEN).bill() == BILL
    assert responses.calls[0].request.headers["Authorization"] == f"Bearer {TOKEN}"


@responses.activate
def test_a_cap_change_is_sent_as_given():
    cap = {**CAP, "line": "desk", "user_id": 3, "cap_micros": 25_000_000}
    responses.add(responses.PUT, BASE + CAPS_PATH, json=envelope(cap))

    assert AiSpendClient(BASE, TOKEN).set_cap(CHANGE) == cap
    assert json.loads(responses.calls[0].request.body) == CHANGE


@responses.activate
@pytest.mark.parametrize("status, payload, message, code", [
    (404, {"status": "error", "message": "No user 999", "error_code": "AI_CAP_USER_NOT_FOUND"},
     "No user 999", "AI_CAP_USER_NOT_FOUND"),
    (400, {"detail": "The analyst's reads belong to no user"}, "The analyst's reads belong to no user", None),
    (422, {"detail": [{"msg": "Input should be less than or equal to 1000"}]},
     "Input should be less than or equal to 1000", None),
])
def test_a_refusal_comes_back_in_the_backend_s_words(status, payload, message, code):
    responses.add(responses.PUT, BASE + CAPS_PATH, json=payload, status=status)

    with pytest.raises(BackendRefused) as refused:
        AiSpendClient(BASE, TOKEN).set_cap(CHANGE)
    assert (refused.value.status_code, refused.value.message, refused.value.error_code) == (status, message, code)


@responses.activate
@pytest.mark.parametrize("kwargs, reason", [
    ({"status": 500, "body": "boom"}, "http_500"),
    ({"status": 401, "json": {"detail": "bad token"}}, "unauthorized"),
    ({"status": 200, "body": "not json"}, "malformed_response"),
    ({"status": 200, "json": envelope(None)}, "malformed_response"),
    ({"status": 200, "json": envelope({"days": 30})}, "malformed_response"),
    ({"body": requests.Timeout("slow")}, "timeout"),
    ({"body": requests.ConnectionError("refused")}, "ConnectionError"),
])
def test_anything_else_is_unavailable_with_a_reason(kwargs, reason):
    responses.add(responses.GET, BASE + SPEND_PATH, **kwargs)

    with pytest.raises(BackendUnavailable) as unavailable:
        AiSpendClient(BASE, TOKEN).report(30)
    assert unavailable.value.reason == reason


def test_no_base_url_is_unavailable_without_a_request():
    with pytest.raises(BackendUnavailable) as unavailable:
        AiSpendClient(None, TOKEN).report(30)
    assert unavailable.value.reason == "backend_not_configured"
