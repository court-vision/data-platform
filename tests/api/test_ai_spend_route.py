"""
/v1/dashboard/ai-spend: token-gated, the window and cap changes passed to the
backend, the backend's own refusals passed back with its status and words, and
an unreachable backend a 502. The backend is stubbed behind its real client, whose HTTP
handling is in tests/unit/test_ai_spend_client.py.
"""

import os
from decimal import Decimal

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from typestry import backend_jobs

from api.v1 import ai_spend
from services.ai_spend_client import AiSpendClient
from services.service_client import NoAnswer
from tests.ai_spend_answers import BILL, CAP, REPORT
from tests.backend_fakes import StandIn

pytestmark = pytest.mark.api

_AUTH = {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}


class FakeClient(StandIn, AiSpendClient):
    """The real client, its backend scripted: `data` in place of what it answers."""

    data = None

    def answer(self, route, body):
        if self.data is not None:
            return self.data
        if route is backend_jobs.AI_CAP:
            return {**CAP, "line": body["line"], "user_id": body["user_id"], "cap_micros": 25_000_000,
                    "default_cap_micros": 50_000_000, "cap_set": True, "updated_at": "2026-11-20T12:00:00Z",
                    "updated_by": body["author"]}
        return REPORT if route is backend_jobs.AI_SPEND else BILL


@pytest.fixture
def client(monkeypatch):
    fake = FakeClient()
    monkeypatch.setattr(ai_spend, "_client", lambda: fake)
    app = FastAPI()
    app.include_router(ai_spend.router, prefix="/v1")
    test_client = TestClient(app)
    test_client.fake = fake
    return test_client


def test_needs_the_pipeline_token(client):
    assert client.get("/v1/dashboard/ai-spend").status_code in (401, 403)
    assert client.put("/v1/dashboard/ai-spend/caps", json={"line": "desk", "monthly_usd": 5}).status_code in (401, 403)
    assert client.fake.asked == []


def test_the_report_passes_through_over_thirty_days_by_default(client):
    response = client.get("/v1/dashboard/ai-spend", headers=_AUTH)

    assert response.status_code == 200
    data = response.json()["data"]
    assert data["lines"][0]["spent_micros"] == 12_340_000
    assert data["rows"][0]["detail"] == "morning"
    assert data["users"][0]["autopilot"]["cap_micros"] is None
    assert data["app"]["spent_micros"] == 12_410_000
    assert client.fake.asked == [("ai_spend", None, {"days": 30})]


@pytest.mark.parametrize("days", [0, 91])
def test_the_window_is_one_to_ninety_days(client, days):
    assert client.get("/v1/dashboard/ai-spend", params={"days": days}, headers=_AUTH).status_code == 422
    assert client.fake.asked == []


def test_an_unreachable_backend_is_a_502_that_says_why(client):
    client.fake.fail = NoAnswer("timeout")

    response = client.get("/v1/dashboard/ai-spend", headers=_AUTH)

    assert response.status_code == 502
    assert response.json()["detail"] == "The backend could not be asked (timeout)"


def test_a_cap_change_goes_to_the_backend_as_dollars_in_a_string(client):
    response = client.put("/v1/dashboard/ai-spend/caps", headers=_AUTH,
                          json={"line": "desk", "user_id": 1, "monthly_usd": 25, "author": "  James "})

    assert response.status_code == 200
    assert response.json()["message"] == "Set the desk cap for user 1 to $25"
    assert response.json()["data"]["updated_by"] == "James"
    assert client.fake.asked == [
        ("ai_cap", {"line": "desk", "user_id": 1, "monthly_usd": "25", "author": "James"}, None)]


def test_the_whole_app_s_cap_goes_to_the_backend_on_line_app(client):
    response = client.put("/v1/dashboard/ai-spend/caps", headers=_AUTH,
                          json={"line": "app", "monthly_usd": 100, "author": "James"})

    assert response.status_code == 200
    assert response.json()["message"] == "Set the whole app's cap to $100"
    assert client.fake.asked == [
        ("ai_cap", {"line": "app", "user_id": None, "monthly_usd": "100", "author": "James"}, None)]


def test_clearing_a_cap_sends_null(client):
    response = client.put("/v1/dashboard/ai-spend/caps", headers=_AUTH, json={"line": "analyst", "monthly_usd": None})

    assert response.status_code == 200 and response.json()["message"] == "Cleared the analyst cap"
    assert client.fake.asked[0][1]["monthly_usd"] is None


@pytest.mark.parametrize("body", [
    {"line": "everything", "monthly_usd": 1},
    {"line": "desk", "monthly_usd": -1},
    {"line": "desk", "monthly_usd": 1000.5},
    {"line": "desk", "monthly_usd": "1.234"},
])
def test_a_cap_out_of_bounds_never_reaches_the_backend(client, body):
    assert client.put("/v1/dashboard/ai-spend/caps", headers=_AUTH, json=body).status_code == 422
    assert client.fake.asked == []


def test_the_backend_s_refusal_comes_back_in_its_words(client):
    client.fake.fail = NoAnswer("http_404", 404, "No user 999", "AI_CAP_USER_NOT_FOUND")

    response = client.put("/v1/dashboard/ai-spend/caps", headers=_AUTH,
                          json={"line": "desk", "user_id": 999, "monthly_usd": str(Decimal("5.00"))})

    assert response.status_code == 404
    assert response.json()["detail"] == "No user 999"


def test_a_backend_answer_that_is_not_a_report_is_a_502(client):
    client.fake.data = {k: v for k, v in REPORT.items() if k != "app"}

    response = client.get("/v1/dashboard/ai-spend", headers=_AUTH)

    assert response.status_code == 502
    assert response.json()["detail"] == "The backend could not be asked (malformed_response)"


def test_a_backend_answer_that_is_not_a_cap_is_a_502_and_is_not_sent_again(client):
    client.fake.data = {**CAP, "line": "everything", "user_id": None}

    response = client.put("/v1/dashboard/ai-spend/caps", headers=_AUTH, json={"line": "desk", "monthly_usd": 5})

    assert response.status_code == 502
    assert response.json()["detail"] == "The backend could not be asked (malformed_response)"
    assert len(client.fake.asked) == 1


def test_the_bill_check_passes_through(client):
    response = client.get("/v1/dashboard/ai-spend/bill", headers=_AUTH)

    assert response.status_code == 200
    body = response.json()
    assert body["message"] == "Bill check: ok"
    assert body["data"]["months"][1]["ours_micros"] == 7_300_000
    assert body["data"]["keys"][0]["ours"] is True
    assert client.fake.asked == [("ai_bill", None, None)]
    assert client.get("/v1/dashboard/ai-spend/bill").status_code in (401, 403)


def test_a_bill_the_backend_could_not_read_says_why(client):
    client.fake.data = {"state": "refused", "message": "Anthropic answered 401: invalid x-api-key",
                        "read_at": "2026-11-26T12:30:00Z", "refreshed_at": None, "months": [], "days": [], "keys": []}

    data = client.get("/v1/dashboard/ai-spend/bill", headers=_AUTH).json()["data"]

    assert data["state"] == "refused" and data["months"] == [] and data["refreshed_at"] is None


def test_a_backend_with_no_bill_check_is_a_502_that_says_so(client):
    client.fake.fail = NoAnswer("http_404", 404, "Not Found")

    response = client.get("/v1/dashboard/ai-spend/bill", headers=_AUTH)

    assert response.status_code == 502 and response.json()["detail"] == "The backend has no bill check yet"


def test_a_bill_that_is_not_one_is_a_502(client):
    client.fake.data = {**BILL, "months": "lots"}

    response = client.get("/v1/dashboard/ai-spend/bill", headers=_AUTH)

    assert response.status_code == 502
    assert response.json()["detail"] == "The backend could not be asked (malformed_response)"
