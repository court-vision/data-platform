"""
The Jev client (services/jev_client.py): one request to OpenRouter's Decisions API,
and every way it can come back. The HTTP call is faked; the bodies are the ones
OpenRouter's reference shows (fetched 2026-12-06).
"""

from __future__ import annotations

import pytest
import requests
from pydantic import SecretStr

from services import jev_client
from services.jev_client import DECISIONS_URL, Decision, JevClient, jev_client_from_settings

pytestmark = pytest.mark.unit

STATE = {"player": "Caleb Martin", "text": "Martin (ankle) is doubtful for Friday's game against the Spurs."}
QUESTIONS = {"is_out": {"type": "noul", "instructions": "Does `text` rule `player` out?"}}
ANSWERED = {
    "id": "gen-dec-1790015143-AIaTutprXsJ5EwohRSjb",
    "model": "typesafe/jev-1.14-20261014",
    "provider": "TypeSafe",
    "answers": {"is_out": {"type": "noul", "noul": 0.04}},
    "usage": {"input_tokens": 412, "output_tokens": 12, "cost": 0.000017304},
}


class Response:
    def __init__(self, status_code=200, body=None, text=""):
        self.status_code = status_code
        self._body = body
        self.text = text

    def json(self):
        if self._body is None:
            # As requests raises it: a RequestException and a ValueError at once
            raise requests.exceptions.JSONDecodeError("Expecting value", "<html>", 0)
        return self._body


def client() -> JevClient:
    return JevClient("sk-or-test", "typesafe/jev-1.14")


def _calls(monkeypatch, response):
    calls = []

    def post(url, json=None, headers=None, timeout=None):
        calls.append({"url": url, "json": json, "headers": headers, "timeout": timeout})
        if isinstance(response, Exception):
            raise response
        return response

    monkeypatch.setattr(jev_client.requests, "post", post)
    return calls


def test_one_request_carries_the_model_the_state_and_the_questions(monkeypatch):
    calls = _calls(monkeypatch, Response(body=ANSWERED))

    decision = client().decide(STATE, QUESTIONS)

    assert len(calls) == 1
    assert calls[0]["url"] == DECISIONS_URL == "https://openrouter.ai/api/alpha/decisions"
    assert calls[0]["json"] == {"model": "typesafe/jev-1.14", "state": STATE, "questions": QUESTIONS}
    assert calls[0]["headers"]["Authorization"] == "Bearer sk-or-test"
    assert decision == Decision(
        ok=True, answers={"is_out": {"type": "noul", "noul": 0.04}}, model="typesafe/jev-1.14-20261014",
        input_tokens=412, cost_usd=0.000017304, status_code=200,
    )


def test_without_a_key_nothing_is_sent(monkeypatch):
    calls = _calls(monkeypatch, Response(body=ANSWERED))
    for key in (None, "", "   "):
        off = JevClient(key, "typesafe/jev-1.14")
        assert not off.enabled
        assert off.decide(STATE, QUESTIONS) == Decision.failed("no_key")
    assert calls == []


@pytest.mark.parametrize("status,reason", [(400, "http_400"), (401, "http_401"), (402, "http_402"),
                                           (429, "http_429"), (502, "http_502"), (529, "http_529")])
def test_an_error_status_is_a_failed_call_that_says_which(monkeypatch, status, reason):
    _calls(monkeypatch, Response(status, text='{"error":{"code":%d,"message":"Insufficient credits"}}' % status))
    decision = client().decide(STATE, QUESTIONS)
    assert (decision.ok, decision.reason, decision.status_code) == (False, reason, status)
    assert "Insufficient credits" in decision.detail and decision.answers == {} and decision.cost_usd == 0


def test_a_long_error_body_is_cut(monkeypatch):
    _calls(monkeypatch, Response(500, text="x" * 5000))
    assert len(client().decide(STATE, QUESTIONS).detail) == 300


@pytest.mark.parametrize("raised,reason", [
    (requests.Timeout("slow"), "timeout"),
    (requests.ConnectionError("refused"), "unreachable"),
])
def test_a_request_that_never_answers_is_a_failed_call(monkeypatch, raised, reason):
    _calls(monkeypatch, raised)
    decision = client().decide(STATE, QUESTIONS)
    assert (decision.ok, decision.reason, decision.status_code) == (False, reason, None)


@pytest.mark.parametrize("body", [None, [], {"model": "typesafe/jev-1.14"}, {"answers": ["out"]}, {"answers": None}])
def test_a_200_without_answers_is_malformed(monkeypatch, body):
    _calls(monkeypatch, Response(body=body))
    decision = client().decide(STATE, QUESTIONS)
    assert (decision.ok, decision.reason) == (False, "malformed_response")


def test_a_body_that_is_not_json_is_malformed_not_unreachable(monkeypatch):
    _calls(monkeypatch, Response(body=None))
    decision = client().decide(STATE, QUESTIONS)
    assert (decision.reason, decision.status_code, decision.detail) == ("malformed_response", 200, None)


def test_a_request_that_cannot_be_built_is_a_failed_call(monkeypatch):
    _calls(monkeypatch, UnicodeEncodeError("latin-1", "sk-or-\u2603", 6, 7, "ordinal not in range(256)"))
    decision = client().decide(STATE, QUESTIONS)
    assert (decision.ok, decision.reason, decision.detail) == (False, "unreachable", "UnicodeEncodeError")


@pytest.mark.parametrize("given", [float("nan"), float("inf"), -1, True, "0.01", None, 10 ** 400])
def test_usage_that_is_no_amount_leaves_the_cost_unknown_and_keeps_the_answers(monkeypatch, given):
    body = {"answers": {"is_out": {"type": "noul", "noul": 0.5}}, "usage": {"input_tokens": given, "cost": given}}
    _calls(monkeypatch, Response(body=body))
    decision = client().decide(STATE, QUESTIONS)
    # Unknown is not free: the caller decides what an unpriced request counts as.
    assert decision.ok and decision.answers == body["answers"]
    assert (decision.input_tokens, decision.cost_usd) == (0, None)


def test_a_token_count_no_integer_column_can_hold_is_dropped_and_a_zero_cost_is_a_cost(monkeypatch):
    body = {"answers": {"is_out": {"type": "noul", "noul": 0.5}}, "usage": {"input_tokens": 1e300, "cost": 0}}
    _calls(monkeypatch, Response(body=body))
    decision = client().decide(STATE, QUESTIONS)
    assert decision.ok and (decision.input_tokens, decision.cost_usd) == (0, 0.0)


def test_a_200_with_no_usage_or_model_still_answers(monkeypatch):
    _calls(monkeypatch, Response(body={"answers": {"is_out": {"type": "refusal"}}, "usage": {"cost": "free"}}))
    decision = client().decide(STATE, QUESTIONS)
    assert decision.ok and decision.answers == {"is_out": {"type": "refusal"}}
    assert (decision.model, decision.input_tokens, decision.cost_usd) == ("typesafe/jev-1.14", 0, None)


def test_the_key_is_never_logged(monkeypatch, capsys):
    _calls(monkeypatch, Response(401, text="No auth credentials found"))
    client().decide(STATE, QUESTIONS)
    assert "sk-or-test" not in capsys.readouterr().out


def test_the_client_is_built_from_the_settings():
    class Settings:
        openrouter_api_key = SecretStr("sk-or-live")
        news_claims_model = "typesafe/jev-1.13"

    built = jev_client_from_settings(Settings())
    assert built.enabled and built.model == "typesafe/jev-1.13"
    Settings.openrouter_api_key = None
    assert not jev_client_from_settings(Settings()).enabled
